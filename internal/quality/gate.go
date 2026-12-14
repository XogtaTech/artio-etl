package quality

import (
	"fmt"
	"math/bits"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// Streamable reports whether a spec can be evaluated a morsel at a time.
//
// Every column rule except unique is a function of one cell, and a row rule is
// a function of one row but reports its error by row number in the whole
// frame, so those stay on the whole-frame path with unique. The violation
// verdict is the one thing a morsel cannot give: it needs the totals, which a
// Gate keeps and the caller reads once the stream has ended.
func Streamable(s *Spec) bool {
	if s == nil || len(s.Rows) > 0 || len(s.Columns) > 64 {
		return false
	}
	seen := map[string]bool{}
	for _, r := range s.Columns {
		// Two rules of one name share a count in Apply's report.
		if r.Kind == "unique" || seen[r.Name()] {
			return false
		}
		seen[r.Name()] = true
	}
	return true
}

// Gate evaluates a streamable spec against successive morsels, from any number
// of goroutines, and totals what it saw.
type Gate struct {
	spec   *Spec
	node   string
	runID  string
	at     int64
	cols   []int // frame column of each rule
	checks []func(frame.Value) bool
	names  []string
	failed []atomic.Int64
	total  atomic.Int64
}

// NewGate resolves every rule against the schema before any row is read, so an
// unknown column or a bad pattern is refused up front exactly as Apply does.
func NewGate(fields []frame.Field, spec *Spec, node, runID string, now time.Time) (*Gate, error) {
	if !Streamable(spec) {
		return nil, fmt.Errorf("quality: spec is not streamable")
	}
	index := map[string]int{}
	for i, fl := range fields {
		index[fl.Name] = i
	}
	g := &Gate{spec: spec, node: node, runID: runID, at: now.UTC().UnixMicro(),
		failed: make([]atomic.Int64, len(spec.Columns))}
	for _, rule := range spec.Columns {
		ci, ok := index[rule.Column]
		if !ok {
			return nil, fmt.Errorf("COLUMN_NOT_FOUND: quality rule names unknown column %q", rule.Column)
		}
		check, err := columnChecker(rule)
		if err != nil {
			return nil, err
		}
		g.cols = append(g.cols, ci)
		g.checks = append(g.checks, check)
		g.names = append(g.names, rule.Name())
	}
	return g, nil
}

var maskPool = sync.Pool{New: func() any { return new([]uint64) }}

// Split evaluates one morsel and returns its passing rows and its rejected
// rows with the evidence columns, in the input's order. A side with no rows is
// nil. The totals are updated atomically, so morsels may be split in parallel.
func (g *Gate) Split(f *frame.Frame) (pass, rejected *frame.Frame) {
	n := f.NumRows()
	g.total.Add(int64(n))
	mp := maskPool.Get().(*[]uint64)
	defer func() {
		if frame.ReleaseScratch(*mp) {
			maskPool.Put(mp)
		}
	}()
	if cap(*mp) < n {
		*mp = make([]uint64, n)
	}
	masks := (*mp)[:n]
	clear(masks)
	any := false
	for r, rule := range g.spec.Columns {
		col := f.Col(g.cols[r])
		bit := uint64(1) << uint(r)
		count := 0
		if rule.Kind == "notNull" {
			// The null bitmap is the rule's answer: visit its set bits, not
			// the rows. A column without nulls costs a few word loads.
			nulls := col.Data().Nulls
			for w, word := range nulls {
				for word != 0 {
					i := w<<6 + bits.TrailingZeros64(word)
					word &= word - 1
					if i < n {
						masks[i] |= bit
						count++
					}
				}
			}
		} else {
			check := g.checks[r]
			for i := 0; i < n; i++ {
				if !check(col.At(i)) {
					masks[i] |= bit
					count++
				}
			}
		}
		if count > 0 {
			g.failed[r].Add(int64(count))
			any = true
		}
	}
	if !any {
		return f, nil
	}

	var passIdx, rejIdx []int32
	for i, m := range masks {
		if m == 0 {
			passIdx = append(passIdx, int32(i))
		} else {
			rejIdx = append(rejIdx, int32(i))
		}
	}
	gather := func(idx []int32) *frame.Frame {
		parts := make([][]frame.GatherPart, len(f.Fields))
		for c := range f.Fields {
			parts[c] = []frame.GatherPart{{Src: f.Col(c), Idx: idx}}
		}
		return frame.Gather(f.Fields, parts, 1)
	}
	if len(passIdx) > 0 {
		pass = gather(passIdx)
	}
	rejectedData := gather(rejIdx)
	reasons := make([]string, len(rejIdx))
	froms := make([]string, len(rejIdx))
	runs := make([]string, len(rejIdx))
	ats := make([]int64, len(rejIdx))
	for j, i := range rejIdx {
		var b strings.Builder
		for r, name := range g.names {
			if masks[i]&(uint64(1)<<uint(r)) != 0 {
				if b.Len() > 0 {
					b.WriteByte(',')
				}
				b.WriteString(name)
			}
		}
		reasons[j] = b.String()
		froms[j] = g.node
		runs[j] = g.runID
		ats[j] = g.at
	}
	rejected = withEvidence(rejectedData, f.Fields, reasons, froms, runs, ats)
	return pass, rejected
}

// EvidenceFields is the schema of a rejected row: the data fields followed by
// the four evidence columns.
func EvidenceFields(data []frame.Field) []frame.Field {
	return append(append([]frame.Field{}, data...),
		frame.Field{Name: FailuresColumn, Kind: frame.KindString},
		frame.Field{Name: FromColumn, Kind: frame.KindString},
		frame.Field{Name: RunColumn, Kind: frame.KindString},
		frame.Field{Name: AtColumn, Kind: frame.KindTimestamp})
}

func withEvidence(data *frame.Frame, dataFields []frame.Field,
	reasons, froms, runs []string, ats []int64) *frame.Frame {
	fields := EvidenceFields(dataFields)
	extra := make([]*frame.Column, 4)
	for c := range extra {
		extra[c] = frame.NewColumnFor(fields[len(dataFields)+c], len(reasons))
	}
	extra[0].AppendText(reasons, nil)
	extra[1].AppendText(froms, nil)
	extra[2].AppendText(runs, nil)
	extra[3].AppendFixed(ats, nil)
	cols := make([]*frame.Column, 0, len(fields))
	for c := range dataFields {
		cols = append(cols, data.Col(c))
	}
	return frame.NewFromColumns(fields, append(cols, extra...))
}

// Total is the number of rows split so far.
func (g *Gate) Total() int { return int(g.total.Load()) }

// Violations is the report Apply would have produced over every row split:
// the same rules, the same order, the same tolerance test.
func (g *Gate) Violations() []Violation {
	total := g.Total()
	var out []Violation
	for r, rule := range g.spec.Columns {
		failed := int(g.failed[r].Load())
		if failed > 0 && total > 0 && float64(failed)/float64(total) > rule.Tolerance {
			out = append(out, Violation{Rule: rule.Name(), FailedRows: failed,
				TotalRows: total, Tolerance: rule.Tolerance})
		}
	}
	return out
}
