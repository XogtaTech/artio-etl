package runner

import (
	"fmt"
	"os"
	"sort"
	"strings"
	"sync/atomic"

	"github.com/xogtatech/snook-etl/internal/contract"
	"github.com/xogtatech/snook-etl/internal/frame"
	"github.com/xogtatech/snook-etl/internal/predicate"
	"github.com/xogtatech/snook-etl/internal/sources"
	"github.com/xogtatech/snook-etl/internal/transforms"
)

// twoPassBlocks counts the window blocks read twice, for the tests that need
// to know the second read happened.
var twoPassBlocks atomic.Int64

// A window block over a source that can be read twice, read twice.
//
// A window answers a question about a row's place among all the rows, so the
// block cannot start until the last row is in. But the columns the windows
// read are few — the partition, the order, the argument — and the columns the
// rest of the block computes are many, and holding every column of every row
// while the windows are worked out is what a 5M-row block with a window costs:
// the whole table in memory, and the scalar block run over every row, for an
// answer a downstream filter then cuts to a fifth of them.
//
// So the first pass reads only the columns the windows (and the filters that
// can be asked of a window column) need, collects those, computes the windows
// and the early filter over them, and keeps which rows survive. The second
// pass reads everything, takes the survivors of each batch by position, and
// runs the block's other columns over them a morsel at a time. The rows are
// the same rows in the same order both times (see sources.Streamed.Replayable),
// which is what makes a position in one pass a position in the other; the
// second pass checks it ends where the first did.
//
// Nothing is changed for a source that cannot replay: the caller reads it once
// and takes the whole-frame path.

// narrowColumns is the declared columns pass one reads: the raw columns the
// windows use, the raw columns the early filter names, and the columns the
// source's own filters name (a filter is evaluated on the rows the source
// reads, so its columns must be among them). ok is false when a filter names
// something the block does not declare, which the whole-frame path reports.
func narrowColumns(b contract.Block, p *projection, early []*predicate.Expr, readFilters []string) (cols []contract.Column, names []string, ok bool) {
	declared := map[string]contract.Column{}
	for _, c := range b.Columns {
		declared[strings.ToLower(c.Name)] = contract.Column{Name: c.Name, Type: c.Type, Keep: true}
	}
	seen := map[string]bool{}
	add := func(name string) bool {
		l := strings.ToLower(name)
		d, found := declared[l]
		if !found {
			return false
		}
		if !seen[l] {
			seen[l] = true
			cols = append(cols, d)
			names = append(names, d.Name)
		}
		return true
	}
	for i, c := range p.kept {
		if c.Transform == nil || c.Transform.Window == nil {
			continue
		}
		if !add(c.Name) {
			return nil, nil, false
		}
		for _, name := range c.Transform.Window.PartitionBy {
			if !add(name) {
				return nil, nil, false
			}
		}
		for _, o := range c.Transform.Window.OrderBy {
			if !add(o.Column) {
				return nil, nil, false
			}
		}
		for _, a := range c.Transform.Args {
			if a.Kind == "column" {
				name, _ := a.Value.(string)
				if !add(name) {
					return nil, nil, false
				}
			}
		}
		_ = i
	}
	for _, e := range early {
		for _, name := range e.Columns() {
			// An early conjunct names output columns; the ones that are raw
			// source columns are added by their source name below.
			for _, c := range p.kept {
				if c.Transform == nil && p.outputName(c) == name {
					if !add(c.Name) {
						return nil, nil, false
					}
				}
			}
		}
	}
	for _, text := range readFilters {
		e, err := predicate.Compile(text)
		if err != nil {
			return nil, nil, false
		}
		for _, name := range e.Columns() {
			if !add(name) {
				return nil, nil, false
			}
		}
	}
	return cols, names, len(cols) > 0
}

// outputName is the name a kept column carries in the block's output.
func (p *projection) outputName(c contract.Column) string { return c.Output() }

// twoPassWindow builds the streaming node for a window block from two reads of
// its source. wide is the already opened full read; narrow opens the first
// pass's. ok is false, with nothing consumed, when the block does not qualify.
func twoPassWindow(
	b contract.Block, p *projection, wide *sources.Streamed, early []*predicate.Expr, readFilters []string,
	narrow func(cols []contract.Column, snapshot string) (*sources.Streamed, error),
) (n *node, ok bool, err error) {
	if !wide.Replayable || os.Getenv("SNOOK_NO_TWOPASS") != "" {
		return nil, false, nil
	}
	// Two reads cost a second decode of the narrow columns and a second
	// walk of the files, so they are worth it only when they save something:
	// computed columns to skip for the rows an early filter drops, and a
	// narrow read well under the wide one. A block that only passes columns
	// through, or whose windows need most of what it reads, is read once.
	computed := false
	for _, c := range p.kept {
		if c.Transform != nil && c.Transform.Window == nil {
			computed = true
		}
	}
	if !computed || len(early) == 0 {
		return nil, false, nil
	}
	ncols, nnames, ok := narrowColumns(b, p, early, readFilters)
	if !ok || len(ncols)*5 > len(wide.Fields)*3 {
		return nil, false, nil
	}
	first, err := narrow(ncols, wide.Snapshot)
	if err != nil {
		return nil, false, err
	}
	nf, err := frame.Collect(first.Batches)
	if err != nil {
		return nil, false, err
	}
	if nf == nil {
		nf = frame.New(first.Fields)
	}
	rows := nf.NumRows()
	nindex := map[string]int{}
	for i, f := range nf.Fields {
		nindex[f.Name] = i
	}
	// The narrow read may spell a column differently from the document (the
	// table's own case); resolve the declared names through it.
	resolve := func(name string) (int, bool) {
		if i, found := nindex[name]; found {
			return i, true
		}
		for j, f := range nf.Fields {
			if strings.EqualFold(f.Name, name) {
				return j, true
			}
		}
		return 0, false
	}
	// The window calls resolve their columns by name, against this index.
	callIndex := map[string]int{}
	for _, name := range nnames {
		if i, found := resolve(name); found {
			callIndex[name] = i
		}
	}
	for name, i := range nindex {
		callIndex[name] = i
	}

	winFields := []frame.Field{}
	winCols := []*frame.Column{}
	winAt := map[int]int{} // kept position -> index among the window columns
	for i, c := range p.kept {
		if c.Transform == nil || c.Transform.Window == nil {
			continue
		}
		owner, found := resolve(c.Name)
		if !found {
			return nil, false, fmt.Errorf("COLUMN_NOT_FOUND: %q is not in the source", c.Name)
		}
		out, err := transforms.ComputeWindowColumn(transforms.Call{
			Fn:   c.Transform.Fn,
			Args: literalArgs(c.Transform.Args),
		}, windowOf(c.Transform.Window), owner, nf, callIndex, p.fields[i])
		if err != nil {
			return nil, false, err
		}
		winAt[i] = len(winCols)
		f := p.fields[i]
		f.Name = fmt.Sprintf("\x00window:%d", i)
		winFields = append(winFields, f)
		winCols = append(winCols, out)
	}

	// Which rows survive the early filter: evaluated over just the columns it
	// names, a morsel at a time, with each row's position carried along.
	var keep []int32 // nil: every row
	if len(early) > 0 {
		probeIndex := map[string]int{}
		var pf []frame.Field
		var pc []*frame.Column
		put := func(name string, f frame.Field, c *frame.Column) {
			probeIndex[name] = len(pc)
			pf = append(pf, f)
			pc = append(pc, c)
		}
		for i, c := range p.kept {
			switch {
			case c.Transform == nil:
				if j, found := resolve(c.Name); found {
					put(p.fields[i].Name, nf.Fields[j], nf.Col(j))
				}
			case c.Transform.Window != nil:
				put(p.fields[i].Name, winFields[winAt[i]], winCols[winAt[i]])
			}
		}
		exprs := early[:0:0]
		for _, e := range early {
			all := true
			for _, name := range e.Columns() {
				if _, found := probeIndex[name]; !found {
					all = false
				}
			}
			if all {
				exprs = append(exprs, e)
			}
		}
		if len(exprs) > 0 {
			posCol := frame.NewColumn(frame.KindInt, rows)
			ps := make([]int64, rows)
			for i := range ps {
				ps[i] = int64(i)
			}
			posCol.AppendFixed(ps, nil)
			ps = nil
			at := len(pc)
			put("\x00pos", frame.Field{Name: "\x00pos", Kind: frame.KindInt}, posCol)
			probe := frame.NewFromColumns(pf, pc)
			survivors := parallelMap(sliceBatches(probe, 1<<17), projectWorkers(),
				func(batch *frame.Frame) (*frame.Frame, error) {
					return predicate.KeepRows(batch, exprs, probeIndex)
				})
			keep = make([]int32, 0, rows/4+1)
			for s, err := range survivors {
				if err != nil {
					return nil, false, err
				}
				d := s.Col(at).Data()
				for i := 0; i < s.NumRows(); i++ {
					keep = append(keep, int32(d.Fixed[i]))
				}
			}
			if keep == nil {
				keep = []int32{}
			}
		}
	}

	wideN := len(wide.Fields)
	extFields := append(append([]frame.Field{}, wide.Fields...), winFields...)
	winFrame := frame.NewFromColumns(winFields, winCols)
	winPos := map[int]int{}
	for i, at := range winAt {
		winPos[i] = wideN + at
	}
	nextPos := 0
	// Pass two: batches get their start position, then are cut to survivors
	// on the pool.
	numbered := func(yield func(*frame.Frame, error) bool) {
		for batch, err := range wide.Batches {
			if err != nil {
				yield(nil, err)
				return
			}
			// Each row carries its own position: the pool cuts a batch into
			// morsels, and a morsel must know where it starts.
			pos := frame.NewColumn(frame.KindInt, batch.NumRows())
			ps := make([]int64, batch.NumRows())
			for i := range ps {
				ps[i] = int64(nextPos + i)
			}
			pos.AppendFixed(ps, nil)
			nextPos += batch.NumRows()
			cols := make([]*frame.Column, 0, batch.NumCols()+1)
			for i := 0; i < batch.NumCols(); i++ {
				cols = append(cols, batch.Col(i))
			}
			cols = append(cols, pos)
			fields := append(append([]frame.Field{}, batch.Fields...), frame.Field{Name: "\x00pos", Kind: frame.KindInt})
			if !yield(frame.NewFromColumns(fields, cols), nil) {
				return
			}
		}
		if nextPos != rows {
			yield(nil, fmt.Errorf(
				"INTERNAL: %s read %d rows the second time and %d the first; a window block cannot align them", b.Name, nextPos, rows))
		}
	}
	out := parallelMap(numbered, projectWorkers(), func(batch *frame.Frame) (*frame.Frame, error) {
		last := batch.NumCols() - 1
		lo := int(batch.Col(last).Data().Fixed[0])
		m := batch.NumRows()
		var raw []*frame.Column
		var ext *frame.Frame
		if keep == nil {
			wcols := winFrame.Slice(lo, lo+m)
			for i := 0; i < last; i++ {
				raw = append(raw, batch.Col(i))
			}
			for i := 0; i < wcols.NumCols(); i++ {
				raw = append(raw, wcols.Col(i))
			}
			ext = frame.NewFromColumns(extFields, raw)
		} else {
			a := sort.Search(len(keep), func(i int) bool { return int(keep[i]) >= lo })
			z := sort.Search(len(keep), func(i int) bool { return int(keep[i]) >= lo+m })
			sel := keep[a:z]
			if len(sel) == 0 {
				return frame.NewSized(p.fields, 0), nil
			}
			local := make([]int32, len(sel))
			for i, g := range sel {
				local[i] = g - int32(lo)
			}
			parts := make([][]frame.GatherPart, 0, last+winFrame.NumCols())
			for i := 0; i < last; i++ {
				parts = append(parts, []frame.GatherPart{{Src: batch.Col(i), Idx: local}})
			}
			for i := 0; i < winFrame.NumCols(); i++ {
				parts = append(parts, []frame.GatherPart{{Src: winFrame.Col(i), Idx: sel}})
			}
			ext = frame.Gather(extFields, parts, 1)
		}
		return p.applyWindowed(ext, winPos, 1)
	})
	twoPassBlocks.Add(1)
	return streaming(p.fields, out), true, nil
}
