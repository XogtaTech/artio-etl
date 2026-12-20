package execute

import (
	"fmt"
	"os"
	"strings"
	"sync/atomic"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/memory"
	"github.com/xogtatech/artio-etl/internal/predicate"
	"github.com/xogtatech/artio-etl/internal/sources"
	"github.com/xogtatech/artio-etl/internal/transforms"
	"github.com/xogtatech/artio-etl/internal/window"
)

// TwoPassBlocks counts the window blocks read twice, for the tests that need
// to know the second read happened.
var TwoPassBlocks atomic.Int64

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
// pass reads everything for the survivors alone: the first pass carried each
// row's raw position (sources.ReadOptions.Positions) and the second is opened
// with the survivors' positions (ReadOptions.Keep), so the scan decodes the
// wide columns of a dropped row never, rather than decoding every row and
// cutting afterwards, which at 50M rows and a filter that keeps one row in
// forty was most of the block's memory and a good part of its time. The rows
// are the same rows in the same order both times (see
// sources.Streamed.Replayable), which is what makes a position in one pass a
// position in the other; the second pass checks it ends where the first did.
// Without an early filter the second pass is the full read as before, with
// the window columns attached by position.
//
// Nothing is changed for a source that cannot replay: the caller reads it once
// and takes the whole-frame path.

// narrowColumns is the declared columns pass one reads: the raw columns the
// windows use, the raw columns the early filter names, and the columns the
// source's own filters name (a filter is evaluated on the rows the source
// reads, so its columns must be among them). ok is false when a filter names
// something the block does not declare, which the whole-frame path reports.
func narrowColumns(b contract.Block, p *Projection, early []*predicate.Expr, readFilters []string) (cols []contract.Column, names []string, ok bool) {
	cols, names, _, ok = narrowColumnsHeld(b, p, early, readFilters)
	return cols, names, ok
}

// narrowColumnsHeld is narrowColumns and, separately, the columns the first
// pass has to hold once the source has applied its filters: the windows'
// and the early filter's, not the source filters' own, which are read for
// the selection and dropped batch by batch.
func narrowColumnsHeld(b contract.Block, p *Projection, early []*predicate.Expr, readFilters []string) (cols []contract.Column, names []string, held map[string]bool, ok bool) {
	declared := map[string]contract.Column{}
	for _, c := range b.Columns {
		declared[strings.ToLower(c.Name)] = contract.Column{Name: c.Name, Type: c.Type, Keep: true}
	}
	seen := map[string]bool{}
	held = map[string]bool{}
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
		held[l] = true
		return true
	}
	for i, c := range p.Kept {
		if c.Transform == nil || c.Transform.Window == nil {
			continue
		}
		if !add(c.Name) {
			return nil, nil, nil, false
		}
		for _, name := range c.Transform.Window.PartitionBy {
			if !add(name) {
				return nil, nil, nil, false
			}
		}
		for _, o := range c.Transform.Window.OrderBy {
			if !add(o.Column) {
				return nil, nil, nil, false
			}
		}
		for _, a := range c.Transform.Args {
			if a.Kind == "column" {
				name, _ := a.Value.(string)
				if !add(name) {
					return nil, nil, nil, false
				}
			}
		}
		_ = i
	}
	for _, e := range early {
		for _, name := range e.Columns() {
			// An early conjunct names output columns; the ones that are raw
			// source columns are added by their source name below.
			for _, c := range p.Kept {
				if c.Transform == nil && p.outputName(c) == name {
					if !add(c.Name) {
						return nil, nil, nil, false
					}
				}
			}
		}
	}
	// The source's own filters: read, not held.
	for _, text := range readFilters {
		e, err := predicate.Compile(text)
		if err != nil {
			return nil, nil, nil, false
		}
		for _, name := range e.Columns() {
			l := strings.ToLower(name)
			if _, found := declared[l]; !found {
				return nil, nil, nil, false
			}
			if !seen[l] {
				seen[l] = true
				cols = append(cols, declared[l])
				names = append(names, declared[l].Name)
			}
		}
	}
	return cols, names, held, len(cols) > 0
}

// outputName is the name a kept column carries in the block's output.
func (p *Projection) outputName(c contract.Column) string { return c.Output() }

// TwoPassWindow builds the streaming node for a window block from two reads of
// its source. wide is the already opened full read; narrow opens the first
// pass's. ok is false, with nothing consumed, when the block does not qualify.
func TwoPassWindow(
	b contract.Block, p *Projection, wide *sources.Streamed, early []*predicate.Expr, readFilters []string,
	open func(cols []contract.Column, snapshot string, positions bool, keep []int64) (*sources.Streamed, error),
) (n *Node, ok bool, err error) {
	if !wide.Replayable || os.Getenv("ARTIO_NO_TWOPASS") != "" {
		return nil, false, nil
	}
	// Two reads cost a second decode of the narrow columns and a second
	// walk of the files, so they are worth it only when they save something:
	// computed columns to skip for the rows an early filter drops, and a
	// narrow read well under the wide one. A block that only passes columns
	// through, or whose windows need most of what it reads, is read once.
	computed := false
	for _, c := range p.Kept {
		if c.Transform != nil && c.Transform.Window == nil {
			computed = true
		}
	}
	if !computed || len(early) == 0 {
		return nil, false, nil
	}
	ncols, nnames, held, ok := narrowColumnsHeld(b, p, early, readFilters)
	if !ok || len(ncols)*5 > len(wide.Fields)*3 {
		return nil, false, nil
	}
	first, err := open(ncols, wide.Snapshot, true, nil)
	if err != nil {
		return nil, false, err
	}
	// Hold only the columns the windows and the early filter need (and the
	// positions); the ones read for the source's filters have done their work.
	var hold []int
	for i, f := range first.Fields {
		if held[strings.ToLower(f.Name)] || f.Name == sources.PositionField {
			hold = append(hold, i)
		}
	}
	batches := first.Batches
	if len(hold) < len(first.Fields) {
		fields := make([]frame.Field, len(hold))
		for i, c := range hold {
			fields[i] = first.Fields[c]
		}
		batches = func(yield func(*frame.Frame, error) bool) {
			for batch, err := range first.Batches {
				if err != nil {
					yield(nil, err)
					return
				}
				cols := make([]*frame.Column, len(hold))
				for i, c := range hold {
					cols[i] = batch.Col(c)
				}
				if !yield(frame.NewFromColumns(fields, cols), nil) {
					return
				}
			}
		}
	}
	nf, err := frame.CollectOwned(batches)
	if err != nil {
		return nil, false, err
	}
	memory.Reclaim()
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
	winAt := map[int]int{} // kept position -> index among the window columns
	var calls []window.Call
	for i, c := range p.Kept {
		if c.Transform == nil || c.Transform.Window == nil {
			continue
		}
		owner, found := resolve(c.Name)
		if !found {
			return nil, false, fmt.Errorf("COLUMN_NOT_FOUND: %q is not in the source", c.Name)
		}
		winAt[i] = len(calls)
		f := p.Fields[i]
		f.Name = fmt.Sprintf("\x00window:%d", i)
		winFields = append(winFields, f)
		calls = append(calls, window.Call{
			Call: transforms.Call{
				Fn:   c.Transform.Fn,
				Args: literalArgs(c.Transform.Args),
			},
			Window:   windowOf(c.Transform.Window),
			OwnerIdx: owner,
			Field:    p.Fields[i],
		})
	}
	// An early filter that keeps the first few of each partition by
	// row_number needs only those rows numbered (see projection.windowTop):
	// top is then the rows of the first pass the window columns stand for,
	// ascending, and every other row is one the filter drops.
	var winCols []*frame.Column
	var top []int32
	topped := false
	if k := p.RowNumberBound(early, winAt); k > 0 && WindowTopWhen != "never" {
		wt, ok, err := window.ComputeTop(calls, nf, callIndex, k)
		if err != nil {
			return nil, false, err
		}
		if ok {
			top, winCols = wt.Select(0, rows)
			topped = true
			WindowTopBlocks.Add(1)
		}
	}
	if !topped {
		for _, wc := range calls {
			out, err := window.ComputeColumn(wc.Call, wc.Window, wc.OwnerIdx, nf, callIndex, wc.Field)
			if err != nil {
				return nil, false, err
			}
			winCols = append(winCols, out)
		}
	}

	// Which rows survive the early filter: evaluated over just the columns it
	// names, a morsel at a time, with each row's position carried along.
	var keep []int32   // nil: every row
	var winSel []int32 // each survivor's row among the window columns
	if topped {
		keep = top
		winSel = make([]int32, len(top))
		for i := range winSel {
			winSel[i] = int32(i)
		}
	}
	if len(early) > 0 {
		// What the filter may name: a kept column as read, or a window.
		raw := map[string]int{}
		win := map[string]int{}
		for i, c := range p.Kept {
			switch {
			case c.Transform == nil:
				if j, found := resolve(c.Name); found {
					raw[p.Fields[i].Name] = j
				}
			case c.Transform.Window != nil:
				win[p.Fields[i].Name] = winAt[i]
			}
		}
		exprs := early[:0:0]
		named := map[string]bool{}
		for _, e := range early {
			all := true
			for _, name := range e.Columns() {
				_, isRaw := raw[name]
				_, isWin := win[name]
				if !isRaw && !isWin {
					all = false
				}
			}
			if all {
				exprs = append(exprs, e)
				for _, name := range e.Columns() {
					named[name] = true
				}
			}
		}
		if len(exprs) > 0 {
			probeIndex := map[string]int{}
			var pf []frame.Field
			var pc []*frame.Column
			put := func(name string, f frame.Field, c *frame.Column) {
				probeIndex[name] = len(pc)
				pf = append(pf, f)
				pc = append(pc, c)
			}
			// The probe is the rows the window columns stand for: every row
			// of the first pass, or the top ones, their raw columns gathered.
			var rawFields []frame.Field
			var rawParts [][]frame.GatherPart
			var rawNames []string
			for i, c := range p.Kept {
				name := p.Fields[i].Name
				if !named[name] {
					continue
				}
				if _, done := probeIndex[name]; done {
					continue
				}
				switch {
				case c.Transform == nil:
					j := raw[name]
					if topped {
						probeIndex[name] = -1
						rawNames = append(rawNames, name)
						rawFields = append(rawFields, nf.Fields[j])
						rawParts = append(rawParts, []frame.GatherPart{{Src: nf.Col(j), Idx: top}})
					} else {
						put(name, nf.Fields[j], nf.Col(j))
					}
				case c.Transform.Window != nil:
					put(name, winFields[winAt[i]], winCols[winAt[i]])
				}
			}
			if len(rawParts) > 0 {
				g := frame.Gather(rawFields, rawParts, ProjectWorkers())
				for i, name := range rawNames {
					put(name, rawFields[i], g.Col(i))
				}
			}
			probed := rows
			if topped {
				probed = len(top)
			}
			posCol := frame.NewColumn(frame.KindInt, probed)
			ps := make([]int64, probed)
			for i := range ps {
				ps[i] = int64(i)
			}
			posCol.AppendFixed(ps, nil)
			ps = nil
			at := len(pc)
			put("\x00pos", frame.Field{Name: "\x00pos", Kind: frame.KindInt}, posCol)
			probe := frame.NewFromColumns(pf, pc)
			survivors := ParallelMap(sliceBatches(probe, 1<<17), ProjectWorkers(),
				func(batch *frame.Frame) (*frame.Frame, error) {
					return predicate.KeepRows(batch, exprs, probeIndex)
				})
			keep = make([]int32, 0, probed/4+1)
			winSel = make([]int32, 0, probed/4+1)
			for s, err := range survivors {
				if err != nil {
					return nil, false, err
				}
				d := s.Col(at).Data()
				for i := 0; i < s.NumRows(); i++ {
					r := int32(d.Fixed[i]) // #nosec G115 -- \x00pos holds the positions 0..probed-1 written above, and probed is a window block's row count, capped at MaxInt32 by window.resolveWindowCalls
					winSel = append(winSel, r)
					if topped {
						r = top[r]
					}
					keep = append(keep, r)
				}
			}
		}
	}

	// The survivors' raw positions, for a second read that yields them alone.
	src, total := wide.Batches, rows
	if keep != nil {
		pi, found := nindex[sources.PositionField]
		if !found {
			return nil, false, fmt.Errorf("INTERNAL: %s: the first read carries no row positions", b.Name)
		}
		pd := nf.Col(pi).Data().Fixed
		keepRaw := make([]int64, len(keep))
		for i, r := range keep {
			keepRaw[i] = pd[r]
		}
		second, err := open(b.Columns, wide.Snapshot, false, keepRaw)
		if err != nil {
			return nil, false, err
		}
		src, total = second.Batches, len(keep)
	}
	wideN := len(wide.Fields)
	extFields := append(append([]frame.Field{}, wide.Fields...), winFields...)
	winFrame := frame.NewFromColumns(winFields, winCols)
	winPos := map[int]int{}
	for i, at := range winAt {
		winPos[i] = wideN + at
	}
	nextPos := 0
	// Pass two: batches get their start position (a row's index among the
	// rows this pass yields: every row, or the survivors), then the window
	// columns are attached on the pool.
	numbered := func(yield func(*frame.Frame, error) bool) {
		for batch, err := range src {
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
		if nextPos != total {
			yield(nil, fmt.Errorf(
				"INTERNAL: %s read %d rows the second time and %d the first; a window block cannot align them", b.Name, nextPos, total))
		}
	}
	out := ParallelMap(numbered, ProjectWorkers(), func(batch *frame.Frame) (*frame.Frame, error) {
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
			// The batch is survivors lo..lo+m of the first pass's order:
			// its own columns as read, the window columns gathered from the
			// first pass's rows they belong to.
			sel := winSel[lo : lo+m]
			parts := make([][]frame.GatherPart, winFrame.NumCols())
			for i := range parts {
				parts[i] = []frame.GatherPart{{Src: winFrame.Col(i), Idx: sel}}
			}
			w := frame.Gather(winFields, parts, 1)
			for i := 0; i < last; i++ {
				raw = append(raw, batch.Col(i))
			}
			for i := 0; i < w.NumCols(); i++ {
				raw = append(raw, w.Col(i))
			}
			ext = frame.NewFromColumns(extFields, raw)
		}
		return p.ApplyWindowed(ext, winPos, 1)
	})
	TwoPassBlocks.Add(1)
	return Streaming(p.Fields, out), true, nil
}
