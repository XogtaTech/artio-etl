package transforms

// The window functions: row_number, rank, dense_rank, percent_rank,
// cume_dist, ntile, lag, lead, nth_value, first_value, last_value, and the
// aggregates sum, avg, count, min, max over a window.
//
// These are not in the scalar registry and deliberately so. A scalar function
// answers one row at a time; a window function answers a question about a
// row's *position among its peers* — which row came before, how many rank
// above, which bucket of n it falls in. That needs the whole partition in
// hand, so it cannot run inside the per-row Apply loop, and the planner
// materialises any block that declares one before its projection runs.
//
// Semantics follow Spark:
//
//   - Ordering is required. Every function here answers a positional
//     question, and without an ORDER BY there is no position.
//   - Nulls order as smaller than any value — first under ASC, last under
//     DESC — Spark's default null ordering.
//   - Ties keep their input order (the sort is stable), so two runs of one
//     input produce identical output.
//   - first_value, last_value and nth_value answer over Spark's default frame
//     for an ordered window, RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW.
//     sum, avg, count, min and max do too (every peer of the current row is
//     in the frame, so tied rows share one running value), and over the whole
//     partition when no ORDER BY is declared.
//   - rank counts peers ahead of you; dense_rank does not leave gaps;
//     percent_rank scales rank to [0, 1]; cume_dist is the fraction of the
//     partition at or below your peer group.

import (
	"fmt"
	"math"
	"os"
	"strings"
	"sync"

	"github.com/xogtatech/snook-etl/internal/frame"
	"github.com/xogtatech/snook-etl/internal/memory"
)

// Window is this package's own shape for an OVER clause, deliberately
// separate from the contract's declaration of one: importing the contract
// here would make every filter expression depend on the document schema,
// and a cycle with it.
type Window struct {
	PartitionBy []string
	OrderBy     []WindowOrder
}

// WindowOrder orders one column inside a partition.
type WindowOrder struct {
	Column string
	Desc   bool
}

// windowDirect makes the fused pass write each answer into its own column
// (see fusedPass).
var windowDirect = os.Getenv("SNOOK_WINDOW_DIRECT") == "1"

// windowNames are the registered window functions.
//
// They live in a list rather than a switch so that something can enumerate
// them. internal/envelope states how many operations this engine supports and
// checks that claim against the registries; a set that can only be asked about
// one name at a time cannot be counted, and an engine that cannot count its
// own operations cannot honestly declare them.
var windowNames = []string{
	"row_number", "rank", "dense_rank", "percent_rank", "cume_dist",
	"ntile", "lag", "lead", "nth_value", "first_value", "last_value",
	"sum", "avg", "count", "min", "max",
}

// windowAggregate reports whether fn is an aggregate evaluated over a window,
// the one family that may run without an ORDER BY.
func windowAggregate(fn string) bool {
	switch fn {
	case "sum", "avg", "count", "min", "max":
		return true
	}
	return false
}

// WindowNames lists the registered window functions.
func WindowNames() []string {
	out := make([]string, len(windowNames))
	copy(out, windowNames)

	return out
}

// WindowKnown reports whether fn is one of the registered window functions.
func WindowKnown(fn string) bool {
	for _, name := range windowNames {
		if name == fn {
			return true
		}
	}

	return false
}

// WindowResultKind is the type a window function produces. The navigational
// three carry their input column's kind; the ranking family produce numbers.
func WindowResultKind(fn string, input frame.Kind) frame.Kind {
	switch fn {
	case "row_number", "rank", "dense_rank", "ntile":
		return frame.KindInt
	case "percent_rank", "cume_dist", "avg":
		return frame.KindFloat
	case "count":
		return frame.KindInt
	case "sum":
		// Spark: integral sums are bigint, everything else is taken as double.
		if input == frame.KindInt {
			return frame.KindInt
		}
		return frame.KindFloat
	default:
		return input
	}
}

type windowOrderCol struct {
	idx  int
	desc bool
}

// ComputeWindow evaluates call under its OVER clause across the whole frame,
// returning one value per row in the frame's own order. It is the cell-at-a-time
// view of ComputeWindowColumn, kept for callers that want values.
func ComputeWindow(
	call Call, w Window, ownerIdx int,
	in *frame.Frame, index map[string]int,
) ([]frame.Value, error) {
	field := frame.Field{Kind: WindowResultKind(call.Fn, in.Col(ownerIdx).Kind())}
	if field.Kind == in.Col(ownerIdx).Kind() && in.Fields != nil {
		field = in.Fields[ownerIdx]
	}
	col, err := ComputeWindowColumn(call, w, ownerIdx, in, index, field)
	if err != nil {
		return nil, err
	}
	out := make([]frame.Value, col.Len())
	for i := range out {
		out[i] = col.At(i)
	}
	return out, nil
}

// ComputeWindowColumn evaluates call under its OVER clause across the whole
// frame and returns the answer as a column of the given field's type.
//
// ownerIdx positions the owning column; index maps column names to positions,
// exactly as the per-row Apply takes them, so column arguments resolve the
// same way both paths go. The sort is shared between the calls of one block
// that name the same frame and OVER clause.
func ComputeWindowColumn(
	call Call, w Window, ownerIdx int,
	in *frame.Frame, index map[string]int, field frame.Field,
) (*frame.Column, error) {
	cols, err := ComputeWindowColumns(
		[]WindowCall{{Call: call, Window: w, OwnerIdx: ownerIdx, Field: field}}, in, index)
	if err != nil {
		return nil, err
	}
	return cols[0], nil
}

// WindowCall is one window column to evaluate: the call, its OVER clause, the
// owning column's position and the field of the answer.
type WindowCall struct {
	Call     Call
	Window   Window
	OwnerIdx int
	Field    frame.Field
}

// winTask is a validated WindowCall with its plan resolved.
type winTask struct {
	call  Call
	wa    winArgs
	owner *frame.Column
	field frame.Field
	pl    *winPlan
	ot    tcol
	// fused evaluation, ranking and navigation only
	nav bool
	ev  partEval
	rk  []int64 // a ranking answer, once the fused pass has run
	idx []int32 // a navigation answer's index vector
}

// ComputeWindowColumns evaluates every call over the frame and returns the
// answers in call order. Calls that share a plan (same partitionBy and
// orderBy) are evaluated in one pass over its partitions: per partition each
// ranking function and each navigation function's index computation run back
// to back, so perm, starts and peer are read once per row and the outputs are
// written together instead of one scatter pass per column. Aggregates over a
// window keep their own pass. Every answer is bit-identical to what
// ComputeWindowColumn gives the call alone.
func ComputeWindowColumns(
	calls []WindowCall, in *frame.Frame, index map[string]int,
) ([]*frame.Column, error) {
	n := in.NumRows()
	tasks := make([]winTask, len(calls))
	for k, wc := range calls {
		call, w := wc.Call, wc.Window
		if !WindowKnown(call.Fn) {
			return nil, fmt.Errorf("UNKNOWN_TRANSFORM: %q is not a window function", call.Fn)
		}
		if len(w.OrderBy) == 0 && !windowAggregate(call.Fn) {
			return nil, fmt.Errorf(
				"WINDOW_INVALID: %s requires an orderBy; every window function answers a question about position", call.Fn)
		}
		orderIdx := make([]windowOrderCol, len(w.OrderBy))
		for i, o := range w.OrderBy {
			j, ok := index[o.Column]
			if !ok {
				return nil, fmt.Errorf(
					"COLUMN_NOT_FOUND: window orderBy references unknown column %q", o.Column)
			}
			orderIdx[i] = windowOrderCol{idx: j, desc: o.Desc}
		}
		partIdx := make([]int, len(w.PartitionBy))
		for i, name := range w.PartitionBy {
			j, ok := index[name]
			if !ok {
				return nil, fmt.Errorf(
					"COLUMN_NOT_FOUND: window partitionBy references unknown column %q", name)
			}
			partIdx[i] = j
		}
		wa, err := parseWinArgs(call, index)
		if err != nil {
			return nil, err
		}
		if n > math.MaxInt32 {
			return nil, fmt.Errorf("WINDOW_INVALID: a window block holds at most %d rows", math.MaxInt32)
		}
		t := &tasks[k]
		t.call, t.wa, t.field = call, wa, wc.Field
		t.owner = in.Col(wc.OwnerIdx)
		if n > 0 {
			t.pl = planFor(in, partIdx, orderIdx)
		}
	}
	outs := make([]*frame.Column, len(calls))
	if n == 0 {
		for k := range calls {
			outs[k] = frame.NewColumnFor(tasks[k].field, 0)
		}
		return outs, nil
	}

	workers := windowWorkers()
	// Group the fusable calls by plan, keeping call order inside a group.
	groups := map[*winPlan][]*winTask{}
	var order []*winPlan
	for k := range tasks {
		t := &tasks[k]
		if windowAggregate(t.call.Fn) {
			continue
		}
		t.nav = t.call.Fn == "lag" || t.call.Fn == "lead" || t.call.Fn == "first_value" ||
			t.call.Fn == "last_value" || t.call.Fn == "nth_value"
		if t.nav {
			t.ot = lower(t.owner, n)
		}
		if _, ok := groups[t.pl]; !ok {
			order = append(order, t.pl)
		}
		groups[t.pl] = append(groups[t.pl], t)
	}
	// The plan's scratch (the scatter's records, hashes and bucket tables)
	// is garbage once the plan stands; collect before the answers are laid
	// out, and again once the interleaved buffers are split and the answers
	// are what remains.
	memory.Reclaim()
	for _, pl := range order {
		pl.fusedPass(groups[pl], workers)
	}
	memory.Reclaim()
	// The gathers and aggregates are independent of one another, and each is
	// random reads from its owner column: run back to back they measured 20 ms
	// for five navigation columns of window_wide, overlapped they hide each
	// other's cache misses, as the per-column goroutines of the runner did.
	errs := make([]error, len(tasks))
	var wg sync.WaitGroup
	for k := range tasks {
		wg.Add(1)
		go func(k int) {
			defer wg.Done()
			outs[k], errs[k] = tasks[k].finish(in, n, workers)
		}(k)
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return nil, err
		}
	}
	memory.Reclaim()
	return outs, nil
}

// fusedPass evaluates the ranking and navigation tasks of one plan in a single
// pass over its partitions. The ranking answers of the group share one
// interleaved buffer and so do the navigation index vectors (see partEval for
// why); afterwards a sequential pass splits each buffer into its columns. A
// group with one task of a kind writes its column directly.
func (pl *winPlan) fusedPass(ts []*winTask, workers int) {
	n := pl.n
	var rks, navs []*winTask
	for _, t := range ts {
		if t.nav {
			navs = append(navs, t)
		} else {
			rks = append(rks, t)
		}
	}
	// Every answer of a kind goes into one interleaved buffer that a second
	// pass splits, or each straight into its own column. The interleaved
	// form puts a row's answers on one cache line, so the scatter by perm
	// misses once per row rather than once per answer; the split costs a
	// pass and, while it runs, a second copy of every answer. Measured at
	// 50M rows on 48 threads (fourteenth round) the direct form was 7%
	// slower on window_wide and no smaller at the peak, since the answers
	// are held to the end either way; interleaved stays the default and
	// SNOOK_WINDOW_DIRECT=1 is the other.
	direct := windowDirect
	var rbuf []int64
	var nbuf []int32
	evs := make([]partEval, 0, len(ts))
	if direct {
		for _, t := range rks {
			t.rk = make([]int64, n)
			evs = append(evs, pl.rankingEval(t.call.Fn, t.wa, t.rk, 1, 0))
		}
		for _, t := range navs {
			t.idx = make([]int32, n)
			evs = append(evs, pl.navigateEval(t.call, t.wa, &t.ot, t.idx, 1, 0))
		}
	} else {
		if len(rks) > 0 {
			rbuf = make([]int64, n*len(rks))
		}
		if len(navs) > 0 {
			nbuf = make([]int32, n*len(navs))
		}
		for i, t := range rks {
			evs = append(evs, pl.rankingEval(t.call.Fn, t.wa, rbuf, len(rks), i))
		}
		for i, t := range navs {
			evs = append(evs, pl.navigateEval(t.call, t.wa, &t.ot, nbuf, len(navs), i))
		}
	}
	if len(evs) == 1 {
		ev := evs[0]
		pl.forChunks(workers, func(ch planChunk) {
			for p := ch.p0; p < ch.p1; p++ {
				ev(p)
			}
		})
	} else {
		pl.forChunks(workers, func(ch planChunk) {
			for p := ch.p0; p < ch.p1; p++ {
				for _, ev := range evs {
					ev(p)
				}
			}
		})
	}
	if direct {
		return
	}
	if len(rks) == 1 {
		rks[0].rk = rbuf
	}
	if len(navs) == 1 {
		navs[0].idx = nbuf
	}
	if len(rks) < 2 && len(navs) < 2 {
		return
	}
	// Split the interleaved buffers by row range, one sequential pass that
	// writes every column's stream.
	for _, t := range rks {
		if len(rks) > 1 {
			t.rk = make([]int64, n)
		}
	}
	for _, t := range navs {
		if len(navs) > 1 {
			t.idx = make([]int32, n)
		}
	}
	const rowsPerTask = 1 << 15
	parallelFor((n+rowsPerTask-1)/rowsPerTask, workers, func(c int) {
		lo, hi := c*rowsPerTask, min((c+1)*rowsPerTask, n)
		if kr := len(rks); kr > 1 {
			for i, t := range rks {
				dst := t.rk
				for r := lo; r < hi; r++ {
					dst[r] = rbuf[r*kr+i]
				}
			}
		}
		if kn := len(navs); kn > 1 {
			for i, t := range navs {
				dst := t.idx
				for r := lo; r < hi; r++ {
					dst[r] = nbuf[r*kn+i]
				}
			}
		}
	})
}

// finish produces the task's answer column once the fused pass has run.
func (t *winTask) finish(in *frame.Frame, n, workers int) (*frame.Column, error) {
	var col *frame.Column
	switch {
	case windowAggregate(t.call.Fn):
		ot := lower(t.owner, n)
		var err error
		col, err = t.pl.aggregateOver(t.call.Fn, t.owner, &ot, workers)
		if err != nil {
			return nil, err
		}
	case t.nav:
		return gatherColumn(t.idx, t.owner, &t.ot, t.wa, in, t.field, workers), nil
	default:
		col = rankingColumn(t.call.Fn, t.rk)
	}
	if col.Kind() == t.field.Kind && t.field.Kind != frame.KindDecimal {
		return col, nil
	}
	out := frame.NewColumnFor(t.field, n)
	for r := 0; r < n; r++ {
		out.Append(col.At(r))
	}
	return out, nil
}

// compareValues orders two non-null values of any kind: numerics numerically,
// times chronologically, booleans false-before-true, everything else as text.
// Nulls count as larger than any value here, which suits the collection
// functions that share this; the window orders nulls smallest through
// windowCompare, Spark's default for a window's ORDER BY.
func compareValues(a, b frame.Value) int {
	if a.Null && b.Null {
		return 0
	}
	if a.Null {
		return 1
	}
	if b.Null {
		return -1
	}
	af, aok := a.AsFloat()
	bf, bok := b.AsFloat()
	if aok && bok && a.Kind != frame.KindString && b.Kind != frame.KindString {
		switch {
		case af < bf:
			return -1
		case af > bf:
			return 1
		}
		return 0
	}
	if a.Kind == frame.KindDate || a.Kind == frame.KindTimestamp {
		as, bs := a.T.UnixNano(), b.T.UnixNano()
		switch {
		case as < bs:
			return -1
		case as > bs:
			return 1
		}
		return 0
	}
	return strings.Compare(a.String(), b.String())
}
