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
	"strings"

	"github.com/xogtatech/snook-etl/internal/frame"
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
	n := in.NumRows()
	if n > math.MaxInt32 {
		return nil, fmt.Errorf("WINDOW_INVALID: a window block holds at most %d rows", math.MaxInt32)
	}
	owner := in.Col(ownerIdx)
	if n == 0 {
		return frame.NewColumnFor(field, 0), nil
	}

	pl := planFor(in, partIdx, orderIdx)
	workers := windowWorkers()
	var col *frame.Column
	switch {
	case windowAggregate(call.Fn):
		ot := lower(owner, n)
		col, err = pl.aggregateOver(call.Fn, owner, &ot, workers)
		if err != nil {
			return nil, err
		}
	case call.Fn == "lag" || call.Fn == "lead" || call.Fn == "first_value" ||
		call.Fn == "last_value" || call.Fn == "nth_value":
		ot := lower(owner, n)
		idx := pl.navigate(call, wa, &ot, workers)
		return gatherColumn(idx, owner, &ot, wa, in, field, workers), nil
	default:
		col = pl.ranking(call.Fn, wa, workers)
	}
	if col.Kind() == field.Kind && field.Kind != frame.KindDecimal {
		return col, nil
	}
	out := frame.NewColumnFor(field, n)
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
