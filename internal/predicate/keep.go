package predicate

import "github.com/xogtatech/snook-etl/internal/frame"

// KeepRows returns the rows of f that satisfy every expression: over whole
// columns and a gather when the expressions have that shape, which the daily
// filters do, and row by row otherwise. Both give the same rows in the same
// order; this package's own tests hold the two to that.
//
// It lives here so every place that filters a frame — a node's filters, a
// quality rule, a source's residual after pushdown — runs the same code.
func KeepRows(f *frame.Frame, exprs []*Expr, index map[string]int) (*frame.Frame, error) {
	exprs = withoutTrivial(exprs, f, index)
	if len(exprs) == 0 {
		return f, nil
	}
	if sel, ok := selectAll(exprs, f, index, true); ok {
		if len(sel) == f.NumRows() {
			return f, nil // nothing was rejected: no row is moved
		}
		parts := make([][]frame.GatherPart, f.NumCols())
		for c := range parts {
			parts[c] = []frame.GatherPart{{Src: f.Col(c), Idx: sel}}
		}
		return frame.Gather(f.Fields, parts, 1), nil
	}
	out := frame.NewSized(f.Fields, f.NumRows())
	for i, row := range f.Rows() {
		keep := true
		for _, e := range exprs {
			ok, err := e.Eval(row, index)
			if err != nil {
				return nil, AtRow(err, i)
			}
			if !ok {
				keep = false
				break
			}
		}
		if keep {
			out.AppendCells(0, f, i, nil)
		}
	}
	return out, nil
}
