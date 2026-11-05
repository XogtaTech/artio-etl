package predicate

import "github.com/xogtatech/snook-etl/internal/frame"

// SelectRows is the indexes, in order, of the rows of f that satisfy every
// expression: the selection KeepRows gathers, for a caller that needs to act
// on the rows by position (a reader that decodes its remaining columns only
// for them). The two cannot disagree: it is KeepRows' own typed path, and the
// same row-by-row evaluation where that path declines.
func SelectRows(f *frame.Frame, exprs []*Expr, index map[string]int) ([]int32, error) {
	if sel, ok := selectAll(exprs, f, index, true); ok {
		return sel, nil
	}
	sel := make([]int32, 0, f.NumRows()/2)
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
			sel = append(sel, int32(i))
		}
	}
	return sel, nil
}
