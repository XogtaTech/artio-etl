package predicate

import "github.com/xogtatech/artio-etl/internal/frame"

// SelectRows is the indexes, in order, of the rows of f that satisfy every
// expression: the selection KeepRows gathers, for a caller that needs to act
// on the rows by position (a reader that decodes its remaining columns only
// for them). The two cannot disagree: it is KeepRows' own typed path, and the
// same row-by-row evaluation where that path declines.
func SelectRows(f *frame.Frame, exprs []*Expr, index map[string]int) ([]int32, error) {
	exprs = withoutTrivial(exprs, f, index)
	if len(exprs) == 0 {
		sel := make([]int32, f.NumRows())
		for i := range sel {
			sel[i] = int32(i)
		}
		return sel, nil
	}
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
			sel = append(sel, int32(i)) // #nosec G115 -- row index within one Parquet record batch of at most fastBatchRows rows (pqlate.lateFrame is the only caller)
		}
	}
	return sel, nil
}

// SourceText is the conjunct written as filter text a source can be sent, and
// false when the expression has no such form (CASE, arithmetic, IS DISTINCT
// FROM, RLIKE, a function call, a decidable constant): the part of a filter
// that only the engine can evaluate.
func (e *Expr) SourceText() (string, bool) {
	n, ok := asFilterNode(e.root)
	if !ok {
		return "", false
	}
	simplified, tri := Simplify(n)
	if tri != Unknown {
		return "", false
	}
	text, err := RenderNode(simplified)
	if err != nil {
		return "", false
	}
	return text, true
}

// withoutTrivial drops the conjuncts that cannot reject a row of f: `col IS NOT
// NULL` over a column with no null in it (what a generator's output or a
// required column is). The conjunction is the same without them, and a frame
// whose conjuncts are all trivial is returned whole.
func withoutTrivial(exprs []*Expr, f *frame.Frame, index map[string]int) []*Expr {
	drop := -1
	for i, e := range exprs {
		if trivialTrue(e, f, index) {
			drop = i
			break
		}
	}
	if drop < 0 {
		return exprs
	}
	out := make([]*Expr, 0, len(exprs)-1)
	for i, e := range exprs {
		if i == drop || (i > drop && trivialTrue(e, f, index)) {
			continue
		}
		out = append(out, e)
	}
	return out
}

func trivialTrue(e *Expr, f *frame.Frame, index map[string]int) bool {
	nc, ok := e.root.(*nullCond)
	if !ok || !nc.negated {
		return false
	}
	col, ok := selectSubject(nc.subject, f, index)
	return ok && col.Uniform() && !col.HasNulls()
}
