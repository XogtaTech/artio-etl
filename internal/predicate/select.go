package predicate

import (
	"github.com/xogtatech/snook-etl/internal/decimal"
	"github.com/xogtatech/snook-etl/internal/frame"
)

// Select evaluates the expression over a whole frame and returns the indexes
// of the rows it keeps, in order, or false when the expression has a shape
// this path does not cover and the caller must evaluate row by row.
//
// The row path builds a row of values per row and walks the tree per row. A
// filter on a daily pipeline is almost always a comparison of a column with a
// literal or with another column, a null test, IN, BETWEEN or LIKE, joined by
// AND, OR and NOT; for those the answer is one pass down the column's own
// array into a mask per condition, and the masks combine. The semantics are
// Eval's exactly: the typed loops below are only quicker spellings of
// compareValues, and every shape without one goes through compareValues per
// cell, so the two paths cannot disagree. Arithmetic, CASE, CAST and function
// calls are not covered; they decline and run row by row.
func (e *Expr) Select(f *frame.Frame, index map[string]int) ([]int32, bool) {
	n := f.NumRows()
	mask, ok := selectCond(e.root, f, index, n)
	if !ok {
		return nil, false
	}
	out := make([]int32, 0, n)
	for i, t := range mask {
		if t == tvTrue {
			out = append(out, int32(i))
		}
	}
	return out, true
}

func selectCond(c condition, f *frame.Frame, index map[string]int, n int) ([]truth, bool) {
	switch c := c.(type) {
	case *andCond:
		l, ok := selectCond(c.l, f, index, n)
		if !ok {
			return nil, false
		}
		r, ok := selectCond(c.r, f, index, n)
		if !ok {
			return nil, false
		}
		for i := range l {
			l[i] = l[i].and(r[i])
		}
		return l, true
	case *orCond:
		l, ok := selectCond(c.l, f, index, n)
		if !ok {
			return nil, false
		}
		r, ok := selectCond(c.r, f, index, n)
		if !ok {
			return nil, false
		}
		for i := range l {
			l[i] = l[i].or(r[i])
		}
		return l, true
	case *notCond:
		m, ok := selectCond(c.n, f, index, n)
		if !ok {
			return nil, false
		}
		for i := range m {
			m[i] = m[i].not()
		}
		return m, true
	case *nullCond:
		col, ok := selectSubject(c.subject, f, index)
		if !ok {
			return nil, false
		}
		m := make([]truth, n)
		for i := range m {
			m[i] = truthOf(col.IsNull(i) != c.negated)
		}
		return m, true
	case *boolCond:
		return selectBool(c, f, index, n)
	case *cmpCond:
		return selectCompare(c, f, index, n)
	case *inCond:
		col, ok := selectSubject(c.subject, f, index)
		if !ok || !col.Uniform() {
			return nil, false
		}
		items := make([]frame.Value, len(c.items))
		for i, it := range c.items {
			lit, ok := it.(*litNode)
			if !ok {
				return nil, false
			}
			items[i] = lit.v
		}
		m := make([]truth, n)
		for i := range m {
			m[i] = inTruth(col.At(i), items, c.forms, c.negated)
		}
		return m, true
	case *betweenCond:
		col, ok := selectSubject(c.subject, f, index)
		if !ok || !col.Uniform() {
			return nil, false
		}
		lo, ok1 := c.low.(*litNode)
		hi, ok2 := c.high.(*litNode)
		if !ok1 || !ok2 {
			return nil, false
		}
		m := make([]truth, n)
		for i := range m {
			m[i] = c.test(col.At(i), lo.v, hi.v)
		}
		return m, true
	case *likeCond:
		col, ok := selectSubject(c.subject, f, index)
		if !ok || c.re == nil || !col.Uniform() {
			return nil, false
		}
		m := make([]truth, n)
		if d := col.Data(); col.Kind() == frame.KindString && len(d.Text) == n {
			for i, s := range d.Text {
				if col.IsNull(i) {
					m[i] = tvUnknown
					continue
				}
				m[i] = truthOf(c.re.MatchString(s) != c.negated)
			}
			return m, true
		}
		for i := range m {
			m[i] = c.test(col.At(i))
		}
		return m, true
	}
	return nil, false
}

// selectSubject is the column a condition reads, when its subject is a plain
// column reference.
func selectSubject(v valueNode, f *frame.Frame, index map[string]int) (*frame.Column, bool) {
	cn, ok := v.(*colNode)
	if !ok {
		return nil, false
	}
	i, ok := index[cn.name]
	if !ok || i >= f.NumCols() {
		return nil, false
	}
	return f.Col(i), true
}

func selectBool(c *boolCond, f *frame.Frame, index map[string]int, n int) ([]truth, bool) {
	m := make([]truth, n)
	if lit, ok := c.v.(*litNode); ok {
		t, err := boolTruth(lit.v)
		if err != nil {
			return nil, false
		}
		for i := range m {
			m[i] = t
		}
		return m, true
	}
	col, ok := selectSubject(c.v, f, index)
	if !ok || !col.Uniform() || (col.Kind() != frame.KindBool && col.Kind() != frame.KindString) {
		// Any other kind is an error on the row path, which reports it.
		return nil, false
	}
	for i := range m {
		t, err := boolTruth(col.At(i))
		if err != nil {
			return nil, false
		}
		m[i] = t
	}
	return m, true
}

func selectCompare(c *cmpCond, f *frame.Frame, index map[string]int, n int) ([]truth, bool) {
	col, ok := selectSubject(c.l, f, index)
	if !ok || !col.Uniform() {
		return nil, false
	}
	m := make([]truth, n)

	if rcol, isCol := selectSubject(c.r, f, index); isCol {
		if !rcol.Uniform() {
			return nil, false
		}
		ld, rd := col.Data(), rcol.Data()
		if col.Kind() == frame.KindInt && rcol.Kind() == frame.KindInt && len(ld.Fixed) == n && len(rd.Fixed) == n {
			for i := range m {
				if col.IsNull(i) || rcol.IsNull(i) {
					m[i] = tvUnknown
					continue
				}
				m[i] = truthOf(opHolds(cmpInt(ld.Fixed[i], rd.Fixed[i]), c.op))
			}
			return m, true
		}
		for i := range m {
			m[i] = compareTruth(col.At(i), rcol.At(i), c.op, nil, nil)
		}
		return m, true
	}

	lit, isLit := c.r.(*litNode)
	if !isLit {
		return nil, false
	}
	lv := lit.v
	if lv.Null {
		for i := range m {
			m[i] = tvUnknown
		}
		return m, true
	}
	d := col.Data()
	switch {
	case col.Kind() == frame.KindInt && lv.Kind == frame.KindInt && len(d.Fixed) == n:
		for i, v := range d.Fixed {
			if col.IsNull(i) {
				m[i] = tvUnknown
				continue
			}
			m[i] = truthOf(opHolds(cmpInt(v, lv.I), c.op))
		}
	case col.Kind() == frame.KindFloat && isNumKind(lv.Kind) && len(d.Fixed) == n:
		lf := floatOf(lv)
		for i, v := range d.Fixed {
			if col.IsNull(i) {
				m[i] = tvUnknown
				continue
			}
			m[i] = truthOf(opHolds(cmpFloat64(frame.UnpackFloat(v), lf), c.op))
		}
	case col.Kind() == frame.KindDecimal && (lv.Kind == frame.KindInt || lv.Kind == frame.KindDecimal) && len(d.Fixed) == n:
		ls := int32(0)
		if lv.Kind == frame.KindDecimal {
			ls = lv.Scale
		}
		lu, err := decimal.Rescale(lv.I, ls, d.Scale)
		if err != nil {
			// The literal has more places than the column (12.345 against
			// scale 2), or does not fit at the column's scale: compare exactly,
			// cell by cell.
			for i := range m {
				m[i] = compareTruth(col.At(i), lv, c.op, nil, nil)
			}
			return m, true
		}
		for i, v := range d.Fixed {
			if col.IsNull(i) {
				m[i] = tvUnknown
				continue
			}
			m[i] = truthOf(opHolds(cmpInt(v, lu), c.op))
		}
	case col.Kind() == frame.KindString && lv.Kind == frame.KindString && len(d.Text) == n:
		for i, s := range d.Text {
			if col.IsNull(i) {
				m[i] = tvUnknown
				continue
			}
			m[i] = truthOf(opHolds(compareText(s, lv.S), c.op))
		}
	case col.Kind() == frame.KindTimestamp && lv.Kind == frame.KindString && c.rf != nil && c.rf.tsOK &&
		c.rf.ts.Nanosecond()%1000 == 0 && len(d.Fixed) == n:
		// Stored as microseconds; the literal read once, at compile time.
		lm := c.rf.ts.UnixMicro()
		for i, v := range d.Fixed {
			if col.IsNull(i) {
				m[i] = tvUnknown
				continue
			}
			m[i] = truthOf(opHolds(cmpInt(v, lm), c.op))
		}
	default:
		for i := range m {
			m[i] = compareTruth(col.At(i), lv, c.op, nil, c.rf)
		}
	}
	return m, true
}

func compareText(a, b string) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// SelectAll is Select over several expressions that must all hold, which is
// how a node's filters combine. It reports false if any of them needs the row
// path, so the caller evaluates all of them that way and the two never mix.
func SelectAll(exprs []*Expr, f *frame.Frame, index map[string]int) ([]int32, bool) {
	n := f.NumRows()
	var keep []truth
	for _, e := range exprs {
		m, ok := selectCond(e.root, f, index, n)
		if !ok {
			return nil, false
		}
		if keep == nil {
			keep = m
			continue
		}
		for i := range keep {
			keep[i] = keep[i].and(m[i])
		}
	}
	out := make([]int32, 0, n)
	for i, k := range keep {
		if k == tvTrue {
			out = append(out, int32(i))
		}
	}
	return out, true
}
