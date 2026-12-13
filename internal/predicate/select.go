package predicate

import (
	"sort"

	"github.com/xogtatech/artio-etl/internal/decimal"
	"github.com/xogtatech/artio-etl/internal/frame"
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
	mask, ok := selectCond(e.root, f, index, n, nil, false)
	if !ok {
		return nil, false
	}
	return trues(mask), true
}

// trues is the indexes of the tvTrue cells.
func trues(mask []truth) []int32 {
	cnt := 0
	for _, t := range mask {
		if t == tvTrue {
			cnt++
		}
	}
	out := make([]int32, 0, cnt)
	for i, t := range mask {
		if t == tvTrue {
			out = append(out, int32(i))
		}
	}
	return out
}

// selectCond is the three-valued answer of c for every row, or false when c
// has a shape that must be left to the row path (or when a row would raise:
// the row path then reports it with its row number).
//
// live, when not nil, marks the rows whose answer can still matter: a row it
// excludes already has its outcome fixed by a sibling (the left of an AND was
// false, the left of an OR was true), so the costly leaves (LIKE, RLIKE, the
// per-row fallback) skip it and leave tvFalse there. A skipped cell is never
// read for its value, only combined with a sibling that decided the row.
func selectCond(c condition, f *frame.Frame, index map[string]int, n int, live []bool, rw bool) ([]truth, bool) {
	switch c := c.(type) {
	case *andCond:
		l, ok := selectCond(c.l, f, index, n, live, rw)
		if !ok {
			return nil, false
		}
		rlive := live
		if costOf(c.r) > 0 {
			rlive = getLive(n)
			for i, t := range l {
				rlive[i] = t != tvFalse && (live == nil || live[i])
			}
		}
		r, ok := selectCond(c.r, f, index, n, rlive, rw)
		if costOf(c.r) > 0 {
			putLive(rlive)
		}
		if !ok {
			putMask(l)
			return nil, false
		}
		for i := range l {
			l[i] = l[i].and(r[i])
		}
		putMask(r)
		return l, true
	case *orCond:
		l, ok := selectCond(c.l, f, index, n, live, rw)
		if !ok {
			return nil, false
		}
		rlive := live
		if costOf(c.r) > 0 {
			rlive = getLive(n)
			for i, t := range l {
				rlive[i] = t != tvTrue && (live == nil || live[i])
			}
		}
		r, ok := selectCond(c.r, f, index, n, rlive, rw)
		if costOf(c.r) > 0 {
			putLive(rlive)
		}
		if !ok {
			putMask(l)
			return nil, false
		}
		for i := range l {
			l[i] = l[i].or(r[i])
		}
		putMask(r)
		return l, true
	case *notCond:
		// a NOT turns a skipped false into true, so nothing below may skip
		m, ok := selectCond(c.n, f, index, n, nil, rw)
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
			return selectRowwise(c, f, index, n, live, rw)
		}
		m := getMask(n)
		for i := range m {
			m[i] = truthOf(col.IsNull(i) != c.negated)
		}
		return m, true
	case *boolCond:
		if m, ok := selectBool(c, f, index, n); ok {
			return m, true
		}
	case *cmpCond:
		if m, ok := selectCompare(c, f, index, n); ok {
			return m, true
		}
		if m, ok := selectArithCmp(c, f, index, n); ok {
			return m, true
		}
		if m, ok := selectCaseCmp(c, f, index, n); ok {
			return m, true
		}
	case *inCond:
		if m, ok := selectIn(c, f, index, n); ok {
			return m, true
		}
	case *betweenCond:
		col, ok1 := selectSubject(c.subject, f, index)
		_, ok2 := c.low.(*litNode)
		_, ok3 := c.high.(*litNode)
		if ok1 && ok2 && ok3 && col.Uniform() {
			ge := &cmpCond{l: c.subject, r: c.low, op: ">=", rf: c.lowForms}
			le := &cmpCond{l: c.subject, r: c.high, op: "<=", rf: c.highForms}
			g, okg := selectCompare(ge, f, index, n)
			l, okl := selectCompare(le, f, index, n)
			if okg && okl {
				for i := range g {
					t := g[i].and(l[i])
					if c.negated {
						t = t.not()
					}
					g[i] = t
				}
				return g, true
			}
		}
	case *likeCond:
		if m, ok := selectLike(c, f, index, n, live); ok {
			return m, true
		}
	case *rlikeCond:
		if m, ok, err := selectRlike(c, f, index, n, live); err != nil {
			return nil, false
		} else if ok {
			return m, true
		}
	case *distinctCond:
		if m, ok := selectDistinct(c, f, index, n, live); ok {
			return m, true
		}
	}
	return selectRowwise(c, f, index, n, live, rw)
}

// kernelShaped says whether v is an operand select_arith.go can evaluate as a
// column: a literal, a column, integer arithmetic over those, or a searched
// CASE whose conditions are cheap and whose branches are literals.
func kernelShaped(v valueNode) bool {
	switch v := v.(type) {
	case *litNode, *colNode:
		return true
	case *arithNode:
		switch v.op {
		case "+", "-", "*", "%":
			return kernelShaped(v.l) && kernelShaped(v.r)
		}
		return false
	case *caseNode:
		if v.operand != nil || len(v.whens) == 0 {
			return false
		}
		for _, w := range v.whens {
			if w.cond == nil || costOf(w.cond) > 0 {
				return false
			}
			if _, ok := w.then.(*litNode); !ok {
				return false
			}
		}
		if v.els != nil {
			if _, ok := v.els.(*litNode); !ok {
				return false
			}
		}
		return true
	}
	return false
}

// costOf ranks a condition by what it costs per row, so a conjunction can run
// the cheap typed tests first and the costly ones only on the survivors.
func costOf(c condition) int {
	switch c := c.(type) {
	case *andCond:
		return max(costOf(c.l), costOf(c.r))
	case *orCond:
		return max(costOf(c.l), costOf(c.r))
	case *notCond:
		return costOf(c.n)
	case *distinctCond:
		return 1
	case *nullCond, *boolCond, *cmpCond, *inCond, *betweenCond:
		if cc, ok := c.(*cmpCond); ok && !(isPlainOperand(cc.l) && isPlainOperand(cc.r)) {
			// Integer arithmetic and a searched CASE of literals have column
			// kernels (select_arith.go) that cost about what a typed compare
			// does, so they sort ahead of LIKE and RLIKE, which then see
			// fewer rows. Not zero, though: arithmetic can raise (overflow, a
			// zero divisor), and a cost above zero is what keeps the right
			// side of an AND to the rows its left side allowed, so a guard
			// such as b <> 0 AND a % b = 1 holds whichever path answers.
			if kernelShaped(cc.l) && kernelShaped(cc.r) {
				return 1
			}
			return 3
		}
		return 0
	case *likeCond:
		if c.m != nil {
			return 2
		}
	case *rlikeCond:
		if c.re != nil {
			return 2
		}
	}
	return 3
}

func isPlainOperand(v valueNode) bool {
	switch v.(type) {
	case *colNode, *litNode:
		return true
	}
	return false
}

// selectRowwise evaluates c a row at a time over only the columns it reads.
// It is the row path's own evaluation, so the answers are the same; a row that
// raises sends the whole frame back to the row path to be reported there.
func selectRowwise(c condition, f *frame.Frame, index map[string]int, n int, live []bool, rw bool) ([]truth, bool) {
	if !rw {
		return nil, false
	}
	var names []string
	c.cols(&names)
	cols := make([]*frame.Column, 0, len(names))
	slots := make([]int, 0, len(names))
	seen := map[int]bool{}
	for _, nm := range names {
		i, ok := index[nm]
		if !ok || i >= f.NumCols() {
			return nil, false
		}
		if !seen[i] {
			seen[i] = true
			cols = append(cols, f.Col(i))
			slots = append(slots, i)
		}
	}
	row := make([]frame.Value, f.NumCols())
	m := getMask(n)
	for i := 0; i < n; i++ {
		if live != nil && !live[i] {
			continue
		}
		for k, col := range cols {
			row[slots[k]] = col.At(i)
		}
		t, err := c.eval(row, index)
		if err != nil {
			return nil, false
		}
		m[i] = t
	}
	return m, true
}

func selectLike(c *likeCond, f *frame.Frame, index map[string]int, n int, live []bool) ([]truth, bool) {
	col, ok := selectSubject(c.subject, f, index)
	if !ok || c.m == nil || !col.Uniform() {
		return nil, false
	}
	m := getMask(n)
	if d := col.Data(); col.Kind() == frame.KindString && len(d.Text) == n {
		for i, s := range d.Text {
			if live != nil && !live[i] {
				continue
			}
			if col.IsNull(i) {
				m[i] = tvUnknown
				continue
			}
			m[i] = truthOf(c.m.match(s) != c.negated)
		}
		return m, true
	}
	for i := range m {
		if live != nil && !live[i] {
			continue
		}
		m[i] = c.test(col.At(i))
	}
	return m, true
}

func selectRlike(c *rlikeCond, f *frame.Frame, index map[string]int, n int, live []bool) ([]truth, bool, error) {
	col, ok := selectSubject(c.subject, f, index)
	if !ok || c.re == nil || !col.Uniform() {
		return nil, false, nil
	}
	m := getMask(n)
	d := col.Data()
	text := col.Kind() == frame.KindString && len(d.Text) == n
	for i := 0; i < n; i++ {
		if live != nil && !live[i] {
			continue
		}
		if col.IsNull(i) {
			m[i] = tvUnknown
			continue
		}
		var s string
		if text {
			s = d.Text[i]
		} else {
			s = col.At(i).String()
		}
		hit, err := c.re.match(s)
		if err != nil {
			return nil, false, err
		}
		m[i] = truthOf(hit != c.negated)
	}
	return m, true, nil
}

// selectDistinct covers a column against a literal (or another column) for
// IS [NOT] DISTINCT FROM without building rows.
func selectDistinct(c *distinctCond, f *frame.Frame, index map[string]int, n int, live []bool) ([]truth, bool) {
	lcol, lok := selectSubject(c.l, f, index)
	if !lok || !lcol.Uniform() {
		return nil, false
	}
	var rcol *frame.Column
	var lit frame.Value
	if rc, ok := selectSubject(c.r, f, index); ok {
		if !rc.Uniform() {
			return nil, false
		}
		rcol = rc
	} else if ln, ok := c.r.(*litNode); ok {
		lit = ln.v
	} else {
		return nil, false
	}
	m := getMask(n)
	for i := range m {
		if live != nil && !live[i] {
			continue
		}
		b := lit
		if rcol != nil {
			b = rcol.At(i)
		}
		t, err := c.test(lcol.At(i), b)
		if err != nil {
			return nil, false
		}
		m[i] = t
	}
	return m, true
}

// selectIn is IN over literal members: a hash set from eight members up when
// the column and the members are all integers or all strings, and the generic
// per-cell test otherwise.
func selectIn(c *inCond, f *frame.Frame, index map[string]int, n int) ([]truth, bool) {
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
	m := getMask(n)
	d := col.Data()
	allKind := func(k frame.Kind) bool {
		for _, it := range items {
			if it.Null || it.Kind != k {
				return false
			}
		}
		return len(items) > 0
	}
	in, out := tvTrue, tvFalse
	if c.negated {
		in, out = tvFalse, tvTrue
	}
	switch {
	case col.Kind() == frame.KindInt && len(d.Fixed) == n && allKind(frame.KindInt):
		set := make(map[int64]struct{}, len(items))
		for _, it := range items {
			set[it.I] = struct{}{}
		}
		small := make([]int64, 0, len(set))
		for k := range set {
			small = append(small, k)
		}
		switch len(small) {
		case 1:
			k0 := small[0]
			for i, v := range d.Fixed {
				if v == k0 {
					m[i] = in
				} else {
					m[i] = out
				}
			}
		default:
			for i, v := range d.Fixed {
				hit := false
				if len(small) < 8 {
					for _, k := range small {
						if k == v {
							hit = true
							break
						}
					}
				} else {
					_, hit = set[v]
				}
				if hit {
					m[i] = in
				} else {
					m[i] = out
				}
			}
		}
		unknownWhereNull(m, d.Nulls)
	case col.Kind() == frame.KindString && len(d.Text) == n && allKind(frame.KindString):
		set := make(map[string]struct{}, len(items))
		for _, it := range items {
			set[it.S] = struct{}{}
		}
		small := make([]string, 0, len(set))
		for k := range set {
			small = append(small, k)
		}
		for i, v := range d.Text {
			hit := false
			if len(small) < 8 {
				for _, k := range small {
					if k == v {
						hit = true
						break
					}
				}
			} else {
				_, hit = set[v]
			}
			if hit {
				m[i] = in
			} else {
				m[i] = out
			}
		}
		unknownWhereNull(m, d.Nulls)
	default:
		for i := range m {
			m[i] = inTruth(col.At(i), items, c.forms, c.negated)
		}
	}
	return m, true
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
	m := getMask(n)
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
	m := getMask(n)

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
	case col.Kind() == frame.KindInt && lv.Kind == frame.KindInt && len(d.Fixed) == n && cmpIntLit(m, d.Fixed, lv.I, c.op):
		unknownWhereNull(m, d.Nulls)
	case col.Kind() == frame.KindFloat && isNumKind(lv.Kind) && len(d.Fixed) == n && cmpFloatLit(m, d.Fixed, floatOf(lv), c.op):
		unknownWhereNull(m, d.Nulls)
	case col.Kind() == frame.KindDecimal && (lv.Kind == frame.KindInt || lv.Kind == frame.KindDecimal) && len(d.Fixed) == n &&
		d.Hi == nil && lv.Hi == 0:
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
		if !cmpIntLit(m, d.Fixed, lu, c.op) {
			for i := range m {
				m[i] = compareTruth(col.At(i), lv, c.op, nil, nil)
			}
			return m, true
		}
		unknownWhereNull(m, d.Nulls)
	case col.Kind() == frame.KindString && lv.Kind == frame.KindString && len(d.Text) == n && cmpTextLit(m, d.Text, lv.S, c.op):
		unknownWhereNull(m, d.Nulls)
	case col.Kind() == frame.KindTimestamp && lv.Kind == frame.KindString && c.rf != nil && c.rf.tsOK &&
		c.rf.ts.Nanosecond()%1000 == 0 && len(d.Fixed) == n:
		// Stored as microseconds; the literal read once, at compile time.
		lm := c.rf.ts.UnixMicro()
		if !cmpIntLit(m, d.Fixed, lm, c.op) {
			for i := range m {
				m[i] = compareTruth(col.At(i), lv, c.op, nil, c.rf)
			}
			return m, true
		}
		unknownWhereNull(m, d.Nulls)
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
	return selectAll(exprs, f, index, false)
}

// selectAll is SelectAll, with rw allowing the per-row fallback for the
// conditions that have no column form.
func selectAll(exprs []*Expr, f *frame.Frame, index map[string]int, rw bool) ([]int32, bool) {
	n := f.NumRows()
	// The cheap typed tests first, the costly ones (LIKE, RLIKE, row-wise)
	// only on the rows that survive. The conjunction is the same in any order;
	// a row the later tests would have raised on is simply never given to them,
	// as in the row path, which stops at the first test a row fails.
	order := make([]*Expr, len(exprs))
	copy(order, exprs)
	sort.SliceStable(order, func(i, j int) bool { return costOf(order[i].root) < costOf(order[j].root) })
	// live[i] is true while row i has satisfied every conjunct so far. A row is
	// kept only when the whole filter is true, so a conjunct that is false or
	// unknown for it ends its chance, and nothing later reads its answer.
	var live []bool
	for _, e := range order {
		if live == nil {
			// A conjunct with a fused kernel (select_fused.go) is ANDed into an
			// all-true live set in one branch-free pass, with no mask built.
			fresh := getLive(n)
			for i := range fresh {
				fresh[i] = true
			}
			if andInto(e.root, f, index, n, fresh) {
				live = fresh
				continue
			}
			putLive(fresh)
		} else if andInto(e.root, f, index, n, live) {
			continue
		}
		m, ok := selectCond(e.root, f, index, n, live, rw)
		if !ok {
			if live != nil {
				putLive(live)
			}
			return nil, false
		}
		if live == nil {
			live = getLive(n)
			for i, t := range m {
				live[i] = t == tvTrue
			}
		} else {
			for i, t := range m {
				live[i] = live[i] && t == tvTrue
			}
		}
		putMask(m)
	}
	if live == nil {
		return nil, false
	}
	cnt := 0
	for _, l := range live {
		if l {
			cnt++
		}
	}
	out := make([]int32, 0, cnt)
	for i, l := range live {
		if l {
			out = append(out, int32(i))
		}
	}
	putLive(live)
	return out, true
}
