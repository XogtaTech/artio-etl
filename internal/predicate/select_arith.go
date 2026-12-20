package predicate

import (
	"math/bits"
	"sync"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// Column kernels for comparisons whose subject is integer arithmetic.
//
// `amount_cents - w_lag > 49000` and `(amount_cents * qty) % 3 = 0` have no
// bare column to give selectCompare, so they took selectRowwise: a []frame.Value
// built per row, a walk of the expression tree through arith, an error check
// and a three-way compare, about 30 ns a row (150 ms of CPU for the 5M-row
// window_wide filter, nearly all of it on rows the OR still needed). Here an
// expression made of int64 columns, int64 literals and + - * % is computed a
// column at a time into pooled buffers and compared by the same tight loops
// the column-against-literal case uses.
//
// Semantics are those of arith (values.go) and nothing is reproduced: a +, -
// or * that overflows, or a % by zero, anywhere in the batch makes the kernel
// decline before it has written anything, and the row path then runs the batch
// and raises the identical error at the identical row (or, when the offending
// row is one a sibling already decided, none). A row null in either operand
// is null in the result and unknown in the comparison, as there. The dividend
// keeps its sign under %, and x % -1 is 0 (the one case the hardware traps).
// Division is not here: Spark's / on integers is a double, so `a / b > 3` is a
// float comparison with its own rounding, which is left to the row path.
//
// A CASE over int literals whose WHEN conditions are themselves column kernels
// is compared by selectCaseCmp the same way, one pass per WHEN.
//
// Measured on a 64K-row batch, one thread: see BenchmarkArithFilters.

var intPool sync.Pool // *[]int64

func getInts(n int) []int64 {
	if p, _ := intPool.Get().(*[]int64); p != nil {
		if b := *p; cap(b) >= n {
			return b[:n]
		}
	}
	return make([]int64, n)
}

func putInts(b []int64) {
	if cap(b) >= 4096 {
		intPool.Put(&b)
	}
}

// intOperand is an integer column or a literal, with the rows it is null at.
type intOperand struct {
	vals  []int64 // nil for a literal
	lit   int64
	nulls []uint64 // nil when no row is null
}

func (o intOperand) isNull(i int) bool {
	return o.nulls != nil && o.nulls[i>>6]&(1<<(i&63)) != 0
}

func unionNulls(a, b []uint64) []uint64 {
	switch {
	case a == nil:
		return b
	case b == nil:
		return a
	}
	u := make([]uint64, min(len(a), len(b)))
	for i := range u {
		u[i] = a[i] | b[i]
	}
	return u
}

// arithEval computes an expression tree over one batch. bad is set when any
// row would raise; the caller then declines. A null row's cell holds whatever
// the column holds there and may trip bad, which only costs the kernel.
type arithEval struct {
	f     *frame.Frame
	index map[string]int
	n     int
	bufs  [][]int64
	bad   int64 // nonzero when a row would raise
	zero  bool  // a literal zero divisor
}

func (e *arithEval) release() {
	for _, b := range e.bufs {
		putInts(b)
	}
}

func (e *arithEval) operand(v valueNode) (intOperand, bool) {
	switch v := v.(type) {
	case *litNode:
		if v.v.Null || v.v.Kind != frame.KindInt {
			return intOperand{}, false
		}
		return intOperand{lit: v.v.I}, true
	case *colNode:
		col, ok := selectSubject(v, e.f, e.index)
		if !ok || !col.Uniform() || col.Kind() != frame.KindInt {
			return intOperand{}, false
		}
		d := col.Data()
		if len(d.Fixed) != e.n {
			return intOperand{}, false
		}
		// A bitmap grown only as far as its last null is padded to the batch,
		// a word per 64 rows: the kernels read it without a length check.
		if d.Nulls != nil {
			d = d.WithFullNulls(e.n)
		}
		return intOperand{vals: d.Fixed, nulls: d.Nulls}, true
	case *arithNode:
		return e.binary(v)
	}
	return intOperand{}, false
}

func (e *arithEval) binary(v *arithNode) (intOperand, bool) {
	if v.op != "+" && v.op != "-" && v.op != "*" && v.op != "%" {
		return intOperand{}, false
	}
	l, ok := e.operand(v.l)
	if !ok {
		return intOperand{}, false
	}
	r, ok := e.operand(v.r)
	if !ok || (l.vals == nil && r.vals == nil) {
		return intOperand{}, false
	}
	out := getInts(e.n)
	e.bufs = append(e.bufs, out)
	switch v.op {
	case "+", "*":
		if l.vals == nil {
			l, r = r, l // commutative: the literal goes on the right
		}
		if v.op == "+" {
			e.add(out, l, r)
		} else {
			e.mul(out, l, r)
		}
	case "-":
		e.sub(out, l, r)
	default:
		e.mod(out, l, r)
	}
	return intOperand{vals: out, nulls: unionNulls(l.nulls, r.nulls)}, true
}

func (e *arithEval) add(out []int64, l, r intOperand) {
	a := l.vals[:len(out)]
	var bad int64
	if r.vals == nil {
		b := r.lit
		for i, x := range a {
			s := x + b
			bad |= (x ^ s) & (b ^ s)
			out[i] = s
		}
	} else {
		bv := r.vals[:len(out)]
		for i, x := range a {
			y := bv[i]
			s := x + y
			bad |= (x ^ s) & (y ^ s)
			out[i] = s
		}
	}
	e.bad |= bad >> 63
}

func (e *arithEval) sub(out []int64, l, r intOperand) {
	var bad int64
	switch {
	case l.vals != nil && r.vals == nil:
		b := r.lit
		for i, x := range l.vals[:len(out)] {
			s := x - b
			bad |= (x ^ b) & (x ^ s)
			out[i] = s
		}
	case l.vals == nil:
		a := l.lit
		for i, y := range r.vals[:len(out)] {
			s := a - y
			bad |= (a ^ y) & (a ^ s)
			out[i] = s
		}
	default:
		bv := r.vals[:len(out)]
		for i, x := range l.vals[:len(out)] {
			y := bv[i]
			s := x - y
			bad |= (x ^ y) & (x ^ s)
			out[i] = s
		}
	}
	e.bad |= bad >> 63
}

// mulCheck multiplies and detects overflow of a signed product: the high word of the
// 128-bit signed product (the unsigned one, corrected for each negative
// factor) must be the sign extension of the low word.
func mulCheck(x, y int64) (lo, bad int64) {
	hi, l := bits.Mul64(uint64(x), uint64(y)) // #nosec G115 -- unsigned product of the operands' 64-bit patterns; the signed high word is corrected on the next line
	sh := int64(hi) - (x>>63)&y - (y>>63)&x   // #nosec G115 -- the unsigned high word reinterpreted and corrected for each negative factor (signed 128-bit product)
	return int64(l), sh ^ (int64(l) >> 63)    // #nosec G115 -- the low 64 bits of the product as a signed long; overflow is reported in the second result
}

func (e *arithEval) mul(out []int64, l, r intOperand) {
	a := l.vals[:len(out)]
	var bad int64
	if r.vals == nil {
		b := r.lit
		for i, x := range a {
			p, o := mulCheck(x, b)
			bad |= o
			out[i] = p
		}
	} else {
		bv := r.vals[:len(out)]
		for i, x := range a {
			p, o := mulCheck(x, bv[i])
			bad |= o
			out[i] = p
		}
	}
	e.bad |= bad
}

func (e *arithEval) mod(out []int64, l, r intOperand) {
	switch {
	case r.vals == nil && r.lit == 0:
		e.zero = true
	case r.vals == nil && r.lit == -1:
		clear(out)
	case r.vals == nil:
		b := r.lit
		for i, x := range l.vals[:len(out)] {
			out[i] = x % b
		}
	default:
		bv := r.vals[:len(out)]
		for i := range out {
			y := bv[i]
			x := l.lit
			if l.vals != nil {
				x = l.vals[i]
			}
			switch y {
			case 0:
				if !r.isNull(i) {
					e.zero = true
				}
				out[i] = 0
			case -1:
				out[i] = 0
			default:
				out[i] = x % y
			}
		}
	}
}

func (e *arithEval) declined() bool { return e.bad != 0 || e.zero }

// andIntInt ANDs a[i] op b[i] into live.
func andIntInt(live []bool, a, b []int64, op string) bool {
	lv := liveBytes(live)[:len(a)]
	b = b[:len(a)]
	switch op {
	case "=":
		for i, v := range a {
			lv[i] &= b2u(v == b[i])
		}
	case "!=":
		for i, v := range a {
			lv[i] &= b2u(v != b[i])
		}
	case ">":
		for i, v := range a {
			lv[i] &= b2u(v > b[i])
		}
	case ">=":
		for i, v := range a {
			lv[i] &= b2u(v >= b[i])
		}
	case "<":
		for i, v := range a {
			lv[i] &= b2u(v < b[i])
		}
	case "<=":
		for i, v := range a {
			lv[i] &= b2u(v <= b[i])
		}
	default:
		return false
	}
	return true
}

// andArithCmp ANDs "c is true" into live for a comparison with integer
// arithmetic on a side, and returns the rows null on either side, for the
// caller to clear. False, having written nothing, when c is not that shape or
// a row would raise.
func andArithCmp(c *cmpCond, f *frame.Frame, index map[string]int, n int, live []bool) ([]uint64, bool) {
	_, la := c.l.(*arithNode)
	_, ra := c.r.(*arithNode)
	if !la && !ra {
		return nil, false
	}
	if _, ok := opBits(c.op); !ok {
		return nil, false
	}
	e := &arithEval{f: f, index: index, n: n}
	defer e.release()
	l, ok := e.operand(c.l)
	if !ok {
		return nil, false
	}
	r, ok := e.operand(c.r)
	if !ok || e.declined() {
		return nil, false
	}
	op := c.op
	switch {
	case l.vals != nil && r.vals == nil:
		if !andIntLit(live, l.vals, r.lit, op) {
			return nil, false
		}
	case l.vals == nil && r.vals != nil:
		if !andIntLit(live, r.vals, l.lit, mirrorOp(op)) {
			return nil, false
		}
	case l.vals != nil:
		if !andIntInt(live, l.vals, r.vals, op) {
			return nil, false
		}
	default:
		return nil, false
	}
	return unionNulls(l.nulls, r.nulls), true
}

// selectArithCmp is selectCompare for the shape andArithCmp covers.
func selectArithCmp(c *cmpCond, f *frame.Frame, index map[string]int, n int) ([]truth, bool) {
	live := getLive(n)
	for i := range live {
		live[i] = true
	}
	nulls, ok := andArithCmp(c, f, index, n, live)
	if !ok {
		putLive(live)
		return nil, false
	}
	m := getMask(n)
	for i, l := range live {
		m[i] = b2t(l)
	}
	putLive(live)
	unknownWhereNull(m, nulls)
	return m, true
}

// selectCaseCmp is a comparison of a searched CASE, whose THENs and ELSE are
// integer literals, with an integer literal. Each branch's truth is one
// constant, so the answer is the WHENs' masks laid over the ELSE's, last WHEN
// first so that the first one to hold wins; a CASE with no ELSE is unknown
// where nothing matches. The WHENs are evaluated for every row, not just those
// an earlier WHEN left, which is safe because only column kernels are allowed
// (no row path, and a kernel that would raise declines the batch).
func selectCaseCmp(c *cmpCond, f *frame.Frame, index map[string]int, n int) ([]truth, bool) {
	cs, ok := c.l.(*caseNode)
	other, op := c.r, c.op
	if !ok {
		if cs, ok = c.r.(*caseNode); !ok {
			return nil, false
		}
		other, op = c.l, mirrorOp(op)
	}
	rl, ok := other.(*litNode)
	if !ok || rl.v.Null || rl.v.Kind != frame.KindInt || cs.operand != nil || len(cs.whens) == 0 {
		return nil, false
	}
	b, ok := opBits(op)
	if !ok {
		return nil, false
	}
	truthFor := func(v valueNode) (truth, bool) {
		lit, ok := v.(*litNode)
		if !ok || lit.v.Null || lit.v.Kind != frame.KindInt {
			return 0, false
		}
		return holds(b, cmpInt(lit.v.I, rl.v.I)), true
	}
	tv := make([]truth, len(cs.whens))
	for k, w := range cs.whens {
		if w.cond == nil {
			return nil, false
		}
		if tv[k], ok = truthFor(w.then); !ok {
			return nil, false
		}
	}
	base := tvUnknown
	if cs.els != nil {
		if base, ok = truthFor(cs.els); !ok {
			return nil, false
		}
	}
	masks := make([][]truth, len(cs.whens))
	release := func() {
		for _, m := range masks {
			if m != nil {
				putMask(m)
			}
		}
	}
	for k, w := range cs.whens {
		if masks[k], ok = selectCond(w.cond, f, index, n, nil, false); !ok {
			masks[k] = nil
			release()
			return nil, false
		}
	}
	m := getMask(n)
	for i := range m {
		m[i] = base
	}
	for k := len(masks) - 1; k >= 0; k-- {
		for i, t := range masks[k] {
			if t == tvTrue {
				m[i] = tv[k]
			}
		}
	}
	release()
	return m, true
}
