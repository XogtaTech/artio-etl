package predicate

import (
	"math/bits"
	"unsafe"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// Fused conjunct kernels for selectAll.
//
// selectAll's chain asks of each top-level conjunct only whether it is true,
// so unknown and false are the same answer there, and the three-valued mask a
// conjunct would build (one byte per row written, then read back and merged
// into the live set by a data-dependent branch) is more work than the test
// itself. For the shapes below the kernel ANDs its answer straight into live,
// branch-free, one read of the column and one read-modify-write of live per
// row; the nulls, which are rare, clear their live bits afterwards by walking
// the bitmap, as unknownWhereNull does for a mask. A shape without a kernel
// here declines and takes the mask path unchanged, so every answer is the one
// selectCompare and selectIn already give: only the plumbing differs.
//
// Measured on a 64K-row batch of the filter_heavy block's ten filters, one
// thread: see BenchmarkBlockFilters.

// liveBytes views live as bytes so a kernel can AND a comparison into it
// without a branch (a Go bool is one byte holding 0 or 1).
func liveBytes(live []bool) []uint8 {
	if len(live) == 0 {
		return nil
	}
	return unsafe.Slice((*uint8)(unsafe.Pointer(&live[0])), len(live))
}

func b2u(b bool) uint8 {
	if b {
		return 1
	}
	return 0
}

// clearWhereNull drops from live every row the column has null.
func clearWhereNull(live []bool, nulls []uint64) {
	for w, word := range nulls {
		for word != 0 {
			i := w<<6 + bits.TrailingZeros64(word)
			word &= word - 1
			if i < len(live) {
				live[i] = false
			}
		}
	}
}

// andInto ANDs "c is true" into live for the cells of the frame, and reports
// false, having written nothing, when c has no fused kernel.
func andInto(c condition, f *frame.Frame, index map[string]int, n int, live []bool) bool {
	switch c := c.(type) {
	case *cmpCond:
		col, ok := selectSubject(c.l, f, index)
		if !ok || !col.Uniform() {
			return andComputed(c, f, index, n, live)
		}
		lit, ok := c.r.(*litNode)
		if !ok || lit.v.Null {
			return false
		}
		lv, d := lit.v, col.Data()
		switch {
		case col.Kind() == frame.KindInt && lv.Kind == frame.KindInt && len(d.Fixed) == n:
			if !andIntLit(live, d.Fixed, lv.I, c.op) {
				return false
			}
		case col.Kind() == frame.KindTimestamp && lv.Kind == frame.KindString && c.rf != nil && c.rf.tsOK &&
			c.rf.ts.Nanosecond()%1000 == 0 && len(d.Fixed) == n:
			// stored as microseconds; the literal was read once, at compile time
			if !andIntLit(live, d.Fixed, c.rf.ts.UnixMicro(), c.op) {
				return false
			}
		case col.Kind() == frame.KindString && lv.Kind == frame.KindString && len(d.Text) == n:
			if !andTextLit(live, d.Text, lv.S, c.op) {
				return false
			}
		default:
			return false
		}
		clearWhereNull(live, d.Nulls)
		return true
	case *betweenCond:
		col, ok := selectSubject(c.subject, f, index)
		if !ok || !col.Uniform() || col.Kind() != frame.KindInt {
			return false
		}
		lo, ok1 := c.low.(*litNode)
		hi, ok2 := c.high.(*litNode)
		d := col.Data()
		if !ok1 || !ok2 || lo.v.Null || hi.v.Null || lo.v.Kind != frame.KindInt || hi.v.Kind != frame.KindInt || len(d.Fixed) != n {
			return false
		}
		// v in [lo, hi] is one unsigned compare of v-lo against hi-lo (both
		// wrap, and the wrap is exact), and nothing is in an empty range.
		lb, span := uint64(lo.v.I), uint64(hi.v.I)-uint64(lo.v.I) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
		empty := lo.v.I > hi.v.I
		lv := liveBytes(live)[:len(d.Fixed)]
		switch {
		case empty && !c.negated:
			clear(live)
		case empty:
		case c.negated:
			for i, v := range d.Fixed {
				lv[i] &= b2u(uint64(v)-lb > span) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
			}
		default:
			for i, v := range d.Fixed {
				lv[i] &= b2u(uint64(v)-lb <= span) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
			}
		}
		clearWhereNull(live, d.Nulls)
		return true
	case *inCond:
		col, ok := selectSubject(c.subject, f, index)
		if !ok || !col.Uniform() || len(c.items) == 0 {
			return false
		}
		d := col.Data()
		switch {
		case col.Kind() == frame.KindInt && len(d.Fixed) == n:
			keys := make([]int64, len(c.items))
			for i, it := range c.items {
				lit, ok := it.(*litNode)
				if !ok || lit.v.Null || lit.v.Kind != frame.KindInt {
					return false
				}
				keys[i] = lit.v.I
			}
			andIntIn(live, d.Fixed, keys, c.negated)
		case col.Kind() == frame.KindString && len(d.Text) == n:
			keys := make([]string, len(c.items))
			for i, it := range c.items {
				lit, ok := it.(*litNode)
				if !ok || lit.v.Null || lit.v.Kind != frame.KindString {
					return false
				}
				keys[i] = lit.v.S
			}
			andTextIn(live, d.Text, keys, c.negated)
		default:
			return false
		}
		clearWhereNull(live, d.Nulls)
		return true
	}
	return false
}

// andIntLit ANDs vals[i] op lit into live. False for an operator it does not
// know, having written nothing.
func andIntLit(live []bool, vals []int64, lit int64, op string) bool {
	lv := liveBytes(live)[:len(vals)]
	switch op {
	case "=":
		for i, v := range vals {
			lv[i] &= b2u(v == lit)
		}
	case "!=":
		for i, v := range vals {
			lv[i] &= b2u(v != lit)
		}
	case ">":
		for i, v := range vals {
			lv[i] &= b2u(v > lit)
		}
	case ">=":
		for i, v := range vals {
			lv[i] &= b2u(v >= lit)
		}
	case "<":
		for i, v := range vals {
			lv[i] &= b2u(v < lit)
		}
	case "<=":
		for i, v := range vals {
			lv[i] &= b2u(v <= lit)
		}
	default:
		return false
	}
	return true
}

func andTextLit(live []bool, vals []string, lit, op string) bool {
	b, ok := opBits(op)
	if !ok {
		return false
	}
	lv := liveBytes(live)[:len(vals)]
	switch op {
	case "=":
		for i, s := range vals {
			lv[i] &= b2u(s == lit)
		}
	case "!=":
		for i, s := range vals {
			lv[i] &= b2u(s != lit)
		}
	default:
		for i, s := range vals {
			lv[i] &= uint8(holds(b, compareText(s, lit)))
		}
	}
	return true
}

func andIntIn(live []bool, vals []int64, keys []int64, negated bool) {
	lv := liveBytes(live)[:len(vals)]
	want := !negated
	if len(keys) >= 8 {
		set := make(map[int64]struct{}, len(keys))
		for _, k := range keys {
			set[k] = struct{}{}
		}
		for i, v := range vals {
			_, hit := set[v]
			lv[i] &= b2u(hit == want)
		}
		return
	}
	for i, v := range vals {
		hit := false
		for _, k := range keys {
			hit = hit || k == v
		}
		lv[i] &= b2u(hit == want)
	}
}

// strSet is a small set of strings probed by a perfect hash of (length, first
// byte, last byte) when one of the 64 slots separates every member, which
// turns "is this one of six regions" from up to six comparisons into one table
// load and at most one comparison.
type strSet struct {
	slot  [64]string
	taken [64]bool
	ok    bool // every member has a slot of its own
}

func strSlot(s string) uint {
	if len(s) == 0 {
		return 0
	}
	return (uint(s[0])*7 + uint(s[len(s)-1])*3 + uint(len(s))) & 63
}

func newStrSet(keys []string) *strSet {
	t := &strSet{ok: true}
	for _, k := range keys {
		h := strSlot(k)
		if t.taken[h] && t.slot[h] != k {
			t.ok = false
			return t
		}
		t.taken[h], t.slot[h] = true, k
	}
	return t
}

func andTextIn(live []bool, vals []string, keys []string, negated bool) {
	lv := liveBytes(live)[:len(vals)]
	want := !negated
	if t := newStrSet(keys); t.ok && len(keys) > 1 {
		for i, s := range vals {
			h := strSlot(s)
			lv[i] &= b2u((t.taken[h] && t.slot[h] == s) == want)
		}
		return
	}
	for i, s := range vals {
		hit := false
		for _, k := range keys {
			hit = hit || k == s
		}
		lv[i] &= b2u(hit == want)
	}
}

// andComputed is andInto for a comparison whose subject is not a bare column:
// integer arithmetic (select_arith.go) is ANDed in as the other kernels are,
// and a CASE, which has only the mask form, is built and merged.
func andComputed(c *cmpCond, f *frame.Frame, index map[string]int, n int, live []bool) bool {
	if nulls, ok := andArithCmp(c, f, index, n, live); ok {
		clearWhereNull(live, nulls)
		return true
	}
	m, ok := selectCaseCmp(c, f, index, n)
	if !ok {
		return false
	}
	for i, t := range m {
		live[i] = live[i] && t == tvTrue
	}
	putMask(m)
	return true
}
