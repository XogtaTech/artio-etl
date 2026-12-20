package transforms

import (
	"math"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// Kernels over lists of strings that answer a list or one element of it. They
// read the owner's offsets and element array directly and write the answer's
// the same way, where the per-cell functions materialise every element as a
// Value, build a one-row column for the answer and copy it again into the
// output.

// listOut builds a list<string> column.
type listOut struct {
	text      []string
	elemNulls []uint64
	offsets   []int32
	nulls     []uint64
	n         int
}

func newListOut(n, elems int) *listOut {
	b := &listOut{n: n, text: make([]string, 0, elems), offsets: make([]int32, 1, n+1)}
	return b
}

func (b *listOut) push(s string) { b.text = append(b.text, s) }

func (b *listOut) pushNull() {
	i := len(b.text)
	if b.elemNulls == nil {
		b.elemNulls = make([]uint64, 0)
	}
	for len(b.elemNulls) <= i>>6 {
		b.elemNulls = append(b.elemNulls, 0)
	}
	b.elemNulls[i>>6] |= 1 << uint(i&63)
	b.text = append(b.text, "")
}

// endRow closes the current row. It is false when the elements written so far
// no longer fit the column's int32 offsets (array_append adds one per row, so
// the answer can outgrow its input); the kernel then declines the column.
func (b *listOut) endRow() bool {
	if len(b.text) > math.MaxInt32 {
		return false
	}
	b.offsets = append(b.offsets, int32(len(b.text))) // #nosec G115 -- len(b.text) <= MaxInt32 is checked on the line above
	return true
}

func (b *listOut) nullRow(i int) bool {
	if b.nulls == nil {
		b.nulls = make([]uint64, (b.n+63)/64)
	}
	b.nulls[i>>6] |= 1 << uint(i&63)
	return b.endRow()
}

func (b *listOut) column(field frame.Field) *frame.Column {
	child := frame.AdoptText(*field.Elem, b.text, b.elemNulls)
	return frame.AdoptList(field, b.offsets, child, b.nulls)
}

// stringListKernel runs op over every non-null row of a list<string> owner.
func stringListKernel(k *kctx, nargs int, op func(i, lo, hi int, l listIn, out *listOut) bool) (*frame.Column, bool, error) {
	l, ok := k.stringList()
	if !ok || !k.literals() || len(k.args) != nargs ||
		k.out.Kind != frame.KindList || k.out.Elem == nil || k.out.Elem.Kind != frame.KindString {
		return nil, false, nil
	}
	out := newListOut(k.n, int(l.offsets[k.n]-l.offsets[0]))
	for i := 0; i < k.n; i++ {
		if k.owner.IsNull(i) {
			if !out.nullRow(i) {
				return nil, false, nil
			}
			continue
		}
		if !op(i, int(l.offsets[i]), int(l.offsets[i+1]), l, out) || !out.endRow() {
			return nil, false, nil
		}
	}
	return out.column(k.out), true, nil
}

// literalString is a literal argument that is a non-null string.
func literalString(a resolved) (string, bool) {
	v := a.asValue()
	if v.Null || v.Kind != frame.KindString {
		return "", false
	}
	return v.S, true
}

func init() {
	colKernels["array_remove"] = func(k *kctx) (*frame.Column, bool, error) {
		if len(k.args) != 1 {
			return nil, false, nil
		}
		want, ok := literalString(k.args[0])
		if !ok {
			return nil, false, nil
		}
		return stringListKernel(k, 1, func(_, lo, hi int, l listIn, out *listOut) bool {
			for j := lo; j < hi; j++ {
				switch {
				case l.elemNull(j):
					out.pushNull()
				case l.child.Text[j] != want:
					out.push(l.child.Text[j])
				}
			}
			return true
		})
	}
	colKernels["array_compact"] = func(k *kctx) (*frame.Column, bool, error) {
		return stringListKernel(k, 0, func(_, lo, hi int, l listIn, out *listOut) bool {
			for j := lo; j < hi; j++ {
				if !l.elemNull(j) {
					out.push(l.child.Text[j])
				}
			}
			return true
		})
	}
	colKernels["array_distinct"] = func(k *kctx) (*frame.Column, bool, error) {
		seen := map[string]struct{}{}
		return stringListKernel(k, 0, func(_, lo, hi int, l listIn, out *listOut) bool {
			clear(seen)
			nullSeen := false
			for j := lo; j < hi; j++ {
				if l.elemNull(j) {
					if !nullSeen {
						nullSeen = true
						out.pushNull()
					}
					continue
				}
				s := l.child.Text[j]
				if _, dup := seen[s]; !dup {
					seen[s] = struct{}{}
					out.push(s)
				}
			}
			return true
		})
	}
	colKernels["array_append"] = func(k *kctx) (*frame.Column, bool, error) {
		if len(k.args) != 1 {
			return nil, false, nil
		}
		add, ok := literalString(k.args[0])
		if !ok {
			return nil, false, nil
		}
		return stringListKernel(k, 1, func(_, lo, hi int, l listIn, out *listOut) bool {
			for j := lo; j < hi; j++ {
				if l.elemNull(j) {
					out.pushNull()
				} else {
					out.push(l.child.Text[j])
				}
			}
			out.push(add)
			return true
		})
	}
	colKernels["slice"] = func(k *kctx) (*frame.Column, bool, error) {
		if len(k.args) != 2 {
			return nil, false, nil
		}
		start, ok1 := k.args[0].asInt()
		length, ok2 := k.args[1].asInt()
		if !ok1 || !ok2 || length < 0 {
			return nil, false, nil // the function answers null or reads the arguments its own way
		}
		return stringListKernel(k, 2, func(_, lo, hi int, l listIn, out *listOut) bool {
			n := hi - lo
			s := start
			if s < 0 {
				s += n + 1
			}
			if s < 1 {
				s = 1
			}
			if s > n {
				return true
			}
			end := s - 1 + length
			if end > n {
				end = n
			}
			for j := lo + s - 1; j < lo+end; j++ {
				if l.elemNull(j) {
					out.pushNull()
				} else {
					out.push(l.child.Text[j])
				}
			}
			return true
		})
	}

	// array_min and array_max answer one element. CompareValues puts a null
	// after every value, so max over a list holding a null is that null.
	extreme := func(max bool) func(*kctx) (*frame.Column, bool, error) {
		return func(k *kctx) (*frame.Column, bool, error) {
			l, ok := k.stringList()
			if !ok || len(k.args) != 0 || k.out.Kind != frame.KindString {
				return nil, false, nil
			}
			b := newOutBuf(k.out, k.n)
			for i := 0; i < k.n; i++ {
				lo, hi := int(l.offsets[i]), int(l.offsets[i+1])
				if k.owner.IsNull(i) || lo == hi {
					b.setNull(i)
					continue
				}
				best := lo
				for j := lo + 1; j < hi; j++ {
					bn, jn := l.elemNull(best), l.elemNull(j)
					var better bool
					switch {
					case bn && jn:
						better = false
					case jn: // j is a null: greater than any value
						better = max
					case bn: // best is a null: j is smaller than it
						better = !max
					case max:
						better = l.child.Text[j] > l.child.Text[best]
					default:
						better = l.child.Text[j] < l.child.Text[best]
					}
					if better {
						best = j
					}
				}
				if l.elemNull(best) {
					b.setNull(i)
				} else {
					b.text[i] = l.child.Text[best]
				}
			}
			return b.column(), true, nil
		}
	}
	colKernels["array_max"] = extreme(true)
	colKernels["array_min"] = extreme(false)

	colKernels["array_position"] = func(k *kctx) (*frame.Column, bool, error) {
		l, ok := k.stringList()
		if !ok || !k.literals() || len(k.args) != 1 || k.out.Kind != frame.KindInt {
			return nil, false, nil
		}
		want, ok := literalString(k.args[0])
		if !ok {
			return nil, false, nil
		}
		b := newOutBuf(k.out, k.n)
		for i := 0; i < k.n; i++ {
			if k.owner.IsNull(i) {
				b.setNull(i)
				continue
			}
			lo, hi := int(l.offsets[i]), int(l.offsets[i+1])
			for j := lo; j < hi; j++ {
				if !l.elemNull(j) && l.child.Text[j] == want {
					b.fixed[i] = int64(j - lo + 1)
					break
				}
			}
		}
		return b.column(), true, nil
	}
}
