package transforms

import (
	"sort"
	"strings"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// Column kernels. Each is the whole-column form of one function, written
// against the column's own arrays. They share one contract: a kernel answers
// exactly what the per-cell function answers for every cell it handles, and for
// a cell whose answer it cannot reproduce cheaply (an error, an unusual input)
// it asks the per-cell function, so the error text and the edge cases stay the
// function's. TestKernelsMatchPerCell holds each to that.

// ownerText is the owner's strings when it is a plain string column.
func (k *kctx) ownerText() ([]string, bool) {
	if k.owner.Kind() != frame.KindString || !k.owner.Uniform() {
		return nil, false
	}
	d := k.owner.Data()
	if len(d.Text) < k.n {
		return nil, false
	}
	return d.Text[:k.n], true
}

// ownerFixed is the owner's packed values when it is a uniform column of kind.
func (k *kctx) ownerFixed(kind frame.Kind) ([]int64, bool) {
	if k.owner.Kind() != kind || !k.owner.Uniform() {
		return nil, false
	}
	d := k.owner.Data()
	if len(d.Fixed) < k.n {
		return nil, false
	}
	return d.Fixed[:k.n], true
}

// literals reports that every argument is a literal and none is NULL.
func (k *kctx) literals() bool {
	return !k.hasColArg && !k.litNull
}

// slow answers cell i through the per-cell function.
func (k *kctx) slow(i int, args []resolved, names []string) (frame.Value, bool, error) {
	return k.rowCall(i, args, names)
}

// put stores v at i, false when v does not take the output's kind.
func (b *outBuf) put(i int, v frame.Value, null bool) bool {
	if null || v.Null {
		b.setNull(i)
		return true
	}
	if v.Kind != b.kind || v.Kind == frame.KindDecimal {
		cv, ok := coerce(v, b.field)
		if !ok {
			return false
		}
		v = cv
	}
	if b.kind == frame.KindString {
		b.text[i] = v.S
	} else {
		b.fixed[i] = frame.Pack(v)
	}
	return true
}

func init() {
	colKernels["get_json_object"] = kernelGetJSONObject

	colKernels["array_contains"] = kernelArrayContains
	size := func(k *kctx) (*frame.Column, bool, error) { return kernelListSize(k) }
	colKernels["array_size"] = size
	colKernels["size"] = size
	colKernels["cardinality"] = size
	colKernels["array_join"] = kernelArrayJoin
	colKernels["try_element_at"] = func(k *kctx) (*frame.Column, bool, error) { return kernelElementAt(k) }
	colKernels["element_at"] = func(k *kctx) (*frame.Column, bool, error) { return kernelElementAt(k) }
	colKernels["array_sort"] = kernelArraySort
	colKernels["try_cast"] = kernelTryCastInt
}

// ---- json ------------------------------------------------------------------

func kernelGetJSONObject(k *kctx) (*frame.Column, bool, error) {
	text, ok := k.ownerText()
	if !ok || !k.literals() || len(k.args) != 1 || k.out.Kind != frame.KindString {
		return nil, false, nil
	}
	segs, err := parseJSONPath(k.args[0].asString())
	if err != nil {
		return nil, false, nil // the per-cell function reports it, on the first row that reads one
	}
	keys := make([]string, len(segs))
	fast := true
	for i, s := range segs {
		if !s.isKey {
			fast = false
			break
		}
		keys[i] = s.key
	}
	b := newOutBuf(k.out, k.n)
	args := append([]resolved(nil), k.args...)
	for i := 0; i < k.n; i++ {
		if k.owner.IsNull(i) {
			b.setNull(i)
			continue
		}
		if fast {
			if v, found, ok := jsonFastGet(text[i], keys); ok {
				if found {
					b.text[i] = v
				} else {
					b.setNull(i)
				}
				continue
			}
		}
		v, null, err := k.slow(i, args, nil)
		if err != nil {
			return nil, false, err
		}
		if !b.put(i, v, null) {
			return nil, false, nil
		}
	}
	return b.column(), true, nil
}

// ---- lists -----------------------------------------------------------------

// listIn is a list column's arrays.
type listIn struct {
	offsets []int32
	child   frame.ColumnData
	nulls   []uint64
}

func (l listIn) elemNull(j int) bool {
	w := j >> 6
	return w < len(l.child.Nulls) && l.child.Nulls[w]&(1<<uint(j&63)) != 0
}

func (k *kctx) ownerList() (listIn, bool) {
	if k.owner.Kind() != frame.KindList || !k.owner.Uniform() {
		return listIn{}, false
	}
	d := k.owner.Data()
	if d.Child == nil || len(d.Offsets) < k.n+1 || d.Child.Kinds != nil {
		return listIn{}, false
	}
	return listIn{offsets: d.Offsets, child: *d.Child, nulls: d.Nulls}, true
}

// stringList is the owner as a list of strings.
func (k *kctx) stringList() (listIn, bool) {
	l, ok := k.ownerList()
	if !ok || l.child.Kind != frame.KindString || len(l.child.Text) < int(l.offsets[k.n]) {
		return listIn{}, false
	}
	return l, true
}

func kernelArrayContains(k *kctx) (*frame.Column, bool, error) {
	l, ok := k.stringList()
	if !ok || !k.literals() || len(k.args) < 1 || k.out.Kind != frame.KindBool {
		return nil, false, nil
	}
	want := k.args[0].asValue()
	if want.Kind != frame.KindString {
		return nil, false, nil
	}
	b := newOutBuf(k.out, k.n)
	for i := 0; i < k.n; i++ {
		if k.owner.IsNull(i) {
			b.setNull(i)
			continue
		}
		for j := int(l.offsets[i]); j < int(l.offsets[i+1]); j++ {
			if !l.elemNull(j) && l.child.Text[j] == want.S {
				b.fixed[i] = 1
				break
			}
		}
	}
	return b.column(), true, nil
}

func kernelListSize(k *kctx) (*frame.Column, bool, error) {
	l, ok := k.ownerList()
	if !ok || k.out.Kind != frame.KindInt || len(k.args) != 0 {
		return nil, false, nil
	}
	b := newOutBuf(k.out, k.n)
	for i := 0; i < k.n; i++ {
		if k.owner.IsNull(i) {
			b.setNull(i)
			continue
		}
		b.fixed[i] = int64(l.offsets[i+1] - l.offsets[i])
	}
	return b.column(), true, nil
}

func kernelArrayJoin(k *kctx) (*frame.Column, bool, error) {
	l, ok := k.stringList()
	if !ok || !k.literals() || len(k.args) < 1 || len(k.args) > 2 || k.out.Kind != frame.KindString {
		return nil, false, nil
	}
	delim := k.args[0].asString()
	nullText := ""
	if len(k.args) > 1 {
		nullText = k.args[1].asString()
	}
	b := newOutBuf(k.out, k.n)
	var sb strings.Builder
	for i := 0; i < k.n; i++ {
		if k.owner.IsNull(i) {
			b.setNull(i)
			continue
		}
		lo, hi := int(l.offsets[i]), int(l.offsets[i+1])
		sb.Reset()
		size := 0
		for j := lo; j < hi; j++ {
			size += len(l.child.Text[j]) + len(delim)
		}
		sb.Grow(size)
		for j := lo; j < hi; j++ {
			if j > lo {
				sb.WriteString(delim)
			}
			if l.elemNull(j) {
				sb.WriteString(nullText)
			} else {
				sb.WriteString(l.child.Text[j])
			}
		}
		b.text[i] = sb.String()
	}
	return b.column(), true, nil
}

func kernelElementAt(k *kctx) (*frame.Column, bool, error) {
	l, ok := k.stringList()
	if !ok || !k.literals() || len(k.args) != 1 || k.out.Kind != frame.KindString {
		return nil, false, nil
	}
	var pos int64
	switch v := k.args[0].raw.(type) {
	case int:
		pos = int64(v)
	case int64:
		pos = v
	default:
		return nil, false, nil
	}
	if pos == 0 || pos != int64(int32(pos)) { // #nosec G115 -- this is the range test itself: pos round-trips through int32 only when it fits
		return nil, false, nil
	}
	b := newOutBuf(k.out, k.n)
	args := append([]resolved(nil), k.args...)
	for i := 0; i < k.n; i++ {
		if k.owner.IsNull(i) {
			b.setNull(i)
			continue
		}
		lo, hi := int(l.offsets[i]), int(l.offsets[i+1])
		n := int64(hi - lo)
		p := pos
		if p < 0 {
			p += n + 1
		}
		if p < 1 || p > n {
			if k.call.Fn == "try_element_at" {
				b.setNull(i)
				continue
			}
			// element_at raises: let the function say how.
			_, _, err := k.slow(i, args, nil)
			if err != nil {
				return nil, false, err
			}
			return nil, false, nil
		}
		j := lo + int(p) - 1
		if l.elemNull(j) {
			b.setNull(i)
		} else {
			b.text[i] = l.child.Text[j]
		}
	}
	return b.column(), true, nil
}

func kernelArraySort(k *kctx) (*frame.Column, bool, error) {
	l, ok := k.stringList()
	if !ok || len(k.args) != 0 || k.out.Kind != frame.KindList || k.out.Elem == nil || k.out.Elem.Kind != frame.KindString {
		return nil, false, nil
	}
	total := int(l.offsets[k.n]) - int(l.offsets[0])
	text := make([]string, 0, total)
	offsets := make([]int32, 1, k.n+1)
	var nulls, elemNulls []uint64
	type cell struct {
		s    string
		null bool
	}
	var scratch []cell
	for i := 0; i < k.n; i++ {
		if k.owner.IsNull(i) {
			if nulls == nil {
				nulls = make([]uint64, (k.n+63)/64)
			}
			nulls[i>>6] |= 1 << uint(i&63)
			offsets = append(offsets, int32(len(text))) // #nosec G115 -- len(text) <= total, the int32 offset span of the input list column
			continue
		}
		lo, hi := int(l.offsets[i]), int(l.offsets[i+1])
		scratch = scratch[:0]
		for j := lo; j < hi; j++ {
			scratch = append(scratch, cell{l.child.Text[j], l.elemNull(j)})
		}
		// CompareValues: a null sorts after every value, strings by bytes.
		less := func(x, y cell) bool {
			switch {
			case x.null:
				return false
			case y.null:
				return true
			}
			return x.s < y.s
		}
		if len(scratch) <= 12 { // stable insertion sort: most lists are short
			for a := 1; a < len(scratch); a++ {
				c := scratch[a]
				b := a
				for b > 0 && less(c, scratch[b-1]) {
					scratch[b] = scratch[b-1]
					b--
				}
				scratch[b] = c
			}
		} else {
			sort.SliceStable(scratch, func(a, b int) bool { return less(scratch[a], scratch[b]) })
		}
		for _, c := range scratch {
			if c.null {
				if elemNulls == nil {
					elemNulls = make([]uint64, (total+63)/64)
				}
				elemNulls[len(text)>>6] |= 1 << uint(len(text)&63)
				text = append(text, "")
			} else {
				text = append(text, c.s)
			}
		}
		offsets = append(offsets, int32(len(text))) // #nosec G115 -- len(text) <= total, the int32 offset span of the input list column (sorting keeps the element count)
	}
	child := frame.AdoptText(*k.out.Elem, text, elemNulls)
	return frame.AdoptList(k.out, offsets, child, nulls), true, nil
}

// ---- casts -----------------------------------------------------------------

// kernelTryCastInt is try_cast to a plain integer type over strings, the
// common shape of cleaning a text column. Anything but a clean decimal integer
// of at most eighteen digits is asked of the per-cell function, so the Spark
// rules for whitespace, signs, fractions and overflow stay in one place; what
// the kernel decides itself is the clean case, which is most cells.
func kernelTryCastInt(k *kctx) (*frame.Column, bool, error) {
	text, ok := k.ownerText()
	if !ok || !k.literals() || len(k.args) != 1 || k.out.Kind != frame.KindInt {
		return nil, false, nil
	}
	name, _ := k.args[0].raw.(string)
	t, ok := parseCastTarget(name)
	if !ok || t.kind != frame.KindInt {
		return nil, false, nil
	}
	lo, hi := intRange(t.bits)
	b := newOutBuf(k.out, k.n)
	args := append([]resolved(nil), k.args...)
	for i := 0; i < k.n; i++ {
		if k.owner.IsNull(i) {
			b.setNull(i)
			continue
		}
		if v, ok := cleanInt(text[i]); ok && v >= lo && v <= hi {
			b.fixed[i] = v
			continue
		}
		if strings.ContainsAny(text[i], notNumeric) {
			b.setNull(i) // no cast of a string with these in it can succeed
			continue
		}
		v, null, err := k.slow(i, args, nil)
		if err != nil {
			return nil, false, err
		}
		if !b.put(i, v, null) {
			return nil, false, nil
		}
	}
	return b.column(), true, nil
}

// notNumeric are ASCII characters that appear in no number Spark's string casts
// accept, so a string holding one answers try_cast's null without the parse.
const notNumeric = "@_#/\\:;,!$%^&*()=?<>[]{}|~`\"'"

// cleanInt parses an optional sign and one to eighteen ASCII digits, nothing
// else.
func cleanInt(s string) (int64, bool) {
	i := 0
	neg := false
	if i < len(s) && (s[i] == '-' || s[i] == '+') {
		neg = s[i] == '-'
		i++
	}
	if i == len(s) || len(s)-i > 18 {
		return 0, false
	}
	var v int64
	for ; i < len(s); i++ {
		c := s[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		v = v*10 + int64(c-'0')
	}
	if neg {
		v = -v
	}
	return v, true
}
