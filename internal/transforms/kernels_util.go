package transforms

import (
	"math"
	"unsafe"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// Shared pieces of the column kernels in kernels_*.go.

// textOut builds a string column's cells in one byte buffer. A cell is either
// the input cell itself (set directly in text, no copy) or a run of buf; the
// strings are cut from buf once, after the last write, so a growing buffer
// never leaves a string pointing at a stale copy. One allocation holds every
// computed cell of the column.
type textOut struct {
	buf   []byte
	start []int32 // -1: the cell was set directly in text
	end   []int32
	text  []string
}

func newTextOut(n, sizeHint int) *textOut {
	t := &textOut{text: make([]string, n), start: make([]int32, n), end: make([]int32, n)}
	for i := range t.start {
		t.start[i] = -1
	}
	if sizeHint > 0 {
		t.buf = make([]byte, 0, sizeHint)
	}
	return t
}

// open marks the start of cell i's bytes; the caller appends to t.buf and
// closes it. ok is false when the buffer outgrew int32 offsets, in which case
// the kernel declines the column.
func (t *textOut) open(i int) { t.start[i] = int32(len(t.buf)) } // #nosec G115 -- open follows a close() that returned true (len(t.buf) < MaxInt32), or an empty buffer; a false close declines the kernel
func (t *textOut) close(i int) bool {
	if len(t.buf) >= math.MaxInt32 {
		return false
	}
	t.end[i] = int32(len(t.buf)) // #nosec G115 -- len(t.buf) < MaxInt32 is checked on the line above
	return true
}

// finish cuts the strings out of the buffer and returns the string array.
func (t *textOut) finish() []string {
	if len(t.buf) == 0 {
		return t.text
	}
	base := unsafe.Pointer(unsafe.SliceData(t.buf))
	for i, s := range t.start {
		if s < 0 {
			continue
		}
		if n := t.end[i] - s; n > 0 {
			t.text[i] = unsafe.String((*byte)(unsafe.Add(base, int(s))), int(n))
		} else {
			t.text[i] = ""
		}
	}
	return t.text
}

// ownerNulls is the owner's null bitmap, nil when it has no nulls.
func (k *kctx) ownerNulls() []uint64 { return k.owner.Data().Nulls }

func bitSet(nulls []uint64, i int) bool {
	w := i >> 6
	return w < len(nulls) && nulls[w]&(1<<uint(i&63)) != 0
}

func setBit(nulls *[]uint64, n, i int) {
	if *nulls == nil {
		*nulls = make([]uint64, (n+63)/64)
	}
	(*nulls)[i>>6] |= 1 << uint(i&63)
}

// litInt is literal argument i as an integer, when the document wrote one.
func (k *kctx) litInt(i int) (int64, bool) {
	if i >= len(k.args) || k.cols[i] != nil {
		return 0, false
	}
	v := k.args[i].asValue()
	if v.Null || v.Kind != frame.KindInt {
		return 0, false
	}
	return v.I, true
}

// litStr is literal argument i as a string, when the document wrote one.
func (k *kctx) litStr(i int) (string, bool) {
	if i >= len(k.args) || k.cols[i] != nil {
		return "", false
	}
	v := k.args[i].asValue()
	if v.Null || v.Kind != frame.KindString {
		return "", false
	}
	return v.S, true
}

// argText is column argument i's strings when it is a uniform string column.
func (k *kctx) argText(i int) ([]string, []uint64, bool) {
	if i >= len(k.cols) || k.cols[i] == nil {
		return nil, nil, false
	}
	c := k.cols[i]
	if c.Kind() != frame.KindString || !c.Uniform() {
		return nil, nil, false
	}
	d := c.Data()
	if len(d.Text) < k.n {
		return nil, nil, false
	}
	return d.Text[:k.n], d.Nulls, true
}

// argFixed is column argument i's packed values when it is a uniform column of kind.
func (k *kctx) argFixed(i int, kind frame.Kind) ([]int64, []uint64, bool) {
	if i >= len(k.cols) || k.cols[i] == nil {
		return nil, nil, false
	}
	c := k.cols[i]
	if c.Kind() != kind || !c.Uniform() {
		return nil, nil, false
	}
	d := c.Data()
	if len(d.Fixed) < k.n {
		return nil, nil, false
	}
	return d.Fixed[:k.n], d.Nulls, true
}

// anyNull ORs the null bitmaps of the columns into one, nil when none has a null.
func orNulls(n int, maps ...[]uint64) []uint64 {
	var out []uint64
	for _, m := range maps {
		if m == nil {
			continue
		}
		if out == nil {
			out = make([]uint64, (n+63)/64)
		}
		for i := 0; i < len(out) && i < len(m); i++ {
			out[i] |= m[i]
		}
	}
	return out
}
