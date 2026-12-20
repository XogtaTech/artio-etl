package targets

import (
	"math"
	"math/bits"
	"unsafe"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// wrappable reports whether a column's rows can be handed to Arrow as they sit
// in the frame: int, float and timestamp (microseconds, the unit the Arrow field
// declares) stored in Fixed. Dates are stored as microseconds but written as
// days, decimals need 16-byte values, so both copy.
func wrappable(c *frame.Column, k frame.Kind) bool {
	switch k {
	case frame.KindInt, frame.KindFloat, frame.KindTimestamp:
	default:
		return false
	}
	return c.Uniform() && len(c.Data().Fixed) == c.Len()
}

// wrapFixed returns rows [from, to) of a wrappable column as an Arrow array
// without copying the values. The values buffer is the frame's own Fixed array
// seen as bytes: memory.NewBufferBytes keeps the slice it is given, and that
// slice aliases the frame's backing array, so the garbage collector keeps the
// frame's memory alive for as long as the array is. The frame must not be
// mutated afterwards; the pipeline hands a batch over once written.
//
// Nulls: the frame's bitmap has a set bit for NULL, may be shorter than the
// column, and counts from row 0; Arrow's validity has a set bit for VALID and
// counts from the array's first row. validityFrom converts. With no nulls in
// the range the validity buffer is nil and the null count 0.
func wrapFixed(c *frame.Column, k frame.Kind, dtype arrow.DataType, from, to int) arrow.Array {
	n := to - from
	d := c.Data()
	var vals *memory.Buffer
	if n > 0 {
		b := unsafe.Slice((*byte)(unsafe.Pointer(&d.Fixed[from])), n*8)
		vals = memory.NewBufferBytes(b)
	} else {
		vals = memory.NewBufferBytes(nil)
	}
	validity, nulls := validityFrom(d.Nulls, from, n)
	bufs := []*memory.Buffer{validity, vals}
	data := array.NewData(dtype, n, bufs, nil, nulls, 0)
	if validity != nil {
		validity.Release()
	}
	vals.Release()
	arr := array.MakeFromData(data)
	data.Release()
	return arr
}

// validityFrom converts n rows of the frame's null bitmap, starting at row
// from, to an Arrow validity buffer and a null count. It returns a nil buffer
// when no row in the range is null.
func validityFrom(nulls []uint64, from, n int) (*memory.Buffer, int) {
	if n <= 0 || len(nulls) == 0 {
		return nil, 0
	}
	// get64 is the 64 null bits starting at bit position p; past the end of
	// the bitmap the rows are present.
	get64 := func(p int) uint64 {
		w, sh := p>>6, uint(p&63)
		var lo, hi uint64
		if w < len(nulls) {
			lo = nulls[w]
		}
		if w+1 < len(nulls) {
			hi = nulls[w+1]
		}
		if sh == 0 {
			return lo
		}
		return lo>>sh | hi<<(64-sh)
	}
	words := (n + 63) / 64
	out := make([]uint64, words)
	count := 0
	for i := 0; i < words; i++ {
		x := get64(from + i*64)
		if rem := n - i*64; rem < 64 {
			x &= (1 << uint(rem)) - 1
		}
		count += bits.OnesCount64(x)
		valid := ^x
		if rem := n - i*64; rem < 64 {
			valid &= (1 << uint(rem)) - 1
		}
		out[i] = valid
	}
	if count == 0 {
		return nil, 0
	}
	// Little-endian hosts only matter for the byte view; the words were built
	// LSB-first, so the bytes are in Arrow order on a little-endian machine.
	// Build bytes explicitly to stay correct anywhere.
	nb := (n + 7) / 8
	buf := make([]byte, nb)
	for i := range buf {
		buf[i] = byte(out[i>>3] >> (uint(i&7) * 8)) // #nosec G115 -- byte i of the little-endian validity words: the shift selects it and byte() keeps those 8 bits by design
	}
	return memory.NewBufferBytes(buf), count
}

// wrapText returns rows [from, to) of a string column as an Arrow array over
// the frame's own bytes when the cells sit end to end in memory, which is
// how the readers and the transforms lay a column's text out (one buffer,
// each cell the next slice of it). The offsets are the only thing built;
// the values buffer is the cells' own span, so nothing is copied. A column
// whose cells are not laid out that way (a gathered or filtered frame, whose
// cells point into their source with gaps between them; a column assembled
// cell by cell) reports false and is copied through the builder as before.
// The span of touching cells lies within one allocation in practice, and the
// caller keeps the frame referenced for as long as the array lives, so the
// bytes stay valid either way.
func wrapText(c *frame.Column, from, to int) (arrow.Array, bool) {
	n := to - from
	if n == 0 || !c.Uniform() || c.Kind() != frame.KindString {
		return nil, false
	}
	d := c.Data()
	if len(d.Text) != c.Len() {
		return nil, false
	}
	text := d.Text[from:to]
	offs := make([]int32, n+1)
	var base *byte
	var baseAddr, end uintptr
	for i, s := range text {
		if len(s) == 0 {
			offs[i] = int32(end - baseAddr)
			continue
		}
		r := from + i
		if r>>6 < len(d.Nulls) && d.Nulls[r>>6]&(1<<(uint(r)&63)) != 0 {
			offs[i] = int32(end - baseAddr)
			continue
		}
		p := unsafe.StringData(s)
		a := uintptr(unsafe.Pointer(p))
		if base == nil {
			base, baseAddr, end = p, a, a
		}
		if a != end || end-baseAddr+uintptr(len(s)) > math.MaxInt32 {
			return nil, false
		}
		offs[i] = int32(a - baseAddr) // #nosec G115 -- the check above returns before a-baseAddr can pass MaxInt32 (end-baseAddr+len(s) > MaxInt32 declines the zero-copy view)
		end = a + uintptr(len(s))
	}
	offs[n] = int32(end - baseAddr)
	var vals *memory.Buffer
	if base != nil {
		vals = memory.NewBufferBytes(unsafe.Slice(base, end-baseAddr))
	} else {
		vals = memory.NewBufferBytes(nil)
	}
	offBuf := memory.NewBufferBytes(unsafe.Slice((*byte)(unsafe.Pointer(&offs[0])), (n+1)*4))
	validity, nulls := validityFrom(d.Nulls, from, n)
	data := array.NewData(arrow.BinaryTypes.String, n, []*memory.Buffer{validity, offBuf, vals}, nil, nulls, 0)
	if validity != nil {
		validity.Release()
	}
	offBuf.Release()
	vals.Release()
	arr := array.MakeFromData(data)
	data.Release()
	return arr, true
}
