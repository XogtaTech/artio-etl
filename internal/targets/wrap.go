package targets

import (
	"math/bits"
	"unsafe"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"

	"github.com/xogtatech/snook-etl/internal/frame"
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
		buf[i] = byte(out[i>>3] >> (uint(i&7) * 8))
	}
	return memory.NewBufferBytes(buf), count
}
