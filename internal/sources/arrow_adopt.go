package sources

// Fixed-width columns handed over without a copy.
//
// A decoded Arrow batch is plain Go memory that nothing else will touch once
// the batch has been converted, so for the types whose Arrow layout is the
// frame's (int64, float64 as its bits, timestamp[us] as microseconds) the
// frame column can simply keep the array's values slice. That removes one
// allocation and one copy of every such column. Nulls are the one thing that
// differs (Arrow marks the valid cells, the frame the null ones), and the
// bitmap is inverted a word at a time.
//
// It returns nil for anything else, and the caller falls back to bulkFromArrow.

import (
	"unsafe"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"

	"github.com/xogtatech/artio-etl/internal/frame"
)

func adoptFromArrow(col arrow.Array, want frame.Field) *frame.Column {
	var vals []int64
	switch a := col.(type) {
	case *array.Int64:
		if want.Kind != frame.KindInt {
			return nil
		}
		vals = a.Int64Values()
	case *array.Float64:
		if want.Kind != frame.KindFloat {
			return nil
		}
		f := a.Float64Values()
		if len(f) > 0 {
			// frame.PackFloat is the identity on the bits.
			vals = unsafe.Slice((*int64)(unsafe.Pointer(&f[0])), len(f))
		}
	case *array.Timestamp:
		if want.Kind != frame.KindTimestamp {
			return nil
		}
		if tt, ok := a.DataType().(*arrow.TimestampType); !ok || tt.Unit != arrow.Microsecond {
			return nil
		}
		t := a.TimestampValues()
		if len(t) > 0 {
			vals = unsafe.Slice((*int64)(unsafe.Pointer(&t[0])), len(t))
		}
	default:
		return nil
	}
	n := col.Len()
	if len(vals) != n {
		return nil
	}
	vals = vals[:n:n]
	var nulls []uint64
	if col.NullN() > 0 {
		nulls = nullBitmap(col)
		for r := range vals {
			if nulls[r>>6]>>(uint(r)&63)&1 == 1 {
				vals[r] = 0
			}
		}
	}
	return frame.AdoptFixed(want, vals, nulls)
}

// nullBitmap is the frame's null bitmap (bit set = null) for an array.
func nullBitmap(col arrow.Array) []uint64 {
	n := col.Len()
	out := make([]uint64, (n+63)/64)
	bm := col.NullBitmapBytes()
	off := col.Data().Offset()
	if off%8 == 0 && bm != nil {
		bm = bm[off/8:]
		full := n / 64
		for w := 0; w < full; w++ {
			out[w] = ^leUint64(bm[w*8:])
		}
		for r := full * 64; r < n; r++ {
			if col.IsNull(r) {
				out[r>>6] |= 1 << (uint(r) & 63)
			}
		}
		return out
	}
	for r := 0; r < n; r++ {
		if col.IsNull(r) {
			out[r>>6] |= 1 << (uint(r) & 63)
		}
	}
	return out
}

func leUint64(b []byte) uint64 {
	_ = b[7]
	return uint64(b[0]) | uint64(b[1])<<8 | uint64(b[2])<<16 | uint64(b[3])<<24 |
		uint64(b[4])<<32 | uint64(b[5])<<40 | uint64(b[6])<<48 | uint64(b[7])<<56
}
