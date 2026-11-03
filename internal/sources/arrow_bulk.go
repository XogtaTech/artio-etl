package sources

import (
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"

	"github.com/xogtatech/snook-etl/internal/frame"
)

// Column at a time, instead of cell at a time.
//
// A scan's inner loop used to be `dst.Append(valueFromArrow(col, r, field))`
// for every cell of every batch. That is one 80-byte Value per cell — for a
// fifty-column table of five million rows, 250 million of them, none of which
// outlives the call — and the profile said so: the conversion was a third of
// the run's CPU and most of its garbage.
//
// Arrow already holds the batch as typed arrays and the frame already stores
// columns as typed slices, so for the types that line up the conversion is a
// loop over a slice into a slice, or in the best case a copy. This takes that
// path where it is exactly equivalent and returns false everywhere else, which
// leaves the per-cell path to answer for the cases it is needed for: declared
// types that disagree with the file's, decimals, containers, and anything a
// future Arrow type brings.
//
// Equivalence with valueFromArrow is the whole contract here, and it is what
// the tests in arrow_bulk_test.go check, type by type, including the nulls.
func bulkFromArrow(dst *frame.Column, col arrow.Array, want frame.Field) bool {
	n := col.Len()
	var null func(int) bool
	if col.NullN() > 0 {
		null = col.IsNull
	}
	switch a := col.(type) {
	case *array.Int64:
		if want.Kind != frame.KindInt {
			return false
		}
		// The array's own backing slice: append copies it, and nulls are
		// zeroed by AppendFixed afterwards.
		dst.AppendFixed(a.Int64Values(), null)
	case *array.Int32:
		if want.Kind != frame.KindInt {
			return false
		}
		src := a.Int32Values()
		vals := make([]int64, n)
		for i, v := range src {
			vals[i] = int64(v)
		}
		dst.AppendFixed(vals, null)
	case *array.Float64:
		if want.Kind != frame.KindFloat {
			return false
		}
		vals := make([]int64, n)
		for i, v := range a.Float64Values() {
			vals[i] = frame.PackFloat(v)
		}
		dst.AppendFixed(vals, null)
	case *array.Float32:
		if want.Kind != frame.KindFloat {
			return false
		}
		vals := make([]int64, n)
		for i, v := range a.Float32Values() {
			vals[i] = frame.PackFloat(float64(v))
		}
		dst.AppendFixed(vals, null)
	case *array.Boolean:
		if want.Kind != frame.KindBool {
			return false
		}
		vals := make([]int64, n)
		for i := range vals {
			if a.Value(i) {
				vals[i] = 1
			}
		}
		dst.AppendFixed(vals, null)
	case *array.String:
		if want.Kind != frame.KindString {
			return false
		}
		vals := make([]string, n)
		for i := range vals {
			if null == nil || !null(i) {
				vals[i] = a.Value(i)
			}
		}
		dst.AppendText(vals, null)
	case *array.LargeString:
		if want.Kind != frame.KindString {
			return false
		}
		vals := make([]string, n)
		for i := range vals {
			if null == nil || !null(i) {
				vals[i] = a.Value(i)
			}
		}
		dst.AppendText(vals, null)
	case *array.Date32:
		if want.Kind != frame.KindDate {
			return false
		}
		vals := make([]int64, n)
		for i, d := range a.Date32Values() {
			// Date32 is days since the epoch, and a frame date is the same
			// instant in microseconds — the multiplication ToTime().UnixMicro()
			// performs, without building a time.Time per cell.
			vals[i] = int64(d) * 24 * 60 * 60 * 1e6
		}
		dst.AppendFixed(vals, null)
	case *array.Timestamp:
		if want.Kind != frame.KindTimestamp {
			return false
		}
		unit := arrow.Microsecond
		if tt, ok := a.DataType().(*arrow.TimestampType); ok {
			unit = tt.Unit
		}
		// Seconds, milliseconds and microseconds scale exactly. Nanoseconds
		// do not divide the way a time.Time truncates before the epoch, so
		// that unit keeps the slower path that is known to agree.
		var mul int64
		switch unit {
		case arrow.Second:
			mul = 1e6
		case arrow.Millisecond:
			mul = 1e3
		case arrow.Microsecond:
			mul = 1
		default:
			return false
		}
		vals := make([]int64, n)
		for i, v := range a.TimestampValues() {
			vals[i] = int64(v) * mul
		}
		dst.AppendFixed(vals, null)
	default:
		return false
	}
	return true
}
