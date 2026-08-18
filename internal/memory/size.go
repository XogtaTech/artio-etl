package memory

import (
	"unsafe"

	"github.com/xogtatech/etl-engine-go/internal/frame"
)

// ValueSize is what one materialised cell costs in the row view.
//
// `frame.Value` is a tagged union holding every kind inline — an int64, a
// float64, a bool, a string header and a `time.Time` — so as a row it costs the
// same 80 bytes whether it holds a boolean or a timestamp. That figure used to
// be the dominant term in every estimate here, because it was also what a frame
// stored. It no longer is: a frame stores columns, and a Value now exists only
// for the row an operator is looking at. What ValueSize measures today is the
// cost of the row view, which is bounded by the number of rows in flight rather
// than by the size of the data.
var ValueSize = int64(unsafe.Sizeof(frame.Value{}))

// sliceHeader is the cost of the []Value that holds a materialised row.
const sliceHeader = int64(unsafe.Sizeof([]frame.Value{}))

// SizeOfRow estimates the bytes one materialised row retains.
//
// This is still the right measure for rows that genuinely exist as rows: the
// ones a spilling join reads back off disk into a partition it is about to
// build a hash table over. Strings are counted by their contents because that
// is the only part of a row whose size varies, and a wide text column is
// exactly the case where a run that fits by row count does not fit by bytes.
func SizeOfRow(row []frame.Value) int64 {
	n := sliceHeader + int64(len(row))*ValueSize
	for i := range row {
		n += int64(len(row[i].S))
	}
	return n
}

// sampleLimit is how many rows are measured before extrapolating.
const sampleLimit = 1024

// SizeOfRows estimates the bytes a set of materialised rows retains, sampling
// large inputs.
func SizeOfRows(rows [][]frame.Value) int64 {
	if len(rows) == 0 {
		return 0
	}
	if len(rows) <= sampleLimit {
		var n int64
		for _, r := range rows {
			n += SizeOfRow(r)
		}
		return n
	}
	// Stride across the whole slice rather than reading the first N: rows
	// arriving from a source are often ordered, and a leading sample of an
	// ordered frame is a biased one.
	stride := len(rows) / sampleLimit
	var sampled, count int64
	for i := 0; i < len(rows); i += stride {
		sampled += SizeOfRow(rows[i])
		count++
	}
	return sampled / count * int64(len(rows))
}

// SizeOfFrame is the bytes a frame retains.
//
// Under columnar storage this is no longer an estimate. A column knows its cell
// count, its null bitmap's size and — for a text column — the length of every
// string it holds, so the frame can add them up exactly and cheaply. The
// striding sample above existed because walking ten million rows to decide how
// to walk them was not worth it; walking a handful of columns is.
//
// The one place it still errs high is string contents, which are counted per
// cell even though equal strings share their bytes. A budget that overestimates
// spills a little early, which is the direction to be wrong in.
func SizeOfFrame(f *frame.Frame) int64 {
	if f == nil {
		return 0
	}
	return f.Bytes()
}
