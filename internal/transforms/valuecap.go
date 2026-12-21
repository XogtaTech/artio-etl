package transforms

import (
	"fmt"
	"sync/atomic"
	"unicode/utf8"
	"unsafe"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// DefaultMaxValueBytes is the most one call of a growing function — repeat,
// space, array_repeat, lpad, rpad — may produce for one row: 16 MiB. Their
// count can come from the data, and without a ceiling one row asking for a
// billion is a billion-byte allocation (array_repeat with a million was
// 126 MiB for a single cell). Spark has no such ceiling short of its 2 GiB
// array limit; a value of more than 16 MiB in a row-oriented pipeline is a
// mistake far more often than a design, and --max-value-size raises it.
const DefaultMaxValueBytes int64 = 16 << 20

var maxValueBytes atomic.Int64

func init() { maxValueBytes.Store(DefaultMaxValueBytes) }

// SetMaxValueBytes sets the ceiling for this process; n <= 0 restores the
// default.
func SetMaxValueBytes(n int64) {
	if n <= 0 {
		n = DefaultMaxValueBytes
	}
	maxValueBytes.Store(n)
}

// MaxValueBytes is the ceiling in force.
func MaxValueBytes() int64 { return maxValueBytes.Load() }

var valueHeader = int64(unsafe.Sizeof(frame.Value{}))

// approxValueBytes is the in-memory size of one cell: the Value itself, the
// text it carries and, for a list, its elements'.
func approxValueBytes(v frame.Value) int64 {
	n := valueHeader + int64(len(v.S))
	if v.Kind == frame.KindList && !v.Null {
		for i := 0; i < v.ListLen(); i++ {
			n += approxValueBytes(v.ListAt(i))
		}
	}
	return n
}

// checkGrowth refuses an output of count units of unit bytes each before it
// is allocated. The product is never formed when it would overflow.
func checkGrowth(fn string, count, unit int64) error {
	limit := MaxValueBytes()
	if count <= 0 {
		return nil
	}
	if unit < 1 {
		unit = 1
	}
	if count > limit/unit {
		return fmt.Errorf(
			"VALUE_TOO_LARGE: %s would produce about %s for one row (%d x %d bytes), over the "+
				"%s ceiling on one value; the count comes from the data or the document — "+
				"check it, or raise the ceiling with --max-value-size",
			fn, humanBytes(count, unit), count, unit, humanBytes(limit, 1))
	}
	return nil
}

func humanBytes(count, unit int64) string {
	f := float64(count) * float64(unit)
	switch {
	case f >= 1<<30:
		return fmt.Sprintf("%.1f GiB", f/(1<<30))
	case f >= 1<<20:
		return fmt.Sprintf("%.1f MiB", f/(1<<20))
	case f >= 1<<10:
		return fmt.Sprintf("%.1f KiB", f/(1<<10))
	}
	return fmt.Sprintf("%.0f bytes", f)
}

// padUnit is the bytes one rune of fill costs, on average.
func padUnit(fill string) int64 {
	r := utf8.RuneCountInString(fill)
	if r == 0 {
		return 1
	}
	return (int64(len(fill)) + int64(r) - 1) / int64(r)
}
