package transforms

import (
	"strings"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// CompareValues orders two non-null values of any kind: numerics numerically,
// times chronologically, booleans false-before-true, everything else as text.
// Nulls count as larger than any value here, which suits the collection
// functions that share this; the window orders nulls smallest through
// windowCompare, Spark's default for a window's ORDER BY.
func CompareValues(a, b frame.Value) int {
	if a.Null && b.Null {
		return 0
	}
	if a.Null {
		return 1
	}
	if b.Null {
		return -1
	}
	af, aok := a.AsFloat()
	bf, bok := b.AsFloat()
	if aok && bok && a.Kind != frame.KindString && b.Kind != frame.KindString {
		switch {
		case af < bf:
			return -1
		case af > bf:
			return 1
		}
		return 0
	}
	if a.Kind == frame.KindDate || a.Kind == frame.KindTimestamp {
		as, bs := a.T.UnixNano(), b.T.UnixNano()
		switch {
		case as < bs:
			return -1
		case as > bs:
			return 1
		}
		return 0
	}
	return strings.Compare(a.String(), b.String())
}
