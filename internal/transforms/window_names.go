package transforms

import (
	"github.com/xogtatech/artio-etl/internal/frame"
)

// windowNames are the registered window functions.
//
// They live in a list rather than a switch so that something can enumerate
// them. internal/envelope states how many operations this engine supports and
// checks that claim against the registries; a set that can only be asked about
// one name at a time cannot be counted, and an engine that cannot count its
// own operations cannot honestly declare them.
var windowNames = []string{
	"row_number", "rank", "dense_rank", "percent_rank", "cume_dist",
	"ntile", "lag", "lead", "nth_value", "first_value", "last_value",
	"sum", "avg", "count", "min", "max",
}

// WindowAggregate reports whether fn is an aggregate evaluated over a window,
// the one family that may run without an ORDER BY.
func WindowAggregate(fn string) bool {
	switch fn {
	case "sum", "avg", "count", "min", "max":
		return true
	}
	return false
}

// WindowNavigation is true for the functions that answer with another row's
// value: the answer is held as that row's index and fetched when wanted.
func WindowNavigation(fn string) bool {
	switch fn {
	case "lag", "lead", "first_value", "last_value", "nth_value":
		return true
	}
	return false
}

// WindowNames lists the registered window functions.
func WindowNames() []string {
	out := make([]string, len(windowNames))
	copy(out, windowNames)

	return out
}

// WindowKnown reports whether fn is one of the registered window functions.
func WindowKnown(fn string) bool {
	for _, name := range windowNames {
		if name == fn {
			return true
		}
	}

	return false
}

// WindowResultKind is the type a window function produces. The navigational
// three carry their input column's kind; the ranking family produce numbers.
func WindowResultKind(fn string, input frame.Kind) frame.Kind {
	switch fn {
	case "row_number", "rank", "dense_rank", "ntile":
		return frame.KindInt
	case "percent_rank", "cume_dist", "avg":
		return frame.KindFloat
	case "count":
		return frame.KindInt
	case "sum":
		// Spark: integral sums are bigint, everything else is taken as double.
		if input == frame.KindInt {
			return frame.KindInt
		}
		return frame.KindFloat
	default:
		return input
	}
}
