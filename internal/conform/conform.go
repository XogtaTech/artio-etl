// Package conform renders values for cross-engine comparison.
//
// Two engines only agree if something compares their answers, and what that
// something does with a number decides what the comparison is worth. This
// package exists because the comparison used to convert every number to a
// float64 and print nine significant digits before comparing:
//
//	case frame.KindInt:
//	    return fmt.Sprintf("%.9g", float64(v.I))
//
// Under that rule 9007199254740993 and 9007199254740992 are the same answer,
// and so are 1234567890123 and 1234567890124. The Spark side did the same to
// its integers and, because a Decimal is neither bytes nor a Python int, sent
// every decimal through float() as well. The engine's whole claim about money
// is that it is exact; the harness that was supposed to prove it against Spark
// could not have seen a decimal diverge.
//
// So: exact types render exactly, and the one type that is not exact carries
// the one tolerance. That is the whole design.
//
// # The permitted tolerance
//
// float32 and float64 are compared to nine significant decimal digits. They
// are approximate on both sides, the two engines round the last places
// differently for reasons that are not semantic, and a difference in the
// fifteenth digit of a double is not a divergence anyone can act on. Nothing
// else has a tolerance: integers, decimals, dates, timestamps, booleans,
// strings and containers must match exactly, and a decimal's scale is part of
// the comparison because it is part of the type.
//
// scripts/conform_canonical.py mirrors these rules for the Spark side, and
// TestTheTwoCanonicalisersAgree keeps them in step.
package conform

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"

	"github.com/xogtatech/artio-etl/internal/decimal"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// FloatDigits is the significant-digit tolerance applied to approximate
// numbers, and to nothing else.
const FloatDigits = 9

// Canonical renders a value so two engines are compared on meaning rather than
// formatting. A null renders as the empty string; callers carry nullness
// separately so that a null and an empty string stay distinguishable.
func Canonical(v frame.Value) string {
	if v.Null {
		return ""
	}
	switch v.Kind {
	case frame.KindInt:
		// Exact. Every digit, however many there are.
		return strconv.FormatInt(v.I, 10)

	case frame.KindDecimal:
		// Exact, and rendered at its own scale: decimal(10,2) holding 1.50 is
		// not decimal(10,1) holding 1.5, and a harness that cannot tell them
		// apart cannot check the scale arithmetic either.
		return decimal.FormatWide(v.Unscaled(), v.Scale)

	case frame.KindFloat:
		switch {
		case math.IsNaN(v.F):
			return "NaN"
		case math.IsInf(v.F, 1):
			return "Infinity"
		case math.IsInf(v.F, -1):
			return "-Infinity"
		}

		return fmt.Sprintf("%.*g", FloatDigits, v.F)

	case frame.KindBool:
		return strconv.FormatBool(v.B)

	case frame.KindDate:
		// The way Spark prints a date, so the two are compared on meaning
		// rather than on RFC3339 versus SQL formatting.
		return v.T.UTC().Format("2006-01-02")

	case frame.KindTimestamp:
		// Microseconds when there are any, trailing zeros trimmed, as the
		// Spark side renders them: a timestamp that differs in the sixth digit
		// is a different answer.
		s := v.T.UTC().Format("2006-01-02 15:04:05")
		if us := v.T.UTC().Nanosecond() / 1000; us != 0 {
			s += strings.TrimRight(fmt.Sprintf(".%06d", us), "0")
		}
		return s

	case frame.KindList:
		// A collector's cell, rendered elementwise so the comparison is on the
		// elements and their order rather than on either engine's formatting —
		// and so that an exact element inside a list stays exact.
		parts := make([]string, 0, v.ListLen())
		for i := 0; i < v.ListLen(); i++ {
			parts = append(parts, Canonical(v.ListAt(i)))
		}

		return "[" + strings.Join(parts, ",") + "]"

	case frame.KindMap:
		// Entries, sorted: a map has no order to compare. The Spark side
		// reads a map through Python's dict, which iterates in the JVM hash
		// map's order, not the order Spark holds the entries in, so an
		// order-sensitive rendering would report a difference that is only
		// the Python bridge. Order that matters is compared through
		// map_keys, map_values and map_entries, which answer arrays.
		parts := make([]string, 0, v.MapLen())
		for i := 0; i < v.MapLen(); i++ {
			parts = append(parts, Canonical(v.MapKey(i))+":"+Canonical(v.MapValue(i)))
		}
		sort.Strings(parts)

		return "{" + strings.Join(parts, ",") + "}"

	case frame.KindStruct:
		// Field name and value, in field order.
		names := v.StructNames()
		parts := make([]string, 0, len(names))
		for i, n := range names {
			parts = append(parts, n+":"+Canonical(v.StructAt(i)))
		}

		return "{" + strings.Join(parts, ",") + "}"

	default:
		return v.String()
	}
}

// TypeName is the result type, in the vocabulary Spark's typeof() uses.
//
// It is compared alongside the value because a value alone hides a whole class
// of divergence. round() on a decimal answers 123.5 in both engines; in Spark
// that answer is a decimal and here it was a double. The rendered values match,
// so a value-only diff is clean — and a money column has silently become
// approximate, which is exactly what the exact-numbers guarantee exists to
// prevent.
//
// A decimal carries its scale, because scale is part of the type and the
// engine tracks it on the value. Precision is not: a frame.Value knows what it
// holds and not how wide the column was declared, so the comparison is on the
// scale, and DecimalPrecisionIsNotCompared says so where a reader will see it.
func TypeName(v frame.Value) string {
	if v.Kind == frame.KindDecimal {
		return fmt.Sprintf("decimal(*,%d)", v.Scale)
	}

	return v.Kind.String()
}

// DecimalPrecisionIsNotCompared records the one thing TypeName leaves out, so
// that it is a stated limit rather than an omission somebody discovers.
const DecimalPrecisionIsNotCompared = "a frame.Value carries scale but not the declared precision, " +
	"so decimal types are compared on scale alone"
