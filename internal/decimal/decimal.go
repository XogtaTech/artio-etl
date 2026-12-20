// Package decimal is exact base-ten arithmetic for money.
//
// A decimal is an unscaled integer and a scale: 12345 at scale 2 is 123.45.
// This is how Parquet, Iceberg and Arrow all store DECIMAL(p,s), so a value
// read from a source, carried through a pipeline and written to a table
// never passes through a representation that cannot hold it.
//
// Why not float64, which is what this engine used to do. A binary float
// cannot represent 0.1, so a column of pennies accumulates error that grows
// with the number of rows: summing 0.01 ten million times gives
// 100000.00000021938 rather than 100000. Nothing reports it. Worse for a
// multi-cloud claim: the same engine makes the same error in all three
// clouds, so three matching answers look like corroboration and are not.
//
// Two widths, one meaning. A decimal of up to 18 digits keeps its unscaled
// value in an int64, which is what keeps the common case — money — as fast as
// integer arithmetic: the functions in this file. A wider one, up to the 38
// digits Spark, Parquet and Iceberg allow, keeps it in an Int128 (int128.go),
// and its arithmetic follows Spark's result-type rules (spark.go). Neither is
// ever rounded or wrapped silently: a result that does not fit its type is an
// error, or a null where Spark's try_ forms answer one.
package decimal

import (
	"errors"
	"fmt"
	"math"
	"strings"
)

// MaxPrecision is the widest decimal this engine carries: 38 digits, as in
// Spark, Parquet and Iceberg.
const MaxPrecision = 38

// NarrowPrecision is the number of significant digits an int64 unscaled value
// holds: 10^18 fits, 10^19 does not. A decimal declared this narrow, or whose
// value happens to be, takes the int64 path; the functions in this file work
// on that path and refuse anything wider with ErrOverflow.
const NarrowPrecision = 18

// ErrOverflow is returned when a result does not fit the digits it is
// allowed: 18 for the int64 functions in this file, the result type's
// precision for the Spark arithmetic in spark.go.
//
// Returned rather than wrapped around silently: a sum of money that overflowed
// is not a smaller number, it is an unanswered question.
var ErrOverflow = errors.New("decimal: the result does not fit its precision")

var pow10 = [...]int64{
	1, 10, 100, 1000, 10_000, 100_000, 1_000_000, 10_000_000, 100_000_000,
	1_000_000_000, 10_000_000_000, 100_000_000_000, 1_000_000_000_000,
	10_000_000_000_000, 100_000_000_000_000, 1_000_000_000_000_000,
	10_000_000_000_000_000, 100_000_000_000_000_000, 1_000_000_000_000_000_000,
}

// Rounding decides what happens to a digit that cannot be kept.
type Rounding int

const (
	// HalfUp rounds .5 away from zero. Spark's default for decimal division,
	// and what this engine uses so a migrated pipeline gets the same answers.
	HalfUp Rounding = iota
	// HalfEven rounds .5 to the even neighbour — "banker's rounding", which
	// does not drift upward over many roundings. Available because some
	// jurisdictions require it.
	HalfEven
)

// Parse reads a decimal literal into an unscaled value at the given scale.
//
// Exact or an error: "1.005" at scale 2 is refused rather than rounded,
// because a value arriving with more precision than the column declares is a
// contract violation and quietly rounding it is how the wrong number gets
// into a ledger.
func Parse(text string, scale int32) (int64, error) {
	s := strings.TrimSpace(text)
	if s == "" {
		return 0, errors.New("decimal: empty")
	}
	neg := false
	switch s[0] {
	case '+':
		s = s[1:]
	case '-':
		neg, s = true, s[1:]
	}
	if s == "" {
		return 0, fmt.Errorf("decimal: %q is a sign and nothing else", text)
	}

	intPart, fracPart, hasFrac := strings.Cut(s, ".")
	if !hasFrac {
		fracPart = ""
	}
	// A trailing run of zeros beyond the scale is not extra information, and
	// refusing "1.2300" for a scale-2 column would reject a value the column
	// can hold exactly.
	if len(fracPart) > int(scale) {
		trimmed := strings.TrimRight(fracPart[scale:], "0")
		if trimmed != "" {
			return 0, fmt.Errorf(
				"decimal: %q needs %d decimal places, the column holds %d",
				text, len(strings.TrimRight(fracPart, "0")), scale)
		}
		fracPart = fracPart[:scale]
	}
	digits := intPart + fracPart + strings.Repeat("0", int(scale)-len(fracPart))
	if digits == "" {
		return 0, fmt.Errorf("decimal: %q has no digits", text)
	}

	var out int64
	for i := 0; i < len(digits); i++ {
		c := digits[i]
		if c < '0' || c > '9' {
			return 0, fmt.Errorf("decimal: %q is not a number", text)
		}
		if out > (math.MaxInt64-int64(c-'0'))/10 {
			return 0, ErrOverflow
		}
		out = out*10 + int64(c-'0')
	}
	if neg {
		out = -out
	}

	return out, nil
}

// Format renders an unscaled value at a scale, exactly.
func Format(unscaled int64, scale int32) string {
	if scale <= 0 {
		return fmt.Sprintf("%d", unscaled)
	}
	sign := ""
	u := unscaled
	if u < 0 {
		sign = "-"
		// Negating math.MinInt64 overflows, so the digits are taken from the
		// unsigned magnitude instead.
		return sign + formatMagnitude(uint64(-(u+1))+1, scale) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
	}

	return sign + formatMagnitude(uint64(u), scale)
}

func formatMagnitude(u uint64, scale int32) string {
	digits := fmt.Sprintf("%0*d", scale+1, u)
	cut := len(digits) - int(scale)

	return digits[:cut] + "." + digits[cut:]
}

// Rescale moves a value between scales without losing anything.
//
// Scaling up multiplies; scaling down is refused unless the digits being
// dropped are zeros. A silent truncation here is a silent loss of money.
func Rescale(unscaled int64, from, to int32) (int64, error) {
	switch {
	case from == to:
		return unscaled, nil
	case to > from:
		shift := to - from
		if shift >= int32(len(pow10)) {
			return 0, ErrOverflow
		}
		factor := pow10[shift]
		if unscaled != 0 && (unscaled > math.MaxInt64/factor || unscaled < math.MinInt64/factor) {
			return 0, ErrOverflow
		}

		return unscaled * factor, nil
	default:
		shift := from - to
		if shift >= int32(len(pow10)) {
			return 0, fmt.Errorf("decimal: cannot drop %d places without loss", shift)
		}
		factor := pow10[shift]
		if unscaled%factor != 0 {
			return 0, fmt.Errorf("decimal: %s does not fit at scale %d",
				Format(unscaled, from), to)
		}

		return unscaled / factor, nil
	}
}

// Add sums two values already at the same scale.
func Add(a, b int64) (int64, error) {
	sum := a + b
	// Overflow in two's complement shows as a sum whose sign disagrees with
	// both addends.
	if (a > 0 && b > 0 && sum < 0) || (a < 0 && b < 0 && sum >= 0) {
		return 0, ErrOverflow
	}
	if !fits(sum) {
		return 0, ErrOverflow
	}

	return sum, nil
}

// Sub subtracts b from a, both at the same scale.
func Sub(a, b int64) (int64, error) {
	if b == math.MinInt64 {
		return 0, ErrOverflow
	}

	return Add(a, -b)
}

// Mul multiplies two values; the result's scale is the sum of theirs.
func Mul(a, b int64) (int64, error) {
	if a == 0 || b == 0 {
		return 0, nil
	}
	product := a * b
	if product/b != a || !fits(product) {
		return 0, ErrOverflow
	}

	return product, nil
}

// Div divides a (at scale sa) by b (at scale sb) to a result at scale target,
// rounding what will not fit.
//
// Division is the one operation that cannot be exact — 1/3 has no decimal
// form — so the scale and the rounding are declared rather than inferred.
func Div(a, b int64, sa, sb, target int32, mode Rounding) (int64, error) {
	if b == 0 {
		return 0, errors.New("decimal: division by zero")
	}
	// a/b at scale (sa-sb); to land at `target` the numerator is shifted by
	// (target - sa + sb), plus one more digit to round on.
	shift := target - sa + sb + 1
	if shift < 0 || shift >= int32(len(pow10)) {
		return 0, fmt.Errorf("decimal: cannot divide to scale %d from scales %d and %d", target, sa, sb)
	}
	factor := pow10[shift]
	if a != 0 && (a > math.MaxInt64/factor || a < math.MinInt64/factor) {
		return 0, ErrOverflow
	}

	scaled := a * factor / b
	// The extra digit decides the rounding, then leaves.
	last := scaled % 10
	out := scaled / 10
	if last < 0 {
		last = -last
	}
	negative := (a < 0) != (b < 0)
	switch {
	case last > 5, last == 5 && mode == HalfUp,
		last == 5 && mode == HalfEven && out%2 != 0:
		if negative {
			out--
		} else {
			out++
		}
	}
	if !fits(out) {
		return 0, ErrOverflow
	}

	return out, nil
}

// Compare orders two values that may be at different scales.
func Compare(a int64, sa int32, b int64, sb int32) (int, error) {
	switch {
	case sa == sb:
	case sa < sb:
		lifted, err := Rescale(a, sa, sb)
		if err != nil {
			return 0, err
		}
		a = lifted
	default:
		lifted, err := Rescale(b, sb, sa)
		if err != nil {
			return 0, err
		}
		b = lifted
	}
	switch {
	case a < b:
		return -1, nil
	case a > b:
		return 1, nil
	default:
		return 0, nil
	}
}

// Float is the lossy reading, for the places that genuinely want one — a
// histogram bucket, a ratio in a report. Named so a caller cannot reach it by
// accident.
func Float(unscaled int64, scale int32) float64 {
	if scale <= 0 || int(scale) >= len(pow10) {
		return float64(unscaled)
	}

	return float64(unscaled) / float64(pow10[scale])
}

func fits(v int64) bool {
	return v > -pow10[NarrowPrecision] && v < pow10[NarrowPrecision]
}

// ParseType reads "decimal(11, 2)" or "numeric(9,2)" into precision and scale.
//
// A bare "decimal" is decimal(10,0), which is what Spark makes of it, and
// "decimal(5)" is decimal(5,0). Up to 38 digits are carried exactly; a wider
// declaration is refused, because there is no exact representation to give it.
func ParseType(t string) (precision, scale int32, ok bool, err error) {
	s := strings.ToLower(strings.TrimSpace(t))
	name, rest, found := strings.Cut(s, "(")
	name = strings.TrimSpace(name)
	if name != "decimal" && name != "numeric" && name != "dec" {
		return 0, 0, false, nil
	}
	if !found {
		return 10, 0, true, nil
	}
	args, closed := strings.CutSuffix(strings.TrimSpace(rest), ")")
	if !closed {
		return 0, 0, true, fmt.Errorf("%q is missing its closing bracket", t)
	}
	pText, sText, hasScale := strings.Cut(args, ",")
	if _, e := fmt.Sscanf(strings.TrimSpace(pText), "%d", &precision); e != nil {
		return 0, 0, true, fmt.Errorf("%q: precision is not a number", t)
	}
	if hasScale {
		if _, e := fmt.Sscanf(strings.TrimSpace(sText), "%d", &scale); e != nil {
			return 0, 0, true, fmt.Errorf("%q: scale is not a number", t)
		}
	}
	switch {
	case precision < 1:
		return 0, 0, true, fmt.Errorf("%q: precision must be at least 1", t)
	case precision > MaxPrecision:
		return 0, 0, true, fmt.Errorf(
			"%q: decimal precision %d exceeds the maximum of %d. A wider decimal "+
				"is refused rather than rounded", t, precision, MaxPrecision)
	case scale < 0 || scale > precision:
		return 0, 0, true, fmt.Errorf("%q: scale must be between 0 and the precision", t)
	}

	return precision, scale, true, nil
}

// Round moves a value to a new scale, rounding rather than refusing.
//
// Rescale is the strict one: it will not drop a place that carries a digit,
// because a silent loss inside arithmetic is the thing this package exists to
// prevent. Rounding is a different act — the caller asked for two decimal
// places and means it — so it gets its own name, and the mode says which way
// the halves go. round() in SQL is HalfUp; bround() is HalfEven.
//
// Widening is exact and defers to Rescale.
func Round(unscaled int64, from, to int32, mode Rounding) (int64, error) {
	if to >= from {
		return Rescale(unscaled, from, to)
	}
	shift := from - to
	if shift >= int32(len(pow10)) {
		// Every digit is dropped, so the answer is zero or one unit of the
		// target scale depending on the leading digit — and at this distance
		// the value is smaller than half a unit either way.
		return 0, nil
	}
	factor := pow10[shift]
	q, r := unscaled/factor, unscaled%factor
	if r == 0 {
		return q, nil
	}

	// Compare twice the remainder against the factor rather than halving the
	// factor: an odd factor cannot be halved exactly, and integer division
	// would quietly bias every tie downward.
	neg := r < 0
	if neg {
		r = -r
	}
	twice := r * 2
	up := false
	switch {
	case twice > factor:
		up = true
	case twice == factor:
		// The tie. HalfUp goes away from zero; HalfEven goes to the even
		// neighbour, which is what stops a long column of .5s drifting upward.
		up = mode == HalfUp || (mode == HalfEven && q%2 != 0)
	}
	if up {
		if neg {
			q--
		} else {
			q++
		}
	}

	return q, nil
}
