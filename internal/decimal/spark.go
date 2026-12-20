package decimal

import (
	"errors"
	"fmt"
	"math"
	"math/big"
	"math/bits"
)

// Spark's decimal arithmetic: the result types of + - * / %, and the
// arithmetic that lands a value in them.
//
// The rules are the documented ones (Spark SQL's "Decimal precision and
// scale" rules, with spark.sql.decimalOperations.allowPrecisionLoss at its
// default of true):
//
//	a + b, a - b   p = max(s1,s2) + max(p1-s1, p2-s2) + 1   s = max(s1,s2)
//	a * b          p = p1 + p2 + 1                         s = s1 + s2
//	a / b          p = p1 - s1 + s2 + max(6, s1+p2+1)      s = max(6, s1+p2+1)
//	a % b          p = min(p1-s1, p2-s2) + max(s1,s2)      s = max(s1,s2)
//
// and a type wider than 38 digits is brought back to 38 by giving up scale,
// but never below min(s, 6) places (Adjust). The exact answer is then rounded
// half up to the result scale, once, and a value that still needs more digits
// than the result precision is an overflow — an error under ANSI, which is
// Spark 4's default and this engine's only mode, and null in the try_ forms.
//
// An integer operand takes part as decimal(20,0), Spark's bigint, or
// decimal(10,0) when it fits an int; this engine has one integer width and
// chooses by value (see IntPrecision).

// MinAdjustedScale is the fewest places Adjust leaves a result that had more.
const MinAdjustedScale = 6

// Adjust brings a result type wider than 38 digits back to 38, the way
// allowPrecisionLoss does: the integer digits are kept and the scale gives
// up what it must, down to min(s, 6).
func Adjust(p, s int32) (int32, int32) {
	if p <= MaxPrecision {
		return p, s
	}
	intDigits := p - s
	minScale := min(s, MinAdjustedScale)
	return MaxPrecision, max(MaxPrecision-intDigits, minScale)
}

// Bounded caps a precision and scale at 38, without the adjustment: the rule
// for sum and avg's result types.
func Bounded(p, s int32) (int32, int32) {
	return min(p, MaxPrecision), min(s, MaxPrecision)
}

// AddType is the result type of a + b and a - b.
func AddType(p1, s1, p2, s2 int32) (int32, int32) {
	s := max(s1, s2)
	return Adjust(s+max(p1-s1, p2-s2)+1, s)
}

// MulType is the result type of a * b.
func MulType(p1, s1, p2, s2 int32) (int32, int32) {
	return Adjust(p1+p2+1, s1+s2)
}

// DivType is the result type of a / b.
func DivType(p1, s1, p2, s2 int32) (int32, int32) {
	s := max(MinAdjustedScale, s1+p2+1)
	return Adjust(p1-s1+s2+s, s)
}

// RemType is the result type of a % b, pmod included.
func RemType(p1, s1, p2, s2 int32) (int32, int32) {
	s := max(s1, s2)
	return Adjust(min(p1-s1, p2-s2)+s, s)
}

// SumType is sum's result type over decimal(p,s): ten more integer digits.
func SumType(p, s int32) (int32, int32) { return Bounded(p+10, s) }

// AvgType is avg's result type over decimal(p,s): four more digits each side.
func AvgType(p, s int32) (int32, int32) { return Bounded(p+4, s+4) }

// WiderType is the type two decimals meet at to be compared, or to be one
// column (greatest, least, coalesce, a CASE): the larger scale and the larger
// integer part, and when the two need more than 38 digits the integer part
// wins and the scale gives up what it must — Spark's
// DecimalType.boundedPreferIntegralDigits. decimal(38,10) against
// decimal(38,2) is decimal(38,2): 1.0123456789 compares equal to 1.01 there,
// because both are rounded to two places first.
func WiderType(p1, s1, p2, s2 int32) (int32, int32) {
	s := max(s1, s2)
	p := max(p1-s1, p2-s2) + s
	if p <= MaxPrecision {
		return p, s
	}
	return MaxPrecision, max(0, s-(p-MaxPrecision))
}

// CompareSpark orders two exact operands the way a Spark comparison does:
// both are cast to WiderType (rounding half up where that type has fewer
// places than an operand) and then compared exactly. For any pair whose
// wider type fits 38 digits — every pair of decimals of up to 18 digits
// among them — that is the exact comparison.
func CompareSpark(a, b Number) int {
	_, s := WiderType(a.Prec, a.Scale, b.Prec, b.Scale)
	if s >= a.Scale && s >= b.Scale {
		if a.U.IsInt64() && b.U.IsInt64() {
			if c, err := Compare(a.U.Int64(), a.Scale, b.U.Int64(), b.Scale); err == nil {
				return c
			}
		}
		return CompareWide(a.U, a.Scale, b.U, b.Scale)
	}
	x, y := a.U, b.U
	if a.Scale > s {
		x = x.RoundPow10(a.Scale-s, HalfUp)
	}
	if b.Scale > s {
		y = y.RoundPow10(b.Scale-s, HalfUp)
	}
	return CompareWide(x, min(a.Scale, s), y, min(b.Scale, s))
}

// IntPrecision is the decimal precision an integer operand takes part with:
// Spark's int is decimal(10,0) and its bigint decimal(20,0).
func IntPrecision(v int64) int32 {
	if v >= -1<<31 && v < 1<<31 {
		return 10
	}
	return 20
}

// PrecisionOf is the precision a literal holding u at scale has: its digit
// count, and at least its scale (0.05 is decimal(2,2)).
func PrecisionOf(u Int128, scale int32) int32 {
	return max(u.Digits(), scale, 1)
}

// Number is an exact operand: an unscaled value, its scale and its type's
// precision.
type Number struct {
	U     Int128
	Scale int32
	Prec  int32
}

// OverflowError is a value that does not fit its type. It wraps ErrOverflow.
type OverflowError struct {
	Value     string // the value that did not fit, rendered
	Precision int32
	Scale     int32
}

func (e *OverflowError) Error() string {
	return fmt.Sprintf("NUMERIC_VALUE_OUT_OF_RANGE: %s cannot be represented as Decimal(%d, %d); "+
		"Spark (ANSI) raises here too, the try_ forms answer NULL",
		e.Value, e.Precision, e.Scale)
}

func (e *OverflowError) Unwrap() error { return ErrOverflow }

// ErrDivideByZero is a zero divisor in / or %.
var ErrDivideByZero = errors.New("decimal: division by zero")

// Arith applies + - * / % to two exact operands under Spark's rules: the
// result type, one rounding half up to its scale, and an *OverflowError when
// the value does not fit it.
func Arith(op byte, a, b Number) (Number, error) {
	if a.Prec <= NarrowPrecision && b.Prec <= NarrowPrecision && a.U.IsInt64() && b.U.IsInt64() {
		if n, ok := arithNarrow(op, a, b); ok {
			return n, nil
		}
	}
	var p, s int32
	switch op {
	case '+', '-':
		p, s = AddType(a.Prec, a.Scale, b.Prec, b.Scale)
	case '*':
		p, s = MulType(a.Prec, a.Scale, b.Prec, b.Scale)
	case '/':
		p, s = DivType(a.Prec, a.Scale, b.Prec, b.Scale)
	case '%':
		p, s = RemType(a.Prec, a.Scale, b.Prec, b.Scale)
	default:
		return Number{}, fmt.Errorf("decimal: unknown operator %q", op)
	}
	u, err := ArithTo(op, a, b, s)
	if err != nil {
		var oe *OverflowError
		if errors.As(err, &oe) {
			oe.Precision = p
		}
		return Number{}, err
	}
	return Fit(u, p, s)
}

// arithNarrow is Arith for two operands of up to 18 digits, on int64s:
// the common case, money, kept as cheap as it was before wide decimals. Its
// result types are the same rules — two narrow operands never need the
// adjustment, since their result has at most 37 digits — and it declines
// (false) whatever it cannot do in a word: a product or a rescaling past
// int64, a division, a remainder.
func arithNarrow(op byte, a, b Number) (Number, bool) {
	x, y := a.U.Int64(), b.U.Int64()
	switch op {
	case '+', '-':
		s := max(a.Scale, b.Scale)
		if a.Scale < s {
			var err error
			if x, err = Rescale(x, a.Scale, s); err != nil {
				return Number{}, false
			}
		}
		if b.Scale < s {
			var err error
			if y, err = Rescale(y, b.Scale, s); err != nil {
				return Number{}, false
			}
		}
		if op == '-' {
			if y == math.MinInt64 {
				return Number{}, false
			}
			y = -y
		}
		r := x + y
		if (x >= 0) == (y >= 0) && (r >= 0) != (x >= 0) {
			return Number{}, false
		}
		p, _ := AddType(a.Prec, a.Scale, b.Prec, b.Scale)
		if p <= NarrowPrecision && (r <= -pow10[p] || r >= pow10[p]) {
			return Number{}, false
		}
		return Number{U: I128(r), Scale: s, Prec: p}, true
	case '*':
		hi, lo := bits.Mul64(uint64(absInt64(x)), uint64(absInt64(y))) // #nosec G115 -- absInt64 is non-negative except for MinInt64, whose uint64 is exactly its magnitude 2^63; the product is range-checked on the next lines
		neg := (x < 0) != (y < 0)
		if hi != 0 || lo > math.MaxInt64 {
			return Number{}, false
		}
		r := int64(lo)
		if neg {
			r = -r
		}
		p := a.Prec + b.Prec + 1
		if p <= NarrowPrecision && (r <= -pow10[p] || r >= pow10[p]) {
			return Number{}, false
		}
		return Number{U: I128(r), Scale: a.Scale + b.Scale, Prec: p}, true
	case '%':
		if y == 0 || a.Scale != b.Scale {
			return Number{}, false
		}
		r := int64(0)
		if y != -1 {
			r = x % y
		}
		p, s := RemType(a.Prec, a.Scale, b.Prec, b.Scale)
		return Number{U: I128(r), Scale: s, Prec: p}, true
	}
	return Number{}, false
}

func absInt64(x int64) int64 {
	if x < 0 {
		return -x
	}
	return x
}

// Fit checks that u, already at scale s, fits precision p.
func Fit(u Int128, p, s int32) (Number, error) {
	if !u.FitsPrecision(p) {
		return Number{}, &OverflowError{Value: FormatWide(u, s), Precision: p, Scale: s}
	}
	return Number{U: u, Scale: s, Prec: p}, nil
}

// ArithTo computes a op b exactly and rounds it half up, once, to scale s.
// It checks no precision — the caller owns the type — beyond the 38 digits
// any decimal can hold. A zero divisor is ErrDivideByZero.
//
// The 128-bit path answers whenever every intermediate fits 128 bits, which
// is every case whose operands are within 38 digits and whose rescaling stays
// there; the rest (a decimal(38,0) added to a decimal(38,38), say) is
// computed through math/big. Both paths are the same arithmetic, and the
// property tests hold the first to the second.
func ArithTo(op byte, a, b Number, s int32) (Int128, error) {
	if (op == '/' || op == '%') && b.U.IsZero() {
		return Int128{}, ErrDivideByZero
	}
	if u, ok := arith128(op, a, b, s); ok && u.FitsPrecision(MaxPrecision) {
		return u, nil
	}
	r := arithBig(op, a.U.Big(), a.Scale, b.U.Big(), b.Scale, s)
	u, ok := FromBig(r)
	if !ok || !u.FitsPrecision(MaxPrecision) {
		return Int128{}, &OverflowError{Value: formatBig(r, s), Precision: MaxPrecision, Scale: s}
	}
	return u, nil
}

// toScale brings x, at scale from, to scale to: exactly when widening, half
// up when narrowing.
func toScale(x Int128, from, to int32) (Int128, bool) {
	switch {
	case to > from:
		return x.MulPow10(to - from)
	case to < from:
		return x.RoundPow10(from-to, HalfUp), true
	}
	return x, true
}

func arith128(op byte, a, b Number, s int32) (Int128, bool) {
	switch op {
	case '+', '-', '%':
		m := max(a.Scale, b.Scale)
		x, ok1 := a.U.MulPow10(m - a.Scale)
		y, ok2 := b.U.MulPow10(m - b.Scale)
		if !ok1 || !ok2 {
			return Int128{}, false
		}
		var r Int128
		ok := true
		switch op {
		case '+':
			r, ok = Add128(x, y)
		case '-':
			r, ok = Sub128(x, y)
		default:
			_, r = QuoRem128(x, y)
		}
		if !ok {
			return Int128{}, false
		}
		return toScale(r, m, s)
	case '*':
		r, ok := Mul128(a.U, b.U)
		if !ok {
			return Int128{}, false
		}
		return toScale(r, a.Scale+b.Scale, s)
	case '/':
		// a/b at scale s is a * 10^(s - sa + sb) / b, rounded on the
		// remainder.
		shift := s - a.Scale + b.Scale
		num, den := a.U, b.U
		var ok bool
		if shift >= 0 {
			num, ok = num.MulPow10(shift)
		} else {
			den, ok = den.MulPow10(-shift)
		}
		if !ok {
			return Int128{}, false
		}
		q, r := QuoRem128(num, den)
		if !r.IsZero() {
			rm, _ := r.mag()
			dm, _ := den.mag()
			twice, fits := rm.add(rm)
			if !fits || twice.cmp(dm) >= 0 {
				if (num.Sign() < 0) != (den.Sign() < 0) {
					q, _ = Sub128(q, I128(1))
				} else {
					q, _ = Add128(q, I128(1))
				}
			}
		}
		return q, true
	}
	return Int128{}, false
}

var bigTen = big.NewInt(10)

func bigPow10(n int32) *big.Int { return new(big.Int).Exp(bigTen, big.NewInt(int64(n)), nil) }

// roundBig divides x by 10^n, rounding half up (away from zero on a tie).
func roundBig(x *big.Int, n int32) *big.Int {
	if n <= 0 {
		return new(big.Int).Mul(x, bigPow10(-n))
	}
	d := bigPow10(n)
	q, r := new(big.Int).QuoRem(x, d, new(big.Int))
	if r.Sign() != 0 && new(big.Int).Lsh(new(big.Int).Abs(r), 1).Cmp(d) >= 0 {
		if x.Sign() < 0 {
			q.Sub(q, big.NewInt(1))
		} else {
			q.Add(q, big.NewInt(1))
		}
	}
	return q
}

// arithBig is arith128 through math/big, for the intermediates that do not
// fit 128 bits; it is also the reference arith128 is tested against.
func arithBig(op byte, x *big.Int, sa int32, y *big.Int, sb int32, s int32) *big.Int {
	switch op {
	case '+', '-', '%':
		m := max(sa, sb)
		xs := new(big.Int).Mul(x, bigPow10(m-sa))
		ys := new(big.Int).Mul(y, bigPow10(m-sb))
		switch op {
		case '+':
			xs.Add(xs, ys)
		case '-':
			xs.Sub(xs, ys)
		default:
			xs.Rem(xs, ys)
		}
		return roundBig(xs, m-s)
	case '*':
		return roundBig(new(big.Int).Mul(x, y), sa+sb-s)
	default: // '/'
		shift := s - sa + sb
		num, den := new(big.Int).Set(x), new(big.Int).Set(y)
		if shift >= 0 {
			num.Mul(num, bigPow10(shift))
		} else {
			den.Mul(den, bigPow10(-shift))
		}
		q, r := new(big.Int).QuoRem(num, den, new(big.Int))
		if r.Sign() != 0 && new(big.Int).Lsh(new(big.Int).Abs(r), 1).Cmp(new(big.Int).Abs(den)) >= 0 {
			if (num.Sign() < 0) != (den.Sign() < 0) {
				q.Sub(q, big.NewInt(1))
			} else {
				q.Add(q, big.NewInt(1))
			}
		}
		return q
	}
}

func formatBig(x *big.Int, scale int32) string {
	if u, ok := FromBig(x); ok {
		return FormatWide(u, scale)
	}
	digits := new(big.Int).Abs(x).String()
	sign := ""
	if x.Sign() < 0 {
		sign = "-"
	}
	if scale <= 0 {
		return sign + digits
	}
	for len(digits) <= int(scale) {
		digits = "0" + digits
	}
	cut := len(digits) - int(scale)
	return sign + digits[:cut] + "." + digits[cut:]
}
