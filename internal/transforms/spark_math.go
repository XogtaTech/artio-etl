package transforms

// Arithmetic and numeric functions, held to Spark 4.2 in ANSI mode.
//
// The common thread of what is here: Spark keeps the type. A remainder of two
// decimals is a decimal at the wider scale, floor of a decimal is a decimal, a
// try_add of two integers that overflows is null where the same sum of two
// doubles is just a bigger double. Doing the arithmetic on floats and handing
// back a number that looks right is the failure the exact-numbers guarantee
// exists to prevent, and these functions were doing it.
//
// ANSI errors: integer overflow, a zero divisor in mod and pmod, abs of the
// most negative integer. The try_ forms answer null for the same inputs.
//
// Width. This engine has one 64-bit integer, so arithmetic that would overflow
// a 32-bit INT in Spark is exact here and answers the larger number (see the
// integer-width class in known-divergences.json). Decimals follow Spark's
// result-type rules up to 38 digits (internal/decimal/spark.go); a result that
// does not fit its type is an error, or null in the try_ forms.

import (
	"crypto/rand"
	"errors"
	"fmt"
	"math"
	"math/big"
	"math/bits"
	"strconv"
	"strings"
	"sync"

	"github.com/xogtatech/artio-etl/internal/decimal"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// operandNumber coerces a numeric operand the way Spark's arithmetic does:
// strings read as doubles, booleans are refused.
func operandNumber(v frame.Value) (frame.Value, error) {
	switch v.Kind {
	case frame.KindInt, frame.KindDecimal, frame.KindFloat:
		return v, nil
	case frame.KindString:
		f, ok := parseSparkDouble(v.S)
		if !ok {
			return frame.Value{}, castInvalid(v, castTarget{name: "double"})
		}
		return frame.Float(f), nil
	}
	return frame.Value{}, fmt.Errorf("DATATYPE_MISMATCH: arithmetic needs numbers, found %s", v.Kind)
}

// bigOf reads an exact operand as an unscaled big integer at its scale.
func bigOf(v frame.Value) (*big.Int, int32) {
	if v.Kind == frame.KindDecimal {
		return v.Unscaled().Big(), v.Scale
	}
	return big.NewInt(v.I), 0
}

// checkIntArg refuses a value outside Spark's INT range for an argument Spark
// types as INT (a rounding scale, a number of decimal places). Spark rejects a
// bigint there at analysis; narrowing it here would silently wrap it into a
// different, valid-looking argument.
func checkIntArg(fn, what string, v int64) error {
	if v < math.MinInt32 || v > math.MaxInt32 {
		return fmt.Errorf("DATATYPE_MISMATCH: %s needs an INT %s; %d is outside the INT range", fn, what, v)
	}
	return nil
}

// floatScaleLimit bounds the scale exact float rounding works at. A double's
// shortest decimal form has fewer than 350 digits after the point and a
// magnitude below 10^309, so rounding at more than 400 places changes nothing
// and rounding at fewer than -400 gives what -400 gives; clamping keeps the
// answer and avoids computing 10^scale for a scale as wide as INT allows.
const floatScaleLimit = 400

func clampFloatScale(scale int) int { return max(-floatScaleLimit, min(scale, floatScaleLimit)) }

func pow10Big(n int32) *big.Int { return new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(n)), nil) }

func toDecimalValue(x *big.Int, scale int32) (frame.Value, bool) {
	u, ok := decimal.FromBig(x)
	if !ok || !u.FitsPrecision(decimal.MaxPrecision) {
		return frame.Value{}, false
	}
	return frame.DecimalOf(u, scale, 0), true
}

// exactArith is Spark's decimal arithmetic over two exact operands, at
// least one of them a decimal.
func exactArith(op byte, a, b frame.Value) (frame.Value, error) {
	n, err := decimal.Arith(op, a.DecimalNumber(), b.DecimalNumber())
	if err != nil {
		return frame.Value{}, err
	}
	return frame.FromNumber(n), nil
}

var errRemainderByZero = fmt.Errorf("REMAINDER_BY_ZERO: remainder by zero; use try_mod to tolerate a zero divisor and return NULL instead")

// remainder computes a % b for any pair of numeric kinds. zero reports a zero
// divisor so the caller chooses between an error and a null.
func remainder(a, b frame.Value) (r frame.Value, zero bool, err error) {
	if a, err = operandNumber(a); err != nil {
		return frame.Value{}, false, err
	}
	if b, err = operandNumber(b); err != nil {
		return frame.Value{}, false, err
	}
	switch {
	case a.Kind == frame.KindFloat || b.Kind == frame.KindFloat:
		x, _ := a.AsApproximate()
		y, _ := b.AsApproximate()
		if y == 0 {
			return frame.Value{}, true, nil
		}
		return frame.Float(math.Mod(x, y)), false, nil
	case a.Kind == frame.KindInt && b.Kind == frame.KindInt:
		if b.I == 0 {
			return frame.Value{}, true, nil
		}
		if b.I == -1 {
			return frame.Int(0), false, nil
		}
		return frame.Int(a.I % b.I), false, nil
	}
	r, err = exactArith('%', a, b)
	if errors.Is(err, decimal.ErrDivideByZero) {
		return frame.Value{}, true, nil
	}
	return r, false, err
}

func isNegative(v frame.Value) bool {
	switch v.Kind {
	case frame.KindInt:
		return v.I < 0
	case frame.KindDecimal:
		return v.Unscaled().Sign() < 0
	case frame.KindFloat:
		return v.F < 0
	}
	return false
}

// addValues adds two numeric values, exactly where both are exact.
func addValues(a, b frame.Value) (frame.Value, error) {
	if a.Kind == frame.KindFloat || b.Kind == frame.KindFloat {
		x, _ := a.AsApproximate()
		y, _ := b.AsApproximate()
		return frame.Float(x + y), nil
	}
	if a.Kind == frame.KindInt && b.Kind == frame.KindInt {
		sum := a.I + b.I
		if (a.I >= 0) == (b.I >= 0) && (sum >= 0) != (a.I >= 0) {
			return frame.Value{}, decimal.ErrOverflow
		}
		return frame.Int(sum), nil
	}
	return exactArith('+', a, b)
}

func negateValue(v frame.Value) (frame.Value, error) {
	switch v.Kind {
	case frame.KindFloat:
		return frame.Float(-v.F), nil
	case frame.KindInt:
		if v.I == math.MinInt64 {
			return frame.Value{}, decimal.ErrOverflow
		}
		return frame.Int(-v.I), nil
	default:
		return frame.DecimalOf(v.Unscaled().Neg(), v.Scale, v.Prec), nil
	}
}

func multiplyValues(a, b frame.Value) (frame.Value, error) {
	if a.Kind == frame.KindFloat || b.Kind == frame.KindFloat {
		x, _ := a.AsApproximate()
		y, _ := b.AsApproximate()
		return frame.Float(x * y), nil
	}
	if a.Kind == frame.KindInt && b.Kind == frame.KindInt {
		ua, ub := uint64(a.I), uint64(b.I) // #nosec G115 -- magnitude of an int64 in uint64 (negated below), the input to the checked 128-bit product
		if a.I < 0 {
			ua = -ua
		}
		if b.I < 0 {
			ub = -ub
		}
		hi, lo := bits.Mul64(ua, ub)
		neg := (a.I < 0) != (b.I < 0)
		if hi != 0 || (!neg && lo > math.MaxInt64) || (neg && lo > 1<<63) {
			return frame.Value{}, decimal.ErrOverflow
		}
		if neg {
			return frame.Int(int64(-lo)), nil // #nosec G115 -- lo <= 1<<63 for a negative product, checked above; -lo is the exact int64 result
		}
		return frame.Int(int64(lo)), nil // #nosec G115 -- lo <= MaxInt64 for a non-negative product, checked above
	}
	return exactArith('*', a, b)
}

// precisionOf is the precision of an exact operand's type: the one it carries
// (from its column, cast or arithmetic), or the one its digits make, which is
// what a literal's precision is.
func precisionOf(v frame.Value) int32 { return v.DecimalNumber().Prec }

// divideValues is try_divide's arithmetic. Two integers or any double divide as
// doubles; two exact operands with a decimal among them divide as a decimal at
// Spark's result type (decimal.DivType), rounded half up.
func divideValues(a, b frame.Value) (frame.Value, bool, error) {
	if a.Kind == frame.KindFloat || b.Kind == frame.KindFloat || (a.Kind == frame.KindInt && b.Kind == frame.KindInt) {
		x, _ := a.AsApproximate()
		y, _ := b.AsApproximate()
		if y == 0 {
			return frame.Value{}, true, nil
		}
		return frame.Float(x / y), false, nil
	}
	v, err := exactArith('/', a, b)
	if errors.Is(err, decimal.ErrDivideByZero) {
		return frame.Value{}, true, nil
	}
	return v, false, err
}

// roundFloat rounds a double to a number of decimal places the way Spark does:
// from the double's shortest decimal form, not its binary expansion, so
// round(2.675, 2) is 2.68.
func roundFloat(x float64, scale int, mode decimal.Rounding) float64 {
	if math.IsNaN(x) || math.IsInf(x, 0) {
		return x
	}
	if f, ok := roundFloatFast(x, scale, mode); ok {
		return f
	}
	return roundFloatExact(x, scale, mode)
}

// roundFloatExact is roundFloat through exact rationals: the definition the
// fast path is held to.
func roundFloatExact(x float64, scale int, mode decimal.Rounding) float64 {
	if math.IsNaN(x) || math.IsInf(x, 0) {
		return x
	}
	r, ok := new(big.Rat).SetString(strconv.FormatFloat(x, 'f', -1, 64))
	if !ok {
		return x
	}
	return ratRound(r, scale, mode)
}

// ratRound rounds r to scale decimal places and returns it as a float.
func ratRound(r *big.Rat, scale int, mode decimal.Rounding) float64 {
	scale = clampFloatScale(scale)
	factor := new(big.Rat).SetInt(pow10Big(int32(absScale(scale)))) // #nosec G115 -- clampFloatScale bounds the scale to +-400 on the line above
	scaled := new(big.Rat).Set(r)
	if scale >= 0 {
		scaled.Mul(scaled, factor)
	} else {
		scaled.Quo(scaled, factor)
	}
	num, den := scaled.Num(), scaled.Denom()
	q, rem := new(big.Int).QuoRem(num, den, new(big.Int))
	twice := new(big.Int).Mul(new(big.Int).Abs(rem), big.NewInt(2))
	cmp := twice.Cmp(den)
	up := cmp > 0 || (cmp == 0 && (mode == decimal.HalfUp || q.Bit(0) == 1))
	if up && rem.Sign() != 0 {
		if num.Sign() < 0 {
			q.Sub(q, big.NewInt(1))
		} else {
			q.Add(q, big.NewInt(1))
		}
	}
	out := new(big.Rat).SetInt(q)
	if scale >= 0 {
		out.Quo(out, factor)
	} else {
		out.Mul(out, factor)
	}
	f, _ := out.Float64()
	return f
}

func absScale(s int) int {
	if s < 0 {
		return -s
	}
	return s
}

// floorCeil implements floor and ceil with an optional target scale. A decimal
// stays a decimal: floor(2.9) is 2 at scale 0, floor(2.567, 2) is 2.56 at scale
// 2, floor(1234.5, -2) is 1200. An integer is itself. A double answers a
// bigint, as Java's (long) cast does, saturating at the ends.
func floorCeil(name string, up bool) {
	register(name, "math", frame.KindInt, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		target := int64(0)
		hasScale := len(args) > 0
		if hasScale {
			t, ok := argInt(args[0])
			if !ok {
				return frame.Value{}, fmt.Errorf("DATATYPE_MISMATCH: %s needs an integer scale", name)
			}
			if err := checkIntArg(name, "scale", t); err != nil {
				return frame.Value{}, err
			}
			target = t
		}
		o, err := operandNumber(o)
		if err != nil {
			return frame.Value{}, err
		}
		switch o.Kind {
		case frame.KindInt:
			if !hasScale || target >= 0 {
				return o, nil
			}
			return roundDecimalInt(big.NewInt(o.I), 0, target, up)
		case frame.KindDecimal:
			if !hasScale {
				target = 0
			}
			return roundDecimalInt(o.Unscaled().Big(), o.Scale, target, up)
		}
		f := o.F
		if hasScale {
			r, ok := new(big.Rat).SetString(strconv.FormatFloat(f, 'f', -1, 64))
			if !ok {
				return o, nil
			}
			return frame.Float(ratFloorCeil(r, int(target), up)), nil
		}
		switch {
		case math.IsNaN(f):
			return frame.Int(0), nil
		case up:
			f = math.Ceil(f)
		default:
			f = math.Floor(f)
		}
		switch {
		case f >= math.MaxInt64:
			return frame.Int(math.MaxInt64), nil
		case f <= math.MinInt64:
			return frame.Int(math.MinInt64), nil
		}
		return frame.Int(int64(f)), nil
	})
}

func ratFloorCeil(r *big.Rat, scale int, up bool) float64 {
	scale = clampFloatScale(scale)
	factor := new(big.Rat).SetInt(pow10Big(int32(absScale(scale)))) // #nosec G115 -- clampFloatScale bounds the scale to +-400 on the line above
	s := new(big.Rat).Set(r)
	if scale >= 0 {
		s.Mul(s, factor)
	} else {
		s.Quo(s, factor)
	}
	q, rem := new(big.Int).DivMod(s.Num(), s.Denom(), new(big.Int)) // floor
	if up && rem.Sign() != 0 {
		q.Add(q, big.NewInt(1))
	}
	out := new(big.Rat).SetInt(q)
	if scale >= 0 {
		out.Quo(out, factor)
	} else {
		out.Mul(out, factor)
	}
	f, _ := out.Float64()
	return f
}

// roundDecimalInt floors or ceils the unscaled value u (at scale from) to the
// target scale. A target below zero rounds to tens, hundreds and so on and the
// answer has scale zero.
func roundDecimalInt(u *big.Int, from int32, target int64, up bool) (frame.Value, error) {
	resultScale := from
	if target < int64(from) {
		resultScale = int32(target) // #nosec G115 -- target < from, an int32 scale, and floorCeil refuses a target below MinInt32 (checkIntArg)
		if resultScale < 0 {
			resultScale = 0
		}
	}
	drop := int64(from) - target // digits to remove
	if drop <= 0 {
		v, ok := toDecimalValue(u, from)
		if !ok {
			return frame.Value{}, decimal.ErrOverflow
		}
		return v, nil
	}
	// u has at most 39 digits (an int64 or a 128-bit unscaled decimal), so
	// dropping more than 77 gives the same floor as dropping 77: 0 or -1.
	drop = min(drop, 2*decimal.MaxPrecision+1)
	div := pow10Big(int32(drop))                        // #nosec G115 -- drop is clamped to 77 on the line above
	q, rem := new(big.Int).DivMod(u, div, new(big.Int)) // floor
	if up && rem.Sign() != 0 {
		q.Add(q, big.NewInt(1))
	}
	if target < 0 && q.Sign() != 0 {
		if -target > decimal.MaxPrecision {
			return frame.Value{}, decimal.ErrOverflow // q * 10^-target has more than 38 digits
		}
		q.Mul(q, pow10Big(int32(-target))) // #nosec G115 -- -target is at most MaxPrecision (38), checked on the line above
	}
	v, ok := toDecimalValue(q, resultScale)
	if !ok {
		return frame.Value{}, decimal.ErrOverflow
	}
	return v, nil
}

// ---- Spark's seeded random numbers -------------------------------------------------

// xorShift is org.apache.spark.util.random.XORShiftRandom, which seeds
// java.util.Random's interface with a murmur-hashed seed and an xorshift step.
// Ported from Apache Spark (core/src/main/scala/org/apache/spark/util/random/
// XORShiftRandom.scala), Apache License, Version 2.0; see NOTICE.
// nextDouble and nextGauss are the algorithms java.util.Random's
// specification states (the polar method of Box, Muller and Marsaglia).
type xorShift struct {
	seed         int64
	haveGaussian bool
	nextGaussian float64
}

func newXorShift(seed int64) *xorShift {
	var b [8]byte
	for i := 0; i < 8; i++ {
		b[i] = byte(uint64(seed) >> (56 - 8*i)) // #nosec G115 -- big-endian bytes of the seed for MurmurHash3.bytesHash: truncation to each low byte is intended
	}
	// scala.util.hashing.MurmurHash3.bytesHash with its array seed. For eight
	// bytes there is no tail, so it is the ordinary Murmur3 body.
	low := sparkHashBytes(0x3c074a61, b[:])
	high := sparkHashBytes(low, b[:])
	return &xorShift{seed: int64(uint64(high)<<32 | uint64(uint32(low)))} // #nosec G115 -- XORShiftRandom's seed is the two 32-bit Murmur3 halves packed into one 64-bit pattern
}

func (r *xorShift) next(nbits uint) int32 {
	s := uint64(r.seed) // #nosec G115 -- xorshift operates on the seed's 64-bit pattern
	s ^= s << 21
	s ^= s >> 35
	s ^= s << 4
	r.seed = int64(s)                // #nosec G115 -- xorshift stores the 64-bit pattern back as Java's long seed
	return int32(s & (1<<nbits - 1)) // #nosec G115 -- the low nbits (callers pass 26, 27 or 32) as Java's signed int, as XORShiftRandom.next returns
}

func (r *xorShift) nextDouble() float64 {
	return float64(int64(r.next(26))<<27+int64(r.next(27))) * (1.0 / (1 << 53))
}

func (r *xorShift) nextGauss() float64 {
	if r.haveGaussian {
		r.haveGaussian = false
		return r.nextGaussian
	}
	for {
		v1 := 2*r.nextDouble() - 1
		v2 := 2*r.nextDouble() - 1
		s := v1*v1 + v2*v2
		if s < 1 && s != 0 {
			m := math.Sqrt(-2 * math.Log(s) / s)
			r.nextGaussian = v2 * m
			r.haveGaussian = true
			return v1 * m
		}
	}
}

var (
	randMu      sync.Mutex
	randStreams = map[[2]int64]*xorShift{}
)

// ResetRandom forgets every seeded stream, so the next rand(seed) starts that
// seed's sequence again. Tests use it; a runner calls it between runs.
func ResetRandom() {
	randMu.Lock()
	randStreams = map[[2]int64]*xorShift{}
	randMu.Unlock()
}

// seededDraw returns the next value of the stream for (kind, seed).
func seededDraw(kind, seed int64, gaussian bool) float64 {
	randMu.Lock()
	defer randMu.Unlock()
	key := [2]int64{kind, seed}
	r, ok := randStreams[key]
	if !ok {
		r = newXorShift(seed)
		randStreams[key] = r
	}
	if gaussian {
		return r.nextGauss()
	}
	return r.nextDouble()
}

// seededNextInt returns the next Random.nextInt() of the stream for seed,
// kept apart from rand's stream so randstr(n, 42) and rand(42) do not share.
func seededNextInt(seed int64) int32 {
	randMu.Lock()
	defer randMu.Unlock()
	key := [2]int64{2, seed}
	r, ok := randStreams[key]
	if !ok {
		r = newXorShift(seed)
		randStreams[key] = r
	}
	return r.next(32)
}

func init() {
	// ---- remainders ---------------------------------------------------------
	register("mod", "math", frame.KindFloat, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) == 0 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: mod needs a divisor")
		}
		r, zero, err := remainder(o, args[0].value())
		if err != nil {
			return frame.Value{}, err
		}
		if zero {
			return frame.Value{}, errRemainderByZero
		}
		return r, nil
	})
	register("try_mod", "math", frame.KindFloat, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) == 0 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: try_mod needs a divisor")
		}
		r, zero, err := remainder(o, args[0].value())
		if err != nil {
			return frame.Value{}, err
		}
		if zero {
			return nullOfKind(remainderKind(o, args[0].value()), o, args[0].value()), nil
		}
		return r, nil
	})
	// pmod is the non-negative remainder: r = a % n, and (r + n) % n when r is
	// negative. For a negative divisor that is not the floored modulo:
	// pmod(7, -3) is 1.
	register("pmod", "math", frame.KindFloat, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) == 0 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: pmod needs a divisor")
		}
		n := args[0].value()
		r, zero, err := remainder(o, n)
		if err != nil {
			return frame.Value{}, err
		}
		if zero {
			return frame.Value{}, errRemainderByZero
		}
		if !isNegative(r) {
			return r, nil
		}
		sum, err := addValues(r, mustNumber(n))
		if err != nil {
			return frame.Value{}, err
		}
		out, _, err := remainder(sum, mustNumber(n))
		return out, err
	})

	// div is integral division, which truncates toward zero.
	register("div", "math", frame.KindInt, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) == 0 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: div needs a divisor")
		}
		a, err := operandNumber(o)
		if err != nil {
			return frame.Value{}, err
		}
		b, err := operandNumber(args[0].value())
		if err != nil {
			return frame.Value{}, err
		}
		if a.Kind == frame.KindInt && b.Kind == frame.KindInt {
			if b.I == 0 {
				return frame.Value{}, fmt.Errorf("DIVIDE_BY_ZERO: division by zero")
			}
			if a.I == math.MinInt64 && b.I == -1 {
				return frame.Value{}, decimal.ErrOverflow
			}
			return frame.Int(a.I / b.I), nil
		}
		x, _ := ratOf(a)
		y, _ := ratOf(b)
		if x == nil || y == nil || y.Sign() == 0 {
			return frame.Value{}, fmt.Errorf("DIVIDE_BY_ZERO: division by zero")
		}
		q := new(big.Rat).Quo(x, y)
		t := new(big.Int).Quo(q.Num(), q.Denom())
		if !t.IsInt64() {
			return frame.Value{}, decimal.ErrOverflow
		}
		return frame.Int(t.Int64()), nil
	})

	// ---- the try_ arithmetic ------------------------------------------------
	// tryArith answers null for what the plain operator would raise on, and for
	// a null operand. The null carries the type the answer would have had:
	// try_divide of two integers is a double however it fails.
	tryArith := func(name string, op byte, f func(a, b frame.Value) (frame.Value, error), resultKind func(a, b frame.Value) frame.Kind) {
		register(name, "math", frame.KindFloat, true, func(o frame.Value, args []resolved) (frame.Value, error) {
			if len(args) == 0 {
				return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: %s needs a second operand", name)
			}
			bv := args[0].value()
			if o.Null || args[0].isNull() {
				known := o
				if o.Null {
					known = bv
				}
				return frame.NullOf(known.Kind), nil
			}
			a, err := operandNumber(o)
			if err != nil {
				return frame.Value{}, err
			}
			b, err := operandNumber(bv)
			if err != nil {
				return frame.Value{}, err
			}
			v, err := f(a, b)
			if err != nil {
				return nullOfOp(resultKind(a, b), op, a, b), nil
			}
			return v, nil
		})
	}
	sameKind := func(a, b frame.Value) frame.Kind {
		switch {
		case a.Kind == frame.KindFloat || b.Kind == frame.KindFloat:
			return frame.KindFloat
		case a.Kind == frame.KindDecimal || b.Kind == frame.KindDecimal:
			return frame.KindDecimal
		}
		return frame.KindInt
	}
	divKind := func(a, b frame.Value) frame.Kind {
		if k := sameKind(a, b); k == frame.KindDecimal {
			return k
		}
		return frame.KindFloat
	}
	tryArith("try_add", '+', addValues, sameKind)
	tryArith("try_subtract", '-', func(a, b frame.Value) (frame.Value, error) {
		nb, err := negateValue(b)
		if err != nil {
			return frame.Value{}, err
		}
		return addValues(a, nb)
	}, sameKind)
	tryArith("try_multiply", '*', multiplyValues, sameKind)
	tryArith("try_divide", '/', func(a, b frame.Value) (frame.Value, error) {
		v, zero, err := divideValues(a, b)
		if err != nil || zero {
			return frame.Value{}, fmt.Errorf("null")
		}
		return v, nil
	}, divKind)

	// ---- floor and ceiling --------------------------------------------------
	floorCeil("floor", false)
	floorCeil("ceil", true)
	floorCeil("ceiling", true)

	// ---- comparison ---------------------------------------------------------
	// greatest and least skip nulls and answer null only when every argument is
	// null; they compare strings as strings and numbers as numbers, with NaN
	// greater than everything.
	extreme := func(name string, wantGreater bool) {
		register(name, "conditional", frame.KindFloat, true, func(o frame.Value, args []resolved) (frame.Value, error) {
			vals := make([]frame.Value, 0, len(args)+1)
			if !o.Null {
				vals = append(vals, o)
			}
			for _, a := range args {
				if !a.isNull() {
					vals = append(vals, a.value())
				}
			}
			if len(vals) == 0 {
				return frame.NullOf(o.Kind), nil
			}
			best := vals[0]
			for _, v := range vals[1:] {
				c, err := sparkCompare(v, best)
				if err != nil {
					return frame.Value{}, err
				}
				if (wantGreater && c > 0) || (!wantGreater && c < 0) {
					best = v
				}
			}
			// The answer is in the widest kind of what went in.
			if best.Kind == frame.KindInt || best.Kind == frame.KindDecimal {
				kinds := vals
				if widestExact(kinds...) == frame.KindDecimal {
					return widerDecimal(best, vals)
				}
				if widestExact(kinds...) == frame.KindFloat {
					f, _ := best.AsApproximate()
					return frame.Float(f), nil
				}
			}
			return best, nil
		})
	}
	extreme("greatest", true)
	extreme("least", false)

	// ---- sign ---------------------------------------------------------------
	signFn := func(o frame.Value, _ []resolved) (frame.Value, error) {
		x, ok := o.AsApproximate()
		if !ok {
			if v, err := operandNumber(o); err == nil {
				x, _ = v.AsApproximate()
			} else {
				return frame.Value{}, err
			}
		}
		switch {
		case math.IsNaN(x):
			return frame.Float(x), nil
		case x > 0:
			return frame.Float(1), nil
		case x < 0:
			return frame.Float(-1), nil
		}
		return frame.Float(0), nil // signum(-0.0) is 0.0
	}
	register("sign", "math", frame.KindFloat, false, signFn)
	register("signum", "math", frame.KindFloat, false, signFn)

	// ---- log ----------------------------------------------------------------
	// log(base, x): with two arguments the owning column is the base. A base or
	// a value at or below zero is null; a base of one is not, and divides by
	// zero into an infinity.
	register("log", "math", frame.KindFloat, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		x, ok := o.AsApproximate()
		if !ok {
			return frame.NullOf(frame.KindFloat), nil
		}
		if len(args) == 0 {
			if x <= 0 {
				return frame.NullOf(frame.KindFloat), nil
			}
			return frame.Float(math.Log(x)), nil
		}
		v, ok := args[0].value().AsApproximate()
		if !ok {
			return frame.NullOf(frame.KindFloat), nil
		}
		if x <= 0 || v <= 0 {
			return frame.NullOf(frame.KindFloat), nil
		}
		return frame.Float(math.Log(v) / math.Log(x)), nil
	})

	// ---- two-argument maths over any numeric kind --------------------------
	binary := func(name string, f func(a, b float64) float64) {
		register(name, "math", frame.KindFloat, false, func(o frame.Value, args []resolved) (frame.Value, error) {
			if len(args) == 0 {
				return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: %s needs a second operand", name)
			}
			a, err := operandNumber(o)
			if err != nil {
				return frame.Value{}, err
			}
			b, err := operandNumber(args[0].value())
			if err != nil {
				return frame.Value{}, err
			}
			x, _ := a.AsApproximate()
			y, _ := b.AsApproximate()
			return frame.Float(f(x, y)), nil
		})
	}
	binary("atan2", math.Atan2)
	binary("hypot", math.Hypot)
	binary("pow", math.Pow)
	binary("power", math.Pow)

	// ---- width_bucket -------------------------------------------------------
	register("width_bucket", "math", frame.KindInt, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 3 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: width_bucket needs min, max and a bucket count")
		}
		v, ok1 := o.AsApproximate()
		lo, ok2 := args[0].value().AsApproximate()
		hi, ok3 := args[1].value().AsApproximate()
		n, ok4 := argInt(args[2])
		if !ok1 || !ok2 || !ok3 || !ok4 {
			return frame.Value{}, fmt.Errorf("DATATYPE_MISMATCH: width_bucket needs numbers")
		}
		if n <= 0 {
			return frame.Value{}, fmt.Errorf("INVALID_PARAMETER_VALUE: the bucket count of width_bucket must be positive, found %d", n)
		}
		if math.IsNaN(v) || lo == hi || math.IsNaN(lo) || math.IsNaN(hi) || math.IsInf(lo, 0) || math.IsInf(hi, 0) {
			return frame.NullOf(frame.KindInt), nil
		}
		lower, upper := math.Min(lo, hi), math.Max(lo, hi)
		switch {
		case v < lower:
			if lo < hi {
				return frame.Int(0), nil
			}
			return frame.Int(n + 1), nil
		case v >= upper:
			if lo < hi {
				return frame.Int(n + 1), nil
			}
			return frame.Int(0), nil
		}
		precise := float64(n) * (v - lower) / (upper - lower)
		idx := int64(precise) + 1
		if lo > hi {
			idx = n - int64(precise)
		}
		return frame.Int(idx), nil
	})

	// ---- random numbers -----------------------------------------------------
	// A run has to be reproducible, so rand and randn take a seed and refuse to
	// run without one. Seeded, they are Spark's own generator: rand(42) is the
	// value Spark gives for the first row of the first partition, and a later
	// row gets the next value of that seed's stream. The streams are process
	// wide and keyed by seed, so two columns declaring rand(42) share one
	// stream where Spark gives each its own copy of the sequence.
	gen := func(name string, kind int64, gaussian bool) {
		register(name, "generator", frame.KindFloat, true, func(_ frame.Value, args []resolved) (frame.Value, error) {
			if len(args) == 0 {
				return frame.Value{}, fmt.Errorf(
					"NONDETERMINISTIC_REFUSED: %s() without a seed is not reproducible; declare %s with a seed argument", name, name)
			}
			seed := int64(0)
			if !args[0].isNull() {
				s, ok := argInt(args[0])
				if !ok {
					return frame.Value{}, fmt.Errorf("DATATYPE_MISMATCH: the seed of %s must be an integer", name)
				}
				seed = s
			}
			return frame.Float(seededDraw(kind, seed, gaussian)), nil
		})
	}
	gen("rand", 0, false)
	gen("random", 0, false)
	gen("randn", 1, true)

	// randstr(length, seed) is Spark's random string of ASCII digits, lower and
	// upper case letters: each character is |nextInt() % 62| mapped onto 0-9,
	// a-z, A-Z. Like rand, a seed is required here, and the generator is
	// Spark's own, so the string for a (length, seed) is the one Spark gives
	// the first row of the first partition. A null length is an empty string
	// and a null seed is zero, as in Spark.
	register("randstr", "generator", frame.KindString, true, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) == 0 {
			return frame.Value{}, fmt.Errorf(
				"NONDETERMINISTIC_REFUSED: randstr() without a seed is not reproducible; declare randstr with a seed argument")
		}
		if len(args) > 1 {
			return frame.Value{}, fmt.Errorf("WRONG_NUM_ARGS: randstr takes a length and a seed")
		}
		length := int64(0)
		if !o.Null {
			n, err := operandNumber(o)
			if err != nil {
				return frame.Value{}, fmt.Errorf("DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE: the length of randstr must be an integer")
			}
			switch n.Kind {
			case frame.KindInt:
				length = n.I
			default:
				f, _ := n.AsApproximate()
				length = int64(f)
			}
		}
		if length < 0 {
			return frame.Value{}, fmt.Errorf("INVALID_PARAMETER_VALUE.LENGTH: the value of parameter(s) `length` in `randstr` is invalid: expects `length` greater than or equal to 0, but got %d", length)
		}
		if length > math.MaxInt32 {
			return frame.Value{}, fmt.Errorf("CAST_OVERFLOW: the value %dL of the type \"BIGINT\" cannot be cast to \"INT\" due to an overflow", length)
		}
		seed := int64(0)
		if !args[0].isNull() {
			v := args[0].value()
			if v.Kind != frame.KindInt {
				return frame.Value{}, fmt.Errorf("DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE: the seed of randstr must be an integer")
			}
			seed = v.I
		}
		const letters = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"
		out := make([]byte, length)
		for i := range out {
			// Scala's Int % keeps the dividend's sign; abs follows.
			m := seededNextInt(seed) % 62
			if m < 0 {
				m = -m
			}
			out[i] = letters[m]
		}
		return frame.Str(string(out)), nil
	})
}

// mustNumber returns the operand as a number, or zero if it is not one; the
// caller has already run it through remainder, which refuses what is not.
func mustNumber(v frame.Value) frame.Value {
	n, err := operandNumber(v)
	if err != nil {
		return frame.Int(0)
	}
	return n
}

// sparkCompare orders two values of comparable kinds, Spark's way.
func sparkCompare(a, b frame.Value) (int, error) {
	switch {
	case a.Kind == frame.KindString && b.Kind == frame.KindString:
		return strings.Compare(a.S, b.S), nil
	case a.Kind == frame.KindBool && b.Kind == frame.KindBool:
		switch {
		case a.B == b.B:
			return 0, nil
		case a.B:
			return 1, nil
		}
		return -1, nil
	case (a.Kind == frame.KindDate || a.Kind == frame.KindTimestamp) && (b.Kind == frame.KindDate || b.Kind == frame.KindTimestamp):
		switch {
		case a.T.Equal(b.T):
			return 0, nil
		case a.T.After(b.T):
			return 1, nil
		}
		return -1, nil
	}
	an, err := operandNumber(a)
	if err != nil {
		return 0, err
	}
	bn, err := operandNumber(b)
	if err != nil {
		return 0, err
	}
	if an.Kind == frame.KindFloat || bn.Kind == frame.KindFloat {
		x, _ := an.AsApproximate()
		y, _ := bn.AsApproximate()
		switch {
		case math.IsNaN(x) && math.IsNaN(y):
			return 0, nil
		case math.IsNaN(x):
			return 1, nil
		case math.IsNaN(y):
			return -1, nil
		case x > y:
			return 1, nil
		case x < y:
			return -1, nil
		}
		return 0, nil
	}
	return decimal.CompareSpark(an.DecimalNumber(), bn.DecimalNumber()), nil
}

// exactEqual reports whether two values are both exact numbers (one of them a
// decimal) and, if so, whether Spark's comparison finds them equal.
func exactEqual(a, b frame.Value) (equal, ok bool) {
	exact := func(v frame.Value) bool { return v.Kind == frame.KindInt || v.Kind == frame.KindDecimal }
	if !exact(a) || !exact(b) || (a.Kind != frame.KindDecimal && b.Kind != frame.KindDecimal) {
		return false, false
	}
	return decimal.CompareSpark(a.DecimalNumber(), b.DecimalNumber()) == 0, true
}

// widerDecimal casts an exact value to the type a set of exact values meets
// at (decimal.WiderType), as greatest, least and coalesce answer in it.
func widerDecimal(v frame.Value, vals []frame.Value) (frame.Value, error) {
	var p, s int32
	for i, x := range vals {
		n := x.DecimalNumber()
		if i == 0 {
			p, s = n.Prec, n.Scale
			continue
		}
		p, s = decimal.WiderType(p, s, n.Prec, n.Scale)
	}
	n := v.DecimalNumber()
	u, err := decimal.RoundWide(n.U, n.Scale, s, decimal.HalfUp)
	if err != nil || !u.FitsPrecision(p) {
		return frame.Value{}, &decimal.OverflowError{Value: v.String(), Precision: p, Scale: s}
	}
	return frame.DecimalOf(u, s, p), nil
}

// nullOfKind is a null of the given kind, carrying the scale a decimal result
// would have had, so that a failed decimal operation is still typed decimal(_,s).
func nullOfKind(k frame.Kind, a, b frame.Value) frame.Value {
	return nullOfOp(k, '%', a, b)
}

// nullOfOp is nullOfKind for the result of a op b, typed by Spark's rules
// for that operator: try_divide's null is decimal(38,6) where try_add's of
// the same operands may be decimal(38,9).
func nullOfOp(k frame.Kind, op byte, a, b frame.Value) frame.Value {
	v := frame.NullOf(k)
	if k == frame.KindDecimal && (a.Kind == frame.KindInt || a.Kind == frame.KindDecimal) &&
		(b.Kind == frame.KindInt || b.Kind == frame.KindDecimal) {
		x, y := a.DecimalNumber(), b.DecimalNumber()
		switch op {
		case '+', '-':
			v.Prec, v.Scale = decimal.AddType(x.Prec, x.Scale, y.Prec, y.Scale)
		case '*':
			v.Prec, v.Scale = decimal.MulType(x.Prec, x.Scale, y.Prec, y.Scale)
		case '/':
			v.Prec, v.Scale = decimal.DivType(x.Prec, x.Scale, y.Prec, y.Scale)
		default:
			v.Prec, v.Scale = decimal.RemType(x.Prec, x.Scale, y.Prec, y.Scale)
		}
	}
	return v
}

func remainderKind(a, b frame.Value) frame.Kind {
	switch {
	case a.Kind == frame.KindFloat || b.Kind == frame.KindFloat:
		return frame.KindFloat
	case a.Kind == frame.KindDecimal || b.Kind == frame.KindDecimal:
		return frame.KindDecimal
	}
	return frame.KindInt
}

func init() {
	// ---- math: integer operations ------------------------------------------
	binaryInt := func(name string, f func(a, b int64) int64) {
		register(name, "math", frame.KindInt, false, func(o frame.Value, args []resolved) (frame.Value, error) {
			a, ok := o.AsFloat()
			if !ok || len(args) == 0 {
				return frame.NullOf(frame.KindInt), nil
			}
			b, ok := args[0].asFloat()
			if !ok {
				return frame.NullOf(frame.KindInt), nil
			}
			return frame.Int(f(int64(a), int64(b))), nil
		})
	}
	binaryInt("shiftleft", func(a, b int64) int64 { return a << uint(b&63) })
	binaryInt("shiftright", func(a, b int64) int64 { return a >> uint(b&63) })
	// shiftrightunsigned is logical: the sign bit shifts like any other.
	binaryInt("shiftrightunsigned", func(a, b int64) int64 {
		return int64(uint64(a) >> uint(b&63)) // #nosec G115 -- shiftrightunsigned is a logical shift: the long's 64-bit pattern shifted, then read back as a long
	})

	// ---- generators ---------------------------------------------------------
	// These are nondeterministic by nature: two runs of one pipeline produce
	// different values where they are used, which is their purpose. A document
	// chasing byte-identical output must not call them.
	register("uuid", "generator", frame.KindString, true, func(_ frame.Value, _ []resolved) (frame.Value, error) {
		var b [16]byte
		if _, err := rand.Read(b[:]); err != nil {
			return frame.NullOf(frame.KindString), nil
		}
		b[6] = (b[6] & 0x0f) | 0x40 // version 4
		b[8] = (b[8] & 0x3f) | 0x80 // RFC 4122 variant
		return frame.Str(fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])), nil
	})
}
