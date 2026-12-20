package transforms

import (
	"fmt"
	"math"

	"github.com/xogtatech/artio-etl/internal/decimal"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// Functions whose answer is as exact as what they were given.
//
// These used to answer a double whatever they were handed, and that is not a
// cosmetic difference: abs(-9007199254740993) came back as 9007199254740992,
// the wrong number, silently. The cross-engine comparison could not see it
// either, because it rendered both sides through a float before comparing —
// so an exactness bug was invisible to the tool built to find exactness bugs.
//
// Spark keeps the type: abs of an int is an int, round of a decimal is a
// decimal. Doing the same is not deference to Spark for its own sake; it is
// what the exact-numbers guarantee promises, and a guarantee the engine breaks
// inside its own arithmetic is not a guarantee.

// preservesKind names the functions whose result kind is their input's.
//
// The planner asks KindFor before a row is read, and it used to be told
// "double" for all of these because the registry holds one static kind per
// function. The set is small and explicit rather than a rule about groups: a
// function belongs here because its answer is the same kind as its argument,
// which is a fact about each one and not about the family it is filed under.
var preservesKind = map[string]bool{
	"abs": true, "negative": true, "positive": true,
	"nullifzero": true, "zeroifnull": true,
	"greatest": true, "least": true, "pmod": true,
	"round": true, "bround": true,
	"mod": true, "try_mod": true,
	"try_add": true, "try_subtract": true, "try_multiply": true,
	"floor": true, "ceil": true, "ceiling": true,
}

// PreservesInputKind reports whether fn answers in the kind it was given.
func PreservesInputKind(fn string) bool { return preservesKind[fn] }

// exactUnary registers a function that answers in its input's kind: integers
// stay integers, decimals stay decimals at their own scale, and everything
// else goes through a float as before.
//
// The declared kind stays KindFloat because the registry holds one, and it is
// what a caller gets for a float input; KindFor overrides it from the input
// for the kinds that matter. That split is not elegant and it is honest: the
// static kind is what the registry can express, and the real answer needs the
// input.
func exactUnary(name, group string, i func(int64) int64, f func(float64) float64) {
	register(name, group, frame.KindFloat, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		if o.Null {
			return frame.NullOf(o.Kind), nil
		}
		switch o.Kind {
		case frame.KindInt:
			// abs and negation of the most negative integer have no answer.
			// Spark raises under ANSI; wrapping around to the same negative
			// number, as the machine does, is a wrong answer that looks like
			// a right one.
			if o.I == math.MinInt64 && (name == "abs" || name == "negative") {
				return frame.Value{}, fmt.Errorf("ARITHMETIC_OVERFLOW: %s of %d overflows", name, o.I)
			}
			return frame.Int(i(o.I)), nil
		case frame.KindDecimal:
			// The unscaled integer carries the digits; the scale is untouched
			// by a sign change, so the same operation applies to it at its
			// full width. A decimal never reaches the 128-bit edge, so none
			// of these can overflow.
			if o.Hi == 0 && o.I != math.MinInt64 {
				return frame.Value{Kind: frame.KindDecimal, I: i(o.I), Scale: o.Scale, Prec: o.Prec}, nil
			}
			u := o.Unscaled()
			switch {
			case name == "negative", name == "abs" && u.Sign() < 0:
				u = u.Neg()
			}
			return frame.DecimalOf(u, o.Scale, o.Prec), nil
		}
		x, ok := o.AsApproximate()
		if !ok {
			return frame.NullOf(frame.KindFloat), nil
		}

		return frame.Float(f(x)), nil
	})
}

// roundTo registers round or bround: the same function with a different rule
// for the halves.
func roundTo(name string, mode decimal.Rounding) {
	register(name, "math", frame.KindFloat, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if o.Null {
			return frame.NullOf(o.Kind), nil
		}
		scale := 0
		if len(args) > 0 {
			if s, ok := args[0].asInt(); ok {
				if err := checkIntArg(name, "scale", int64(s)); err != nil {
					return frame.Value{}, err
				}
				scale = int(s)
			}
		}
		switch o.Kind {
		case frame.KindInt:
			// Rounding an integer to zero or more places is the integer. A
			// negative scale rounds to tens, hundreds and so on, which is
			// what Spark does and is still exact.
			if scale >= 0 {
				return o, nil
			}
			unscaled, err := decimal.Round(o.I, 0, int32(scale), mode)
			if err != nil {
				return frame.Value{}, fmt.Errorf("ARITHMETIC_OVERFLOW: %s overflows", name)
			}
			for i := 0; i < -scale; i++ {
				if unscaled > math.MaxInt64/10 || unscaled < math.MinInt64/10 {
					return frame.Value{}, fmt.Errorf("ARITHMETIC_OVERFLOW: %s overflows", name)
				}
				unscaled *= 10
			}

			return frame.Int(unscaled), nil

		case frame.KindDecimal:
			// Spark's type: the scale is min(s, d) — rounding to more places
			// than the value has changes nothing — with one more integer
			// digit for the carry, and a negative d answers scale 0.
			if o.Hi == 0 && o.Prec > 0 && o.Prec <= decimal.NarrowPrecision && scale >= 0 {
				// A narrow value in a word: rounding adds at most the one
				// digit the type allows for, so it cannot leave an int64.
				to := min(o.Scale, int32(scale))
				r := o.I
				if to < o.Scale {
					r, _ = decimal.Round(o.I, o.Scale, to, mode)
				}
				return frame.Value{Kind: frame.KindDecimal, I: r, Scale: to, Prec: o.Prec - o.Scale + 1 + to}, nil
			}
			n := o.DecimalNumber()
			to := min(n.Scale, int32(max(scale, -decimal.MaxPrecision-1)))
			u := n.U
			if to < n.Scale {
				if o.Hi == 0 && n.Scale-to <= decimal.NarrowPrecision {
					r, _ := decimal.Round(o.I, n.Scale, to, mode)
					u = decimal.I128(r)
				} else {
					u = u.RoundPow10(n.Scale-to, mode)
				}
			}
			outScale := max(to, 0)
			if to < 0 {
				// The rounded figure scaled back up to units.
				var ok bool
				if u, ok = u.MulPow10(-to); !ok {
					return frame.Value{}, fmt.Errorf("ARITHMETIC_OVERFLOW: %s overflows", name)
				}
			}
			p := min(n.Prec-n.Scale+1+outScale, decimal.MaxPrecision)
			if to < 0 {
				p = min(max(n.Prec-n.Scale+1, -to+1), decimal.MaxPrecision)
			}
			if !u.FitsPrecision(p) {
				return frame.Value{}, &decimal.OverflowError{Value: decimal.FormatWide(u, outScale), Precision: p, Scale: outScale}
			}
			return frame.DecimalOf(u, outScale, p), nil
		}

		x, ok := o.AsApproximate()
		if !ok {
			return frame.NullOf(frame.KindFloat), nil
		}
		// Rounded from the double's shortest decimal form, as Spark does:
		// round(2.675, 2) is 2.68, where scaling the binary value and rounding
		// it gives 2.67.
		return frame.Float(roundFloat(x, scale, mode)), nil
	})
}

// widestExact is the kind a comparison over several values answers in.
//
// greatest and least return one of their arguments, so the answer's kind is
// the widest of what went in: all integers give an integer, a decimal among
// them gives a decimal, and one approximate value makes the whole thing
// approximate — which is the ordinary numeric tower and the reason a float
// anywhere in an expression is worth noticing.
func widestExact(values ...frame.Value) frame.Kind {
	kind := frame.KindInt
	for _, v := range values {
		switch v.Kind {
		case frame.KindFloat:
			return frame.KindFloat
		case frame.KindDecimal:
			kind = frame.KindDecimal
		}
	}

	return kind
}
