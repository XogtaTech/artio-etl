package aggregate

import (
	"math/rand" // nosemgrep: go.lang.security.audit.crypto.math_random.math-random-used -- test code
	"testing"

	"github.com/xogtatech/artio-etl/internal/decimal"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// Summing money, against an independently computed answer.
//
// The accumulator is the thing being tested, so the expected total is built
// the other way — by string, through the decimal package's own parse — rather
// than by running the accumulator twice and agreeing with itself.
//
// The generator is small and local rather than shared: three packages need one
// and a shared testing package would be a fourth thing to keep in step with
// the type. It leans on the shapes that broke — zero, negatives, trailing
// zeros and the largest magnitude a precision holds.
func genUnscaled(rnd *rand.Rand, scale int32) int64 {
	switch rnd.Intn(8) {
	case 0:
		return 0
	case 1:
		return 1
	case 2, 3:
		return int64(rnd.Intn(10_000)) * 100
	case 4:
		return -int64(rnd.Intn(1_000_000))
	default:
		return rnd.Int63n(1_000_000_000)
	}
}

func TestPropertyASumOfDecimalsIsExact(t *testing.T) {
	rnd := rand.New(rand.NewSource(20260911))
	for round := 0; round < 500; round++ {
		scale := int32(rnd.Intn(5))
		rows := 1 + rnd.Intn(400)

		a := &accumulator{fn: "sum"}
		var want int64
		var overflowed bool
		for i := 0; i < rows; i++ {
			u := genUnscaled(rnd, scale)
			a.add(frame.Decimal(u, scale))
			sum, err := decimal.Add(want, u)
			if err != nil {
				overflowed = true

				break
			}
			want = sum
		}
		if overflowed {
			continue
		}

		got := a.result(Spec{Fn: "sum"}, frame.KindDecimal)
		if got.Null {
			t.Fatalf("scale %d, %d rows: the sum came back null", scale, rows)
		}
		if got.String() != decimal.Format(want, scale) {
			t.Fatalf("scale %d, %d rows: summed %s, want %s",
				scale, rows, got.String(), decimal.Format(want, scale))
		}
	}
}

// A total that will not fit is a null, never a wrapped smaller number: a wrong
// figure that looks plausible is the one failure mode money cannot have.
func TestPropertyAnOverflowingSumIsNullNotWrapped(t *testing.T) {
	rnd := rand.New(rand.NewSource(20260912))
	nines, _ := decimal.Sub128(decimal.Pow10(38), decimal.I128(1))
	for round := 0; round < 200; round++ {
		a := &accumulator{fn: "sum"}
		a.add(frame.DecimalOf(nines, 2, 38))
		a.add(frame.Decimal(1+rnd.Int63n(1000), 2))

		got := a.result(Spec{Fn: "sum"}, frame.KindDecimal)
		if !got.Null {
			t.Fatalf("an overflowing total reported %s", got.String())
		}
	}
}

// The output field of sum and avg carries the type, or the column downstream
// is built at scale zero and renders the unscaled integer.
func TestPropertyTheAggregateOutputFieldKeepsTheType(t *testing.T) {
	rnd := rand.New(rand.NewSource(20260913))
	for i := 0; i < 2_000; i++ {
		scale := int32(rnd.Intn(7))
		precision := scale + 1 + int32(rnd.Intn(int(decimal.MaxPrecision-scale)))
		in := frame.DecimalField("amount", precision, scale)

		sum := aggField("total", "sum", in)
		if sum.Kind != frame.KindDecimal || sum.Scale() != scale {
			t.Fatalf("sum of decimal(%d,%d) is %v scale %d", precision, scale, sum.Kind, sum.Scale())
		}

		avg := aggField("mean", "avg", in)
		wantScale := scale + 4
		if wantScale > decimal.MaxPrecision {
			wantScale = decimal.MaxPrecision
		}
		if avg.Kind != frame.KindDecimal || avg.Scale() != wantScale {
			t.Fatalf("avg of decimal(%d,%d) is %v scale %d, want scale %d",
				precision, scale, avg.Kind, avg.Scale(), wantScale)
		}
	}
}
