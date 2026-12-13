package aggregate

import (
	"github.com/xogtatech/artio-etl/internal/decimal"
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// The banking case, end to end through the accumulator: a hundred thousand
// card transactions in pennies, summed. The float column is the control — it
// is what this engine did before, and it is wrong by an amount that grows
// with the row count while reporting nothing.
func TestSummingMoneyIsExactAndFloatIsNot(t *testing.T) {
	const rows = 100_000
	exact := &accumulator{fn: "sum"}
	approx := &accumulator{fn: "sum"}
	for i := 0; i < rows; i++ {
		exact.add(frame.Decimal(1, 2)) // 0.01
		approx.add(frame.Float(0.01))
	}

	got := exact.result(Spec{Fn: "sum"}, frame.KindDecimal)
	if got.Kind != frame.KindDecimal {
		t.Fatalf("a decimal column must sum to a decimal, got %v", got.Kind)
	}
	if got.String() != "1000.00" {
		t.Fatalf("exact sum = %s, want 1000.00", got.String())
	}

	drifted := approx.result(Spec{Fn: "sum"}, frame.KindFloat)
	if drifted.String() == "1000" || drifted.String() == "1000.00" {
		t.Skip("float64 happened to land exactly at this row count; the point stands")
	}
	t.Logf("the float column reached %s", drifted.String())
}

// Scales are equal within a column, but a frame can be handed a value that
// disagrees. The wider scale wins, so nothing is truncated to fit.
func TestMixedScalesLiftRatherThanTruncate(t *testing.T) {
	a := &accumulator{fn: "sum"}
	a.add(frame.Decimal(150, 2))  // 1.50
	a.add(frame.Decimal(5, 1))    // 0.5
	a.add(frame.Decimal(1234, 4)) // 0.1234

	if got := a.result(Spec{Fn: "sum"}, frame.KindDecimal).String(); got != "2.1234" {
		t.Fatalf("sum = %s, want 2.1234", got)
	}
}

// A total past its type has no exact answer, and a wrapped one would be a
// smaller number reported as the truth. Null is the honest reading (and plain
// sum raises; see failure).
func TestATotalThatOverflowsIsNullNotWrapped(t *testing.T) {
	nines, _ := decimal.Sub128(decimal.Pow10(38), decimal.I128(1))
	a := &accumulator{fn: "sum"}
	a.add(frame.DecimalOf(nines, 2, 38))
	a.add(frame.DecimalOf(nines, 2, 38))

	got := a.result(Spec{Fn: "sum"}, frame.KindDecimal)
	if !got.Null {
		t.Fatalf("an overflowed total must be null, got %s", got.String())
	}
	if err := a.failure(Spec{Fn: "sum", Column: "amount"}); err == nil {
		t.Fatal("plain sum past its type must raise, as Spark does under ANSI")
	}
}

// Eighteen digits is no longer the edge. Spark sums decimal(18,2) as
// decimal(28,2), and so does this: two totals past an int64 are exact.
func TestATotalPastEighteenDigitsIsExact(t *testing.T) {
	a := &accumulator{fn: "sum"}
	a.add(frame.Value{Kind: frame.KindDecimal, I: 999_999_999_999_999_999, Scale: 2, Prec: 18})
	a.add(frame.Value{Kind: frame.KindDecimal, I: 999_999_999_999_999_999, Scale: 2, Prec: 18})

	got := a.result(Spec{Fn: "sum"}, frame.KindDecimal)
	if got.Null || got.String() != "19999999999999999.98" || got.Prec != 28 {
		t.Fatalf("sum = %s (precision %d), want 19999999999999999.98 as decimal(28,2)", got.String(), got.Prec)
	}
	b := &accumulator{fn: "avg"}
	b.add(frame.Value{Kind: frame.KindDecimal, I: 999_999_999_999_999_999, Scale: 2, Prec: 18})
	b.add(frame.Value{Kind: frame.KindDecimal, I: 999_999_999_999_999_998, Scale: 2, Prec: 18})
	if got := b.result(Spec{Fn: "avg"}, frame.KindDecimal); got.String() != "9999999999999999.985000" || got.Prec != 22 {
		t.Fatalf("avg = %s (precision %d), want 9999999999999999.985000 as decimal(22,6)", got.String(), got.Prec)
	}
}

// avg divides, which cannot be exact, so the scale and rounding are declared:
// four more places than the column, half-up, as Spark does.
func TestAverageDividesToADeclaredScale(t *testing.T) {
	a := &accumulator{fn: "avg"}
	a.add(frame.Decimal(1000, 2)) // 10.00
	a.add(frame.Decimal(500, 2))  // 5.00
	a.add(frame.Decimal(1, 2))    // 0.01

	// 15.01 / 3 = 5.003333...
	if got := a.result(Spec{Fn: "avg"}, frame.KindDecimal).String(); got != "5.003333" {
		t.Fatalf("avg = %s, want 5.003333", got)
	}
}

// A decimal and an int in the same aggregate: the decimal path must not claim
// the answer for a column that is not one.
func TestAnIntegerColumnIsUnaffected(t *testing.T) {
	a := &accumulator{fn: "sum"}
	a.add(frame.Int(2))
	a.add(frame.Int(3))

	got := a.result(Spec{Fn: "sum"}, frame.KindInt)
	if got.Kind == frame.KindDecimal {
		t.Fatalf("an integer column summed to a decimal: %s", got.String())
	}
	if got.String() != "5" {
		t.Fatalf("sum = %s", got.String())
	}
}
