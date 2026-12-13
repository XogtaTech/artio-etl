package decimal

import (
	"errors"
	"math"
	"testing"
)

// The reason this package exists. A float64 cannot hold 0.1, so a column of
// pennies drifts as it accumulates — and the drift is deterministic, which is
// what makes it dangerous in a multi-cloud claim: three clouds running the
// same engine produce the same wrong total and look like they agree.
func TestSummingPenniesIsExactWhereFloatDrifts(t *testing.T) {
	const rows = 10_000_000
	var exact int64
	for i := 0; i < rows; i++ {
		sum, err := Add(exact, 1) // 0.01 at scale 2
		if err != nil {
			t.Fatal(err)
		}
		exact = sum
	}
	if got := Format(exact, 2); got != "100000.00" {
		t.Fatalf("exact sum = %s, want 100000.00", got)
	}

	var drifting float64
	for i := 0; i < rows; i++ {
		drifting += 0.01
	}
	if drifting == 100000.0 {
		t.Fatal("float64 summed ten million pennies exactly; this test is no longer measuring anything")
	}
	t.Logf("float64 reached %.10f — off by %.10f", drifting, drifting-100000)
}

func TestParseIsExactOrRefuses(t *testing.T) {
	for _, c := range []struct {
		text  string
		scale int32
		want  int64
	}{
		{"123.45", 2, 12345},
		{"-123.45", 2, -12345},
		{"0.01", 2, 1},
		{"100", 2, 10000},
		{"1.2300", 2, 123}, // trailing zeros carry no information
		{"+7.5", 1, 75},
		{".5", 2, 50},
		{"-0.00", 2, 0},
	} {
		got, err := Parse(c.text, c.scale)
		if err != nil || got != c.want {
			t.Errorf("Parse(%q, %d) = %d, %v; want %d", c.text, c.scale, got, err, c.want)
		}
	}

	// More precision than the column holds is a contract violation, not a
	// rounding opportunity: this is the moment the wrong number would enter.
	for _, c := range []struct {
		text  string
		scale int32
	}{
		{"1.005", 2},
		{"0.001", 2},
		{"12.3.4", 2},
		{"", 2},
		{"-", 2},
		{"abc", 2},
		{"99999999999999999999", 2},
	} {
		if got, err := Parse(c.text, c.scale); err == nil {
			t.Errorf("Parse(%q, %d) = %d; want an error", c.text, c.scale, got)
		}
	}
}

func TestFormatRoundTrips(t *testing.T) {
	for _, c := range []struct {
		unscaled int64
		scale    int32
		want     string
	}{
		{12345, 2, "123.45"},
		{-12345, 2, "-123.45"},
		{1, 2, "0.01"},
		{-1, 2, "-0.01"},
		{0, 2, "0.00"},
		{100, 0, "100"},
		{-5, 4, "-0.0005"},
	} {
		if got := Format(c.unscaled, c.scale); got != c.want {
			t.Errorf("Format(%d, %d) = %q, want %q", c.unscaled, c.scale, got, c.want)
		}
		back, err := Parse(c.want, c.scale)
		if err != nil || back != c.unscaled {
			t.Errorf("round trip of %q: %d, %v", c.want, back, err)
		}
	}
}

// The most negative int64 has no positive counterpart, so formatting it by
// negating would overflow silently.
func TestFormatHandlesTheMostNegativeValue(t *testing.T) {
	if got := Format(math.MinInt64, 2); got != "-92233720368547758.08" {
		t.Fatalf("got %q", got)
	}
}

func TestRescaleRefusesToLoseDigits(t *testing.T) {
	if got, err := Rescale(12345, 2, 4); err != nil || got != 1234500 {
		t.Errorf("scaling up: %d, %v", got, err)
	}
	if got, err := Rescale(1234500, 4, 2); err != nil || got != 12345 {
		t.Errorf("scaling down over zeros: %d, %v", got, err)
	}
	// 123.45 cannot become a scale-1 value; refusing is the point.
	if _, err := Rescale(12345, 2, 1); err == nil {
		t.Error("dropping a non-zero digit must be refused")
	}
}

func TestArithmeticOverflowIsReportedNotWrapped(t *testing.T) {
	big := int64(999_999_999_999_999_999) // 18 nines, the largest we carry
	if _, err := Add(big, 1); !errors.Is(err, ErrOverflow) {
		t.Errorf("add past 18 digits: %v", err)
	}
	if _, err := Mul(big, big); !errors.Is(err, ErrOverflow) {
		t.Errorf("multiply: %v", err)
	}
	if _, err := Sub(math.MinInt64, 1); err == nil {
		t.Error("subtracting from the most negative value must be refused")
	}
	// A sum that fits is not disturbed.
	if got, err := Add(big-1, 1); err != nil || got != big {
		t.Errorf("a sum that fits: %d, %v", got, err)
	}
}

func TestDivisionRoundsAsDeclared(t *testing.T) {
	// 10.00 / 3 = 3.333...
	got, err := Div(1000, 3, 2, 0, 2, HalfUp)
	if err != nil || Format(got, 2) != "3.33" {
		t.Errorf("10.00/3 = %s, %v", Format(got, 2), err)
	}
	// 1.00 / 8 = 0.125 → half-up gives 0.13, half-even gives 0.12.
	up, _ := Div(100, 8, 2, 0, 2, HalfUp)
	even, _ := Div(100, 8, 2, 0, 2, HalfEven)
	if Format(up, 2) != "0.13" {
		t.Errorf("half-up 1.00/8 = %s", Format(up, 2))
	}
	if Format(even, 2) != "0.12" {
		t.Errorf("half-even 1.00/8 = %s", Format(even, 2))
	}
	// Negatives round away from zero under half-up, symmetrically.
	down, _ := Div(-100, 8, 2, 0, 2, HalfUp)
	if Format(down, 2) != "-0.13" {
		t.Errorf("half-up -1.00/8 = %s", Format(down, 2))
	}
	if _, err := Div(1, 0, 2, 0, 2, HalfUp); err == nil {
		t.Error("division by zero must be refused")
	}
}

func TestCompareAcrossScales(t *testing.T) {
	// 1.5 and 1.50 are the same number written two ways.
	if got, err := Compare(15, 1, 150, 2); err != nil || got != 0 {
		t.Errorf("1.5 vs 1.50 = %d, %v", got, err)
	}
	if got, _ := Compare(151, 2, 15, 1); got != 1 {
		t.Errorf("1.51 vs 1.5 = %d", got)
	}
	if got, _ := Compare(-1, 2, 0, 0); got != -1 {
		t.Errorf("-0.01 vs 0 = %d", got)
	}
}

func TestParseTypeReadsPrecisionAndScale(t *testing.T) {
	for _, c := range []struct {
		text            string
		wantP, wantS    int32
		wantOK, wantErr bool
	}{
		{"decimal(11,2)", 11, 2, true, false},
		{"decimal(11, 2)", 11, 2, true, false},
		{"numeric(9,2)", 9, 2, true, false},
		{"DECIMAL(5)", 5, 0, true, false},
		{"bigint", 0, 0, false, false},
		{"decimal", 10, 0, true, false}, // Spark's bare decimal is decimal(10,0)
		{"numeric", 10, 0, true, false},
		{"decimal(38,2)", 38, 2, true, false}, // the widest Spark allows
		{"decimal(39,2)", 0, 0, true, true},   // wider than any decimal carries
		{"decimal(0,0)", 0, 0, true, true},
		{"decimal(4,9)", 0, 0, true, true}, // scale beyond precision
	} {
		p, s, ok, err := ParseType(c.text)
		if ok != c.wantOK || (err != nil) != c.wantErr {
			t.Errorf("ParseType(%q) = %d,%d,%v,%v", c.text, p, s, ok, err)

			continue
		}
		if !c.wantErr && ok && (p != c.wantP || s != c.wantS) {
			t.Errorf("ParseType(%q) = %d,%d; want %d,%d", c.text, p, s, c.wantP, c.wantS)
		}
	}
}

// The message an operator sees for a decimal this engine cannot carry has to
// say what the limit is, or they cannot decide what to do about it.
func TestTheRefusalExplainsItself(t *testing.T) {
	_, _, _, err := ParseType("decimal(39,10)")
	if err == nil {
		t.Fatal("decimal(39,10) must be refused")
	}
	for _, want := range []string{"39", "38", "refused rather than rounded"} {
		if !contains(err.Error(), want) {
			t.Errorf("the message is missing %q: %s", want, err)
		}
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}

	return false
}
