package conform

import (
	"math"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/transforms"
)

// The values that separate an exact comparison from an approximate one.
//
// Each of these used to render identically to its neighbour, because every
// number went through float64 and nine significant digits before being
// compared. Two engines disagreeing about any of them would have looked like
// agreement.
func TestExactValuesRenderExactly(t *testing.T) {
	for _, tc := range []struct {
		name string
		v    frame.Value
		want string
	}{
		{"an int64 past the float53 boundary", frame.Int(9007199254740993), "9007199254740993"},
		{"its neighbour", frame.Int(9007199254740992), "9007199254740992"},
		{"thirteen digits", frame.Int(1234567890123), "1234567890123"},
		{"thirteen digits, one apart", frame.Int(1234567890124), "1234567890124"},
		{"the largest int64", frame.Int(9223372036854775807), "9223372036854775807"},
		{"money", frame.Decimal(150, 2), "1.50"},
		{"money at another scale", frame.Decimal(15, 1), "1.5"},
		{"a long decimal", frame.Decimal(123456789012345678, 2), "1234567890123456.78"},
		{"a negative decimal", frame.Decimal(-1, 2), "-0.01"},
	} {
		if got := Canonical(tc.v); got != tc.want {
			t.Errorf("%s: rendered %q, want %q", tc.name, got, tc.want)
		}
	}
}

// Values that differ must not render the same.
//
// This is the property the old canonicaliser broke, stated directly: a
// comparison that maps two different answers onto one string cannot report
// that two engines disagree about them.
func TestValuesThatDifferRenderDifferently(t *testing.T) {
	for _, pair := range [][2]frame.Value{
		{frame.Int(9007199254740993), frame.Int(9007199254740992)},
		{frame.Int(1234567890123), frame.Int(1234567890124)},
		{frame.Decimal(150, 2), frame.Decimal(151, 2)},
		{frame.Decimal(100000000000000001, 2), frame.Decimal(100000000000000002, 2)},
		// A scale difference is a type difference, and the harness reports it.
		{frame.Decimal(150, 2), frame.Decimal(15, 1)},
	} {
		a, b := Canonical(pair[0]), Canonical(pair[1])
		if a == b {
			t.Errorf("%v and %v both render as %q, so a divergence between them is invisible",
				pair[0], pair[1], a)
		}
	}
}

// Approximate numbers carry the one tolerance, and it is the documented one.
func TestOnlyApproximateNumbersHaveATolerance(t *testing.T) {
	// Two doubles differing past the ninth significant digit are one answer.
	if a, b := Canonical(frame.Float(1.0000000001)), Canonical(frame.Float(1.0000000002)); a != b {
		t.Errorf("doubles differing in the tenth digit rendered %q and %q; the documented "+
			"tolerance is %d significant digits", a, b, FloatDigits)
	}
	// Two doubles differing within it are two.
	if a, b := Canonical(frame.Float(1.00000001)), Canonical(frame.Float(1.00000002)); a == b {
		t.Errorf("doubles differing in the eighth digit both rendered %q, which is inside the "+
			"documented tolerance of %d digits", a, FloatDigits)
	}
	for _, tc := range []struct {
		v    frame.Value
		want string
	}{
		{frame.Bool(true), "true"},
		{frame.Str("x"), "x"},
		{frame.Date(time.Date(2026, 9, 9, 0, 0, 0, 0, time.UTC)), "2026-09-09"},
	} {
		if got := Canonical(tc.v); got != tc.want {
			t.Errorf("rendered %q, want %q", got, tc.want)
		}
	}
}

// The Go and Python canonicalisers agree.
//
// The comparison has two sides and the rule is therefore written twice, which
// is two chances to get it wrong. This runs the same values through both and
// fails if they disagree — including the cases the old pair got wrong in the
// same direction, which is how the defect stayed invisible: both sides
// destroyed the same information, so the diff was clean.
func TestTheTwoCanonicalisersAgree(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 is not on PATH; the Spark side cannot be checked here")
	}
	cases := []struct {
		expr string // python expression producing the value
		v    frame.Value
	}{
		{"9007199254740993", frame.Int(9007199254740993)},
		{"9223372036854775807", frame.Int(9223372036854775807)},
		{"-1234567890123", frame.Int(-1234567890123)},
		{"Decimal('1.50')", frame.Decimal(150, 2)},
		{"Decimal('-0.01')", frame.Decimal(-1, 2)},
		{"Decimal('1234567890123456.78')", frame.Decimal(123456789012345678, 2)},
		{"True", frame.Bool(true)},
		{"False", frame.Bool(false)},
		{"None", frame.NullOf(frame.KindString)},
		{"float('nan')", frame.Float(nan())},
		{"float('inf')", frame.Float(inf(1))},
		{"float('-inf')", frame.Float(inf(-1))},
		{"0.1", frame.Float(0.1)},
		{"'plain'", frame.Str("plain")},
		{"datetime.datetime(2026, 8, 31, 10, 11, 12)",
			frame.Time(time.Date(2026, 8, 31, 10, 11, 12, 0, time.UTC))},
		{"datetime.datetime(2026, 8, 31, 10, 11, 12, 500000)",
			frame.Time(time.Date(2026, 8, 31, 10, 11, 12, 500_000_000, time.UTC))},
		{"{'b': 2, 'a': None}", nestedMap([]frame.Value{frame.Str("b"), frame.Str("a")}, []frame.Value{frame.Int(2), frame.NullOf(frame.KindInt)})},
		{"R((1, 'x'), ('n', 'm'))", nestedStruct([]string{"n", "m"}, []frame.Value{frame.Int(1), frame.Str("x")})},
		{"datetime.datetime(2026, 8, 31, 10, 11, 12, 120034)",
			frame.Time(time.Date(2026, 8, 31, 10, 11, 12, 120_034_000, time.UTC))},
	}

	var script strings.Builder
	script.WriteString("import sys, datetime\nfrom decimal import Decimal\n" +
		"class R(tuple):\n    def __new__(cls, vals, fields):\n        o = tuple.__new__(cls, vals)\n        o.__fields__ = list(fields)\n        return o\n" +
		"sys.path.insert(0, " + quote(filepath.Join("..", "..", "scripts")) + ")\n" +
		"from conform_canonical import canonical\n")
	for _, c := range cases {
		script.WriteString("print(canonical(" + c.expr + "))\n")
	}

	out, err := exec.Command(python, "-c", script.String()).CombinedOutput()
	if err != nil {
		t.Fatalf("running the Python canonicaliser: %v\n%s", err, out)
	}
	got := strings.Split(strings.TrimRight(string(out), "\n"), "\n")
	if len(got) != len(cases) {
		t.Fatalf("expected %d lines from Python, got %d:\n%s", len(cases), len(got), out)
	}
	for i, c := range cases {
		want := Canonical(c.v)
		if got[i] != want {
			t.Errorf("%s: Python rendered %q, Go rendered %q", c.expr, got[i], want)
		}
	}
}

func quote(s string) string { return "'" + strings.ReplaceAll(s, "'", "\\'") + "'" }

func nan() float64      { return math.NaN() }
func inf(s int) float64 { return math.Inf(s) }

func nestedMap(k, v []frame.Value) frame.Value { return transforms.MapOf(k, v) }

func nestedStruct(names []string, vals []frame.Value) frame.Value {
	sv, err := transforms.StructOf(names, vals)
	if err != nil {
		panic(err)
	}

	return sv
}
