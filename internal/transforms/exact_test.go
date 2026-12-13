package transforms

import (
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// The number that started this.
//
// abs(-9007199254740993) returned 9007199254740992 — not a rounding, a
// different integer. The value went through a float64 on its way out because
// the function's answer was declared to be a double, and every test the engine
// had passed while it did.
func TestAbsDoesNotCorruptALargeInteger(t *testing.T) {
	got, err := Apply(Call{Fn: "abs"}, frame.Int(-9007199254740993), nil, map[string]int{})
	if err != nil {
		t.Fatal(err)
	}
	if got.Kind != frame.KindInt {
		t.Errorf("abs of an integer answered %v, want an integer", got.Kind)
	}
	if got.String() != "9007199254740993" {
		t.Errorf("abs(-9007199254740993) = %s, want 9007199254740993", got.String())
	}
}

// Every function that answers in the kind it was given, checked on both exact
// kinds. A double result for any of them is a value that may differ from the
// input it was derived from, and for a decimal it is also a breach of the
// exact-numbers guarantee the target may be relying on.
func TestExactInputsGetExactAnswers(t *testing.T) {
	big := int64(9007199254740993)
	for _, tc := range []struct {
		fn   string
		args []Arg
		in   frame.Value
		want string
		kind frame.Kind
	}{
		{"abs", nil, frame.Int(-big), "9007199254740993", frame.KindInt},
		{"negative", nil, frame.Int(big), "-9007199254740993", frame.KindInt},
		{"positive", nil, frame.Int(-big), "-9007199254740993", frame.KindInt},
		{"abs", nil, frame.Decimal(-12345, 2), "123.45", frame.KindDecimal},
		{"negative", nil, frame.Decimal(12345, 2), "-123.45", frame.KindDecimal},
		{"zeroifnull", nil, frame.NullOf(frame.KindInt), "0", frame.KindInt},
		{"nullifzero", nil, frame.Int(big), "9007199254740993", frame.KindInt},
		// round and bround keep the decimal and its requested scale.
		{"round", []Arg{lit(1)}, frame.Decimal(12345, 2), "123.5", frame.KindDecimal},
		{"bround", []Arg{lit(1)}, frame.Decimal(12345, 2), "123.4", frame.KindDecimal},
		{"round", []Arg{lit(2)}, frame.Decimal(-1, 2), "-0.01", frame.KindDecimal},
		{"round", nil, frame.Int(big), "9007199254740993", frame.KindInt},
		// greatest and least return one of their arguments, whole.
		{"greatest", []Arg{lit(1)}, frame.Int(big), "9007199254740993", frame.KindInt},
		{"least", []Arg{lit(1)}, frame.Int(big), "1", frame.KindInt},
	} {
		got, err := Apply(Call{Fn: tc.fn, Args: tc.args}, tc.in, nil, map[string]int{})
		if err != nil {
			t.Errorf("%s: %v", tc.fn, err)
			continue
		}
		if got.String() != tc.want {
			t.Errorf("%s(%s) = %s, want %s", tc.fn, tc.in.String(), got.String(), tc.want)
		}
		if got.Kind != tc.kind {
			t.Errorf("%s(%s) answered %v, want %v", tc.fn, tc.in.String(), got.Kind, tc.kind)
		}
	}
}

// The planner has to agree with the runtime, or a target declaring
// exact-numbers refuses a pipeline that is exact — or admits one that is not.
func TestThePlannerAgreesAboutTheseKinds(t *testing.T) {
	for _, fn := range []string{"abs", "negative", "positive", "round", "bround",
		"greatest", "least", "zeroifnull", "nullifzero", "pmod"} {
		for _, in := range []frame.Kind{frame.KindInt, frame.KindDecimal} {
			got, ok := KindFor(fn, in)
			if !ok {
				t.Errorf("%s: the planner does not know it", fn)
				continue
			}
			if got != in {
				t.Errorf("%s on a %v column is planned as %v; the runtime answers %v",
					fn, in, got, in)
			}
		}
		// A double in is still a double out.
		if got, _ := KindFor(fn, frame.KindFloat); got != frame.KindFloat {
			t.Errorf("%s on a double column is planned as %v", fn, got)
		}
	}
}

// A function whose answer is a double whatever it is given casts a decimal to
// one, as Spark does, rather than answering NULL. sqrt read its input through
// AsFloat, which refuses a decimal, and so returned NULL for a money column.
func TestApproximateFunctionsAcceptADecimal(t *testing.T) {
	for _, tc := range []struct {
		fn   string
		args []Arg
		in   frame.Value
		want string
	}{
		{"sqrt", nil, frame.Decimal(225, 2), "1.5"},
		{"cbrt", nil, frame.Decimal(270, 1), "3"},
		{"ln", nil, frame.Decimal(100, 2), "0"},
		{"log10", nil, frame.Decimal(10000, 1), "3"},
		{"exp", nil, frame.Decimal(0, 2), "1"},
		{"pow", []Arg{lit(2)}, frame.Decimal(250, 2), "6.25"},
		{"log", []Arg{lit(100)}, frame.Decimal(100, 1), "2"},
	} {
		got, err := Apply(Call{Fn: tc.fn, Args: tc.args}, tc.in, nil, map[string]int{})
		if err != nil {
			t.Errorf("%s: %v", tc.fn, err)
			continue
		}
		if got.Null || got.Kind != frame.KindFloat || got.String() != tc.want {
			t.Errorf("%s(%s) = %v %q (null %v), want double %s", tc.fn, tc.in.String(), got.Kind, got.String(), got.Null, tc.want)
		}
	}
}
