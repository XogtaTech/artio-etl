package transforms

import (
	"strings"
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// A DECIMAL's precision and scale come from pipeline text. They were narrowed
// to int32 before the range check, so DECIMAL(4294967306,2) wrapped to
// DECIMAL(10,2) and a scale of 4294967295 wrapped to -1, which frame.DecimalField
// then panicked on. Each spelling here must be refused with an error, never
// accepted and never a panic.
var outOfRangeDecimals = []string{
	"decimal(4294967306,2)",           // wraps to 10
	"decimal(10,4294967295)",          // wraps to -1
	"decimal(10,4294967306)",          // wraps to 10, equal to p
	"decimal(99999999999999999999,2)", // beyond int64
	"decimal(0,0)",
	"decimal(39,2)",
	"decimal(10,11)",
	"numeric(4294967334)", // wraps to 38
}

func TestCastTargetRefusesOutOfRangeDecimal(t *testing.T) {
	for _, name := range outOfRangeDecimals {
		if tgt, ok := parseCastTarget(name); ok {
			t.Errorf("%s accepted as decimal(%d,%d)", name, tgt.prec, tgt.scale)
		}
		_, err := castTargetOf(name)
		if err == nil || !strings.Contains(err.Error(), "INVALID_TYPE") {
			t.Errorf("%s: want an INVALID_TYPE error, got %v", name, err)
		}
	}
	for name, want := range map[string][2]int32{"decimal": {10, 0}, "decimal(38,38)": {38, 38}, "dec(5)": {5, 0}, "numeric(1,0)": {1, 0}} {
		tgt, err := castTargetOf(name)
		if err != nil || tgt.prec != want[0] || tgt.scale != want[1] {
			t.Errorf("%s: got (%d,%d) %v, want %v", name, tgt.prec, tgt.scale, err, want)
		}
	}
}

func TestCastToOutOfRangeDecimalIsAnErrorNotAPanic(t *testing.T) {
	for _, name := range outOfRangeDecimals {
		for _, fn := range []string{"cast", "try_cast"} {
			func() {
				defer func() {
					if r := recover(); r != nil {
						t.Errorf("%s to %s panicked: %v", fn, name, r)
					}
				}()
				if _, err := FieldFor(fn, frame.Field{Kind: frame.KindString}, []Arg{lit(name)}, nil); err == nil {
					t.Errorf("FieldFor %s to %s: want an error", fn, name)
				}
				if _, err := Apply(Call{Fn: fn, Args: []Arg{lit(name)}}, frame.Str("1.5"), nil, map[string]int{}); err == nil {
					t.Errorf("%s to %s: want an error", fn, name)
				}
			}()
		}
	}
}

func TestDecimalFunctionRefusesWrappingParameters(t *testing.T) {
	for _, ps := range [][2]any{{int64(4294967306), int64(2)}, {int64(10), int64(4294967295)}, {int64(10), int64(4294967306)}, {int64(-1), int64(0)}} {
		func() {
			defer func() {
				if r := recover(); r != nil {
					t.Errorf("decimal%v panicked: %v", ps, r)
				}
			}()
			args := []Arg{{Kind: ArgLiteral, Value: ps[0]}, {Kind: ArgLiteral, Value: ps[1]}}
			if f, err := FieldFor("decimal", frame.Field{Kind: frame.KindString}, args, nil); err == nil {
				t.Errorf("decimal%v accepted as %v", ps, f)
			}
		}()
	}
}

func TestCSVSchemaRefusesOutOfRangeDecimal(t *testing.T) {
	for _, name := range outOfRangeDecimals {
		func() {
			defer func() {
				if r := recover(); r != nil {
					t.Errorf("schema a %s panicked: %v", name, r)
				}
			}()
			_, err := parseDDLSchema("from_csv", "a "+name)
			if err == nil || !strings.Contains(err.Error(), "INVALID_TYPE") {
				t.Errorf("schema a %s: want an INVALID_TYPE error, got %v", name, err)
			}
		}()
	}
}
