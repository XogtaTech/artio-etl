package frame

import (
	"strings"
	"testing"
)

// Five separate places rebuilt a decimal field as `Field{Name: x, Kind: k}`
// and dropped the scale. Each rendered the column's unscaled integer — 123.45
// as 12345 — with nothing to say it had happened. Review found them one at a
// time; these are the guards that make the next one impossible or immediate.

// The compile-time half: precision and scale are unexported, so no other
// package can set them in a literal, and DecimalField cannot be called without
// them. This test documents the intent — the enforcement itself is that
// internal/sources, internal/runner, internal/aggregate and internal/targets
// no longer compile if they try.
func TestADecimalFieldCarriesItsType(t *testing.T) {
	f := DecimalField("amount", 11, 2)
	if f.Kind != KindDecimal || f.Precision() != 11 || f.Scale() != 2 {
		t.Fatalf("= %v(%d,%d)", f.Kind, f.Precision(), f.Scale())
	}
	// Copying carries the whole type, which is what every join depends on.
	copied := append([]Field{}, f)[0]
	if copied.Precision() != 11 || copied.Scale() != 2 {
		t.Fatal("a copied decimal field lost its type")
	}
}

// The runtime half, for the shape the compiler cannot see: a Field literal
// with KindDecimal and no precision. It cannot be caught at compile time — the
// zero value of an int32 is a valid int32 — so it fails at the moment a column
// is built, naming the cause, rather than a hundredfold error in a total.
func TestBuildingADecimalColumnWithoutAScaleIsRefused(t *testing.T) {
	defer func() {
		r := recover()
		if r == nil {
			t.Fatal("a decimal field with no precision must not build a column")
		}
		if !strings.Contains(r.(string), "DecimalField") {
			t.Errorf("the panic should say how to fix it: %v", r)
		}
	}()
	NewColumnFor(Field{Name: "amount", Kind: KindDecimal}, 1)
}

// The same guard reached through the Kind-only constructor, which is how four
// of the five bugs were written.
func TestTheKindOnlyConstructorCannotBuildADecimal(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("NewColumn(KindDecimal, n) must not produce a scale-zero column")
		}
	}()
	NewColumn(KindDecimal, 1)
}

// A type that is not a type at all.
func TestAnImpossibleDecimalTypeIsRefusedAtConstruction(t *testing.T) {
	for _, c := range []struct{ precision, scale int32 }{
		{0, 0},  // no digits
		{4, 9},  // more decimal places than digits
		{4, -1}, // negative scale
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("decimal(%d,%d) must be refused", c.precision, c.scale)
				}
			}()
			DecimalField("x", c.precision, c.scale)
		}()
	}
}

// SetRows rebuilt every column from its field's Kind alone, which is how a
// decimal frame lost its scale in production code rather than in a reader.
func TestSetRowsKeepsADecimalColumnsScale(t *testing.T) {
	f := New([]Field{DecimalField("amount", 11, 2)})
	if err := f.SetRows([][]Value{{Decimal(12345, 2)}, {Decimal(1, 2)}}); err != nil {
		t.Fatal(err)
	}
	if got := f.Col(0).At(0).String(); got != "123.45" {
		t.Fatalf("first row = %s, want 123.45", got)
	}
	if got := f.Col(0).At(1).String(); got != "0.01" {
		t.Fatalf("second row = %s, want 0.01", got)
	}
}
