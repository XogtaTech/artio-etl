package frame

import (
	"math/rand"
	"strings"
	"testing"

	"github.com/xogtatech/snook-etl/internal/decimal"
)

// Property-based cover for the decimal type.
//
// Six separate places dropped a decimal's scale, and five of them were found by
// a person reading code. They were all one property: a decimal that goes in
// comes out equal, whatever it passed through. A generator asks that question a
// few hundred thousand times per run, which is the difference between a
// property that holds and one nobody has disproved.
//
// The generator leans on the shapes that actually broke — trailing zeros, the
// same number at two scales, zero, negatives, and the largest magnitude an
// int64 carries — because uniform random values would almost never produce
// them.

type decCase struct {
	precision int32
	scale     int32
	unscaled  int64
	null      bool
}

func (d decCase) field(name string) Field { return DecimalField(name, d.precision, d.scale) }

func (d decCase) value() Value {
	if d.null {
		return NullOf(KindDecimal)
	}

	return Decimal(d.unscaled, d.scale)
}

func genDecimal(rnd *rand.Rand) decCase {
	scale := int32(rnd.Intn(7))
	precision := scale + 1 + int32(rnd.Intn(int(decimal.MaxPrecision-scale)))

	var unscaled int64
	switch rnd.Intn(10) {
	case 0:
		unscaled = 0
	case 1:
		unscaled = 1
	case 2:
		// The largest value this precision holds, which is where overflow
		// lives.
		unscaled = pow10i(precision) - 1
	case 3, 4:
		// Trailing zeros: the same number is also expressible at a smaller
		// scale, which is what the join key has to canonicalise.
		unscaled = int64(rnd.Intn(10_000)) * 100
	default:
		unscaled = rnd.Int63n(pow10i(precision))
	}
	if rnd.Intn(3) == 0 {
		unscaled = -unscaled
	}

	return decCase{precision: precision, scale: scale, unscaled: unscaled, null: rnd.Intn(20) == 0}
}

func pow10i(n int32) int64 {
	out := int64(1)
	for i := int32(0); i < n; i++ {
		out *= 10
	}

	return out
}

// Deterministic: a failure is reproducible from the seed printed with it.
func cases(t *testing.T, n int) []decCase {
	t.Helper()
	rnd := rand.New(rand.NewSource(20260908))
	out := make([]decCase, n)
	for i := range out {
		out[i] = genDecimal(rnd)
	}

	return out
}

// A decimal written into a column comes back as the same number, with its type.
// This is the shape that broke when a column was built from a Kind alone.
func TestPropertyAColumnRoundTripsEveryDecimal(t *testing.T) {
	for _, c := range cases(t, 20_000) {
		col := NewColumnFor(c.field("amount"), 1)
		col.Append(c.value())

		got := col.At(0)
		if c.null {
			if !got.Null {
				t.Fatalf("decimal(%d,%d) null came back as %s", c.precision, c.scale, got.String())
			}

			continue
		}
		if got.Kind != KindDecimal {
			t.Fatalf("decimal(%d,%d) came back as %v", c.precision, c.scale, got.Kind)
		}
		if got.I != c.unscaled || got.Scale != c.scale {
			t.Fatalf("decimal(%d,%d) %d came back as %d at scale %d",
				c.precision, c.scale, c.unscaled, got.I, got.Scale)
		}
	}
}

// Serialisation is where the spill lost the scale, and a spill is one memory
// budget away from every join.
func TestPropertyColumnDataRoundTripsEveryDecimal(t *testing.T) {
	for _, c := range cases(t, 20_000) {
		col := NewColumnFor(c.field("amount"), 1)
		col.Append(c.value())

		back, err := ColumnFromData(col.Data())
		if err != nil {
			t.Fatalf("decimal(%d,%d): %v", c.precision, c.scale, err)
		}
		if back.At(0).String() != col.At(0).String() {
			t.Fatalf("decimal(%d,%d) %d: %q through serialisation became %q",
				c.precision, c.scale, c.unscaled, col.At(0).String(), back.At(0).String())
		}
	}
}

// SetRows rebuilt every column from its field's Kind.
func TestPropertySetRowsRoundTripsEveryDecimal(t *testing.T) {
	for _, c := range cases(t, 10_000) {
		f := New([]Field{c.field("amount")})
		if err := f.SetRows([][]Value{{c.value()}}); err != nil {
			t.Fatalf("decimal(%d,%d): %v", c.precision, c.scale, err)
		}
		got := f.Col(0).At(0)
		if c.null {
			if !got.Null {
				t.Fatalf("null became %s", got.String())
			}

			continue
		}
		if got.I != c.unscaled || got.Scale != c.scale {
			t.Fatalf("decimal(%d,%d) %d became %d at scale %d",
				c.precision, c.scale, c.unscaled, got.I, got.Scale)
		}
	}
}

// Rendering and parsing are inverses, so a decimal that reaches a CSV or a
// JSON document can be read back as the number it was.
func TestPropertyFormatAndParseAreInverses(t *testing.T) {
	for _, c := range cases(t, 20_000) {
		if c.null {
			continue
		}
		text := decimal.Format(c.unscaled, c.scale)
		back, err := decimal.Parse(text, c.scale)
		if err != nil {
			t.Fatalf("decimal(%d,%d) %d rendered %q, which will not parse: %v",
				c.precision, c.scale, c.unscaled, text, err)
		}
		if back != c.unscaled {
			t.Fatalf("%q parsed back as %d, not %d", text, back, c.unscaled)
		}
	}
}

// Equality is by value, not by representation: 1.5 and 1.50 are one number.
// Without a decimal case, compareKey fell to its string branch, where every
// decimal carries the same empty string and every pair compared equal.
func TestPropertyEqualityIsByValueAcrossScales(t *testing.T) {
	rnd := rand.New(rand.NewSource(20260909))
	for i := 0; i < 20_000; i++ {
		c := genDecimal(rnd)
		if c.null || c.scale >= 6 {
			continue
		}
		// The same number written one scale wider.
		wider, err := decimal.Rescale(c.unscaled, c.scale, c.scale+1)
		if err != nil {
			continue
		}
		a, b := Decimal(c.unscaled, c.scale), Decimal(wider, c.scale+1)
		if !compareKey(a, b) {
			t.Fatalf("%s and %s are the same number but compare unequal", a.String(), b.String())
		}

		// And a genuinely different number does not.
		other := Decimal(c.unscaled+1, c.scale)
		if compareKey(a, other) {
			t.Fatalf("%s and %s compare equal", a.String(), other.String())
		}
	}
}

// The invariant Value.Key's own comment states: the hash a join builds and the
// comparison it makes must agree, or a join finds different matches depending
// on how much memory it was given. That is exactly what happened — the spilled
// path keyed on an unscaled integer the resident path had canonicalised.
func TestPropertyTheKeyAgreesWithTheComparison(t *testing.T) {
	rnd := rand.New(rand.NewSource(20260910))
	for i := 0; i < 20_000; i++ {
		a, b := genDecimal(rnd), genDecimal(rnd)
		if a.null || b.null {
			continue
		}
		av, bv := Decimal(a.unscaled, a.scale), Decimal(b.unscaled, b.scale)

		ak, ok1 := av.Key()
		bk, ok2 := bv.Key()
		if !ok1 || !ok2 {
			t.Fatal("a non-null decimal must produce a key")
		}
		if (ak == bk) != compareKey(av, bv) {
			t.Fatalf("%s and %s: keys %q/%q but comparison says %v",
				av.String(), bv.String(), ak, bk, compareKey(av, bv))
		}
	}
}

// A column's key and a value's key are two implementations of one thing: the
// resident join reads from columns, the spilled join rebuilds values from disk.
func TestPropertyTheColumnKeyAndTheValueKeyAgree(t *testing.T) {
	for _, c := range cases(t, 20_000) {
		if c.null {
			continue
		}
		col := NewColumnFor(c.field("k"), 1)
		col.Append(c.value())

		var b strings.Builder
		if !col.WriteKey(&b, 0) {
			t.Fatal("a non-null decimal column cell must produce a key")
		}
		valueKey, _ := col.At(0).Key()
		if b.String() != valueKey {
			t.Fatalf("decimal(%d,%d) %d: column key %q, value key %q",
				c.precision, c.scale, c.unscaled, b.String(), valueKey)
		}
	}
}
