package frame

import (
	"testing"
	"unsafe"

	"github.com/xogtatech/artio-etl/internal/decimal"
)

// A decimal is an unscaled integer and a scale, and the scale is part of the
// type rather than decoration on it. Every place that rebuilds a field has to
// carry it: dropped, the column is built at scale zero and renders the
// unscaled integer, so a total of 1000.00 reads as 100000 — not a rounding
// error but a hundredfold one. That escaped into a real run before this test
// existed.
func TestAColumnKeepsItsScale(t *testing.T) {
	f := DecimalField("amount", 11, 2)
	c := NewColumnFor(f, 4)
	c.Append(Decimal(12345, 2))
	c.Append(Decimal(1, 2))
	c.AppendNull()

	if got := c.At(0).String(); got != "123.45" {
		t.Errorf("first cell = %q, want 123.45", got)
	}
	if got := c.At(1).String(); got != "0.01" {
		t.Errorf("second cell = %q, want 0.01", got)
	}
	if !c.IsNull(2) {
		t.Error("the third cell is null")
	}
}

func TestTheContractCarriesPrecisionAndScale(t *testing.T) {
	kind, precision, scale, err := TypeFromContract("decimal(11,2)")
	if err != nil || kind != KindDecimal || precision != 11 || scale != 2 {
		t.Fatalf("= %v,%d,%d,%v", kind, precision, scale, err)
	}
	// Up to Spark's 38 digits is carried exactly; past it is refused, not
	// rounded.
	if _, p, s, err := TypeFromContract("decimal(38,4)"); err != nil || p != 38 || s != 4 {
		t.Errorf("decimal(38,4) = %d,%d,%v", p, s, err)
	}
	if _, _, _, err := TypeFromContract("decimal(39,4)"); err == nil {
		t.Error("decimal(39,4) must be refused")
	}
	// A bare decimal is Spark's decimal(10,0).
	if _, p, s, err := TypeFromContract("numeric"); err != nil || p != 10 || s != 0 {
		t.Errorf("a bare numeric = %d,%d,%v, want decimal(10,0)", p, s, err)
	}
}

// A wide decimal stored in a column keeps both words, and a column that holds
// one stops reporting itself uniform so no fast path reads half of it.
func TestAWideDecimalColumnKeepsBothWords(t *testing.T) {
	c := NewColumnFor(DecimalField("amount", 38, 2), 4)
	c.Append(Decimal(12345, 2))
	if !c.Uniform() || c.Wide() {
		t.Fatal("a column of narrow values is uniform")
	}
	big, err := decimal.ParseWide("-123456789012345678901234567890.12", 2)
	if err != nil {
		t.Fatal(err)
	}
	c.Append(DecimalOf(big, 2, 38))
	c.AppendNull()
	c.Append(Decimal(-1, 2))
	if c.Uniform() || !c.Wide() {
		t.Fatal("a column holding a wide value must not be uniform")
	}
	for i, want := range []string{"123.45", "-123456789012345678901234567890.12", "", "-0.01"} {
		if got := c.At(i).String(); got != want {
			t.Errorf("cell %d = %q, want %q", i, got, want)
		}
	}
	if c.At(1).Prec != 38 {
		t.Errorf("a cell read from a decimal(38,2) column has precision %d", c.At(1).Prec)
	}
	f := New([]Field{DecimalField("amount", 38, 2)})
	f.cols[0] = c
	f.n = c.Len()
	for _, g := range []*Frame{f.Slice(1, 3), f.Slice(0, 4)} {
		if got := g.Col(0).At(0).String(); got != g.Col(0).At(0).String() || g.Col(0).Len() == 0 {
			t.Fatal("slice")
		}
	}
	if got := f.Slice(1, 3).Col(0).At(0).String(); got != "-123456789012345678901234567890.12" {
		t.Errorf("a slice dropped the high word: %s", got)
	}
	back, err := ColumnFromData(c.Data())
	if err != nil || back.At(1).String() != c.At(1).String() || back.At(3).String() != "-0.01" {
		t.Errorf("through ColumnData: %v %s", err, back.At(1).String())
	}
	cp := NewColumnFor(DecimalField("amount", 38, 2), 0)
	cp.AppendColumn(c)
	if cp.At(1).String() != c.At(1).String() {
		t.Errorf("AppendColumn dropped the high word")
	}
}

// Without a KindDecimal case, Equal fell to its string branch, where every
// decimal has the same empty S — so every pair of decimals compared equal.
func TestDecimalsCompareByValueNotByEmptyString(t *testing.T) {
	if compareKey(Decimal(12345, 2), Decimal(999, 2)) {
		t.Fatal("123.45 and 9.99 are not equal")
	}
	// The same number written at two scales is one number.
	if !compareKey(Decimal(15, 1), Decimal(150, 2)) {
		t.Fatal("1.5 and 1.50 are the same number")
	}
}

// Handing a decimal to float arithmetic is the loss the type exists to
// prevent, and it would be invisible — the caller gets a plausible number.
func TestADecimalRefusesToBecomeAFloat(t *testing.T) {
	if _, ok := Decimal(12345, 2).AsFloat(); ok {
		t.Fatal("a decimal must not coerce to float64")
	}
}

// Hi made a Value a word longer; keeping the two bools side by side gives the
// word back. A Value is copied on every row of the row path, so its size is
// part of the budget the narrow decimals must not lose (docs/design/decimal38.md).
func TestAValueIsNoLargerThanBeforeWideDecimals(t *testing.T) {
	if got := unsafe.Sizeof(Value{}); got > 96 {
		t.Fatalf("frame.Value is %d bytes, was 96 before wide decimals", got)
	}
}
