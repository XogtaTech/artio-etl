package frame

import "testing"

// A decimal is an unscaled integer and a scale, and the scale is part of the
// type rather than decoration on it. Every place that rebuilds a field has to
// carry it: dropped, the column is built at scale zero and renders the
// unscaled integer, so a total of 1000.00 reads as 100000 — not a rounding
// error but a hundredfold one. That escaped into a real run before this test
// existed.
func TestAColumnKeepsItsScale(t *testing.T) {
	f := Field{Name: "amount", Kind: KindDecimal, Precision: 11, Scale: 2}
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
	// A decimal wider than an int64 carries is refused, not rounded.
	if _, _, _, err := TypeFromContract("decimal(38,4)"); err == nil {
		t.Error("decimal(38,4) must be refused")
	}
	// A bare decimal has no scale to choose, and choosing one silently is how
	// pennies become tenths.
	if _, _, _, err := TypeFromContract("numeric"); err == nil {
		t.Error("a bare numeric must be refused")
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
