package main

import "testing"

// A literal with more fractional digits than any decimal holds is not read as
// a decimal; its scale is never narrowed to int32 unchecked.
func TestDecimalScaleRefusesPastMaxPrecision(t *testing.T) {
	if s, ok := decimalScale("0.5"); !ok || s != 1 {
		t.Fatalf("decimalScale(0.5) = %d, %v", s, ok)
	}
	long := "0."
	for i := 0; i < 39; i++ {
		long += "1"
	}
	if s, ok := decimalScale(long); ok {
		t.Fatalf("decimalScale(39 fractional digits) = %d, true; want false", s)
	}
}
