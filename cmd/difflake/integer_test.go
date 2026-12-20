package main

import "testing"

// A cell bound for an int column that does not fit int32 is an error, not a
// wrapped number.
func TestInteger32RefusesOutOfRange(t *testing.T) {
	if n, err := integer32("2147483647"); err != nil || n != 2147483647 {
		t.Fatalf("integer32(MaxInt32) = %d, %v", n, err)
	}
	if n, err := integer32("4294967297"); err == nil {
		t.Fatalf("integer32(2^32+1) = %d, nil; want an error", n)
	}
}
