package sqlserver

import (
	"testing"

	"github.com/xogtatech/artio-etl/internal/cdc"
)

func mustLSN(t *testing.T, s string) LSN {
	t.Helper()
	l, err := ParseLSN(s)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func TestLSNSerialiseAndParseRoundTrip(t *testing.T) {
	l := mustLSN(t, "0x00000025000001380003")
	if l.Payload() != "0x00000025000001380003" {
		t.Fatalf("payload %s", l.Payload())
	}
	if l.String() != "sqlserver:0x00000025000001380003" {
		t.Fatalf("string %s", l.String())
	}
	if _, err := ParseLSN("00000025000001380003"); err != nil {
		t.Errorf("a bare hex form is accepted: %v", err)
	}
	for _, bad := range []string{"", "0x12", "0xZZ0000250000013800 03", "16/B374D848"} {
		if _, err := ParseLSN(bad); cdc.CodeOf(err) != cdc.ErrBadOffset {
			t.Errorf("%q: %v", bad, err)
		}
	}
	// The engine's own parser reaches this driver through the registry.
	o, err := cdc.ParseOffset("sqlserver:0x00000025000001380003")
	if err != nil || o.(LSN) != l {
		t.Fatalf("registry parse: %v %v", o, err)
	}
}

func TestLSNCoversIsAtLeast(t *testing.T) {
	a := mustLSN(t, "0x00000025000001380003")
	b := mustLSN(t, "0x00000025000001380004")
	c := mustLSN(t, "0x00000026000000010000")
	if !b.Covers(a) || a.Covers(b) || !a.Covers(a) || !c.Covers(b) || b.Covers(c) {
		t.Fatal("Covers is not >=")
	}
	if a.Merge(c) != c || c.Merge(a) != c {
		t.Fatal("Merge is not max")
	}
	if a.Compare(b) >= 0 || b.Compare(a) <= 0 || a.Compare(a) != 0 {
		t.Fatal("Compare")
	}
}

func TestLSNIncrementDecrementCarry(t *testing.T) {
	a := mustLSN(t, "0x000000250000013800FF")
	if got := a.Increment().Payload(); got != "0x00000025000001380100" {
		t.Errorf("increment %s", got)
	}
	if got := a.Increment().Decrement(); got != a {
		t.Errorf("decrement %s", got)
	}
	z := LSN{}
	if got := z.Increment().Decrement(); got != z {
		t.Error("zero")
	}
	if got := z.Decrement(); got != z {
		t.Errorf("the zero LSN decrements to %s, not to itself", got.Payload())
	}
	max := mustLSN(t, "0xFFFFFFFFFFFFFFFFFFFF")
	if !max.Increment().IsZero() {
		t.Error("wraps to zero, as fn_cdc_increment_lsn would overflow; it is never reached")
	}
}

func TestLSNSequenceNeverDecreases(t *testing.T) {
	prev := int64(-1)
	for _, s := range []string{
		"0x00000000000000000000", "0x00000000000000000001", "0x000000000000000007FF", "0x00000000000000010000",
		"0x00000025000001380003", "0x00000025000001380004", "0x00000026000000010000", "0x03FFFFFF03FFFFFF0000",
	} {
		q := mustLSN(t, s).Sequence()
		if q < prev {
			t.Fatalf("%s: %d after %d", s, q, prev)
		}
		prev = q
	}
}

func TestDeltaIsANumberNotBytes(t *testing.T) {
	a := mustLSN(t, "0x00000025000001380003")
	b := mustLSN(t, "0x00000025000001380005")
	if Delta(a, b) != 2 || Delta(b, a) != 0 || Delta(a, a) != 0 {
		t.Fatalf("%d %d", Delta(a, b), Delta(b, a))
	}
	far := mustLSN(t, "0xFFFFFFFFFFFFFFFFFFFF")
	if Delta(LSN{}, far) <= 0 {
		t.Error("a distance beyond int64 clamps instead of overflowing")
	}
}
