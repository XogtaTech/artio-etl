package sources

import (
	"testing"

	"github.com/xogtatech/snook-etl/internal/frame"
)

// A text column declared decimal reads as the number it says, at the scale
// the schema promised.
//
// It read as null. parseInto had a case for every kind the engine had when it
// was written and none for decimal, which was added later, so a money column
// over a text source fell past every case to the null at the bottom. Found by
// running a pipeline against a real catalog and reading the parquet back: the
// counts were right and the sums were empty.
//
// Null is the worst of the three possible answers. Refusing would stop the
// run; reading it approximately, as the engine did before decimals existed,
// would at least be a number. An empty money column is a total nobody
// questions until they reconcile.
func TestATextColumnDeclaredDecimalReadsAsThatDecimal(t *testing.T) {
	for _, c := range []struct {
		text  string
		scale int32
		want  string
	}{
		{"45298.50", 2, "45298.50"},
		{"1.5", 2, "1.50"},
		{"  12.34  ", 2, "12.34"},
		{"-7.05", 2, "-7.05"},
		{"1000", 2, "1000.00"},
		{"0.001", 3, "0.001"},
	} {
		got := parseIntoField(c.text, frame.DecimalField("amount", 18, c.scale))
		if got.Null {
			t.Errorf("%q at scale %d read as null", c.text, c.scale)
			continue
		}
		if got.Kind != frame.KindDecimal {
			t.Errorf("%q read as %v, want a decimal", c.text, got.Kind)
			continue
		}
		if got.String() != c.want {
			t.Errorf("%q at scale %d = %s, want %s", c.text, c.scale, got.String(), c.want)
		}
	}
}

// What is not a number is still null, as it is for every other kind here —
// the convention in this file is that a value the driver cannot mean is
// absent rather than fatal.
func TestTextThatIsNotANumberIsStillNull(t *testing.T) {
	for _, s := range []string{"", "n/a", "twelve", "1.2.3"} {
		if got := parseIntoField(s, frame.DecimalField("amount", 18, 2)); !got.Null {
			t.Errorf("%q read as %s, want null", s, got.String())
		}
	}
}

// And the kinds that already worked still do: this is a case added beside
// them, not a rewrite of them.
func TestTheOtherKindsAreUnchanged(t *testing.T) {
	if got := parseInto("42", frame.KindInt); got.Null || got.I != 42 {
		t.Errorf("int = %+v", got)
	}
	if got := parseInto("1.5", frame.KindFloat); got.Null || got.F != 1.5 {
		t.Errorf("float = %+v", got)
	}
	if got := parseInto("2026-09-09", frame.KindDate); got.Null {
		t.Error("date read as null")
	}
	if got := parseInto("nonsense", frame.KindInt); !got.Null {
		t.Errorf("nonsense int = %+v, want null", got)
	}
}
