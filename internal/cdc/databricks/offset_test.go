package databricks

import (
	"testing"

	"github.com/xogtatech/snook-etl/internal/cdc"
)

func TestOffsetRoundTrip(t *testing.T) {
	o, err := cdc.ParseOffset("databricks:42")
	if err != nil {
		t.Fatal(err)
	}
	if o != Version(42) || cdc.Format(o) != "databricks:42" || cdc.UnitOf(o) != "versions" {
		t.Fatalf("%v %q %q", o, cdc.Format(o), cdc.UnitOf(o))
	}
	if z, err := cdc.ParseOffset("databricks:0"); err != nil || z != Version(0) {
		t.Fatalf("version 0 is a real position: %v %v", z, err)
	}
}

func TestOffsetRefusals(t *testing.T) {
	for _, bad := range []string{"databricks:-1", "databricks:abc", "databricks:1.5", "databricks:0x10"} {
		if _, err := cdc.ParseOffset(bad); cdc.CodeOf(err) != cdc.ErrBadOffset {
			t.Errorf("%s: %v", bad, err)
		}
	}
}

func TestOffsetOrder(t *testing.T) {
	a, b := Version(3), Version(9)
	if a.Compare(b) >= 0 || b.Compare(a) <= 0 || a.Compare(a) != 0 {
		t.Fatal("compare")
	}
	if !b.Covers(a) || a.Covers(b) || !a.Covers(a) {
		t.Fatal("covers is >=")
	}
	if a.Merge(b) != b || b.Merge(a) != b {
		t.Fatal("merge is the larger")
	}
	if b.Sequence() != 9 {
		t.Fatal("sequence")
	}
}
