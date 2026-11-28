package oracle

import (
	"testing"

	"github.com/xogtatech/artio-etl/internal/cdc"
)

func TestSCNPayloadAndParse(t *testing.T) {
	for _, tc := range []struct {
		s    SCN
		want string
	}{
		{SCN{Commit: 2149537}, "2149537"},
		{SCN{Commit: 2149537, Floor: 2149000}, "2149537@2149000"},
		{mk(2149537, 2149537), "2149537"}, // a floor that says nothing is dropped
		{mk(2149537, 2150000), "2149537"},
		{mk(2149537, 0), "2149537"},
	} {
		if got := tc.s.Payload(); got != tc.want {
			t.Errorf("%+v payload = %q, want %q", tc.s, got, tc.want)
		}
		back, err := ParseSCN(tc.want)
		if err != nil || back.Payload() != tc.want {
			t.Errorf("round trip %q: %v %v", tc.want, back, err)
		}
	}
	if got := cdc.Format(SCN{Commit: 42}); got != "oracle:42" {
		t.Errorf("format = %q", got)
	}
	o, err := cdc.ParseOffset("oracle:2149537@2149000")
	if err != nil {
		t.Fatal(err)
	}
	if s := o.(SCN); s.Commit != 2149537 || s.Floor != 2149000 || s.From() != 2149000 {
		t.Errorf("%+v", s)
	}
	for _, bad := range []string{"", "0", "-1", "abc", "1@x", "1@", "0x10", "1.5", "99999999999999999999999"} {
		if _, err := ParseSCN(bad); cdc.CodeOf(err) != cdc.ErrBadOffset {
			t.Errorf("%q: %v", bad, err)
		}
	}
}

func TestSCNOrderCoversMerge(t *testing.T) {
	a, b := SCN{Commit: 10}, SCN{Commit: 20, Floor: 5}
	if a.Compare(b) >= 0 || b.Compare(a) <= 0 || a.Compare(a) != 0 {
		t.Error("compare")
	}
	if !b.Covers(a) || a.Covers(b) || !a.Covers(a) {
		t.Error("covers is >=")
	}
	// An offset covers another at the same commit whatever the floors.
	if !(SCN{Commit: 10, Floor: 3}).Covers(SCN{Commit: 10}) {
		t.Error("floor must not matter to covers")
	}
	if m := a.Merge(b); m.(SCN) != b {
		t.Errorf("merge = %v", m)
	}
	if m := (SCN{Commit: 10, Floor: 8}).Merge(SCN{Commit: 10, Floor: 3}); m.(SCN).Floor != 3 {
		t.Errorf("a tie keeps the lower floor: %v", m)
	}
	if b.Sequence() != 20 || cdc.UnitOf(b) != "scn" {
		t.Error("sequence or unit")
	}
	if (SCN{Commit: 100, Floor: 30}).From() != 30 || (SCN{Commit: 100}).From() != 100 {
		t.Error("from")
	}
}

func TestStartOffset(t *testing.T) {
	d := driver{}
	o, err := d.StartOffset(cdc.Options{cdc.OptStartLSN: "2149537"})
	if err != nil || o.(SCN).Commit != 2149537 {
		t.Fatalf("%v %v", o, err)
	}
	if o, err := d.StartOffset(cdc.Options{}); o != nil || err != nil {
		t.Fatalf("%v %v", o, err)
	}
	if _, err := d.StartOffset(cdc.Options{cdc.OptStartLSN: "nope"}); cdc.CodeOf(err) != cdc.ErrBadOffset {
		t.Fatal(err)
	}
}

func TestDistanceAndHeadNeverNegative(t *testing.T) {
	c := &conn{}
	if d := c.Distance(SCN{Commit: 10}, SCN{Commit: 25}); d != 15 {
		t.Errorf("distance = %d", d)
	}
	if d := c.Distance(SCN{Commit: 25}, SCN{Commit: 10}); d != 0 {
		t.Errorf("backwards = %d", d)
	}
	if d := c.Distance(SCN{Commit: 10, Floor: 2}, SCN{Commit: 10}); d != 0 {
		t.Errorf("equal commit = %d: zero exactly when equal", d)
	}
}
