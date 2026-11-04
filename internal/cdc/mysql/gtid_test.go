package mysql

import (
	"testing"

	"github.com/xogtatech/snook-etl/internal/cdc"
)

const (
	u1 = "3e11fa47-71ca-11e1-9e33-c80aa9429562"
	u2 = "b93f67c6-d7e1-11f1-9c92-067293669441"
)

func mustSet(t *testing.T, s string) *GTIDSet {
	t.Helper()
	g, err := ParseGTIDSet(s)
	if err != nil {
		t.Fatal(err)
	}
	return g
}

func TestGTIDSetParsesAndSerialisesCanonically(t *testing.T) {
	for in, want := range map[string]string{
		u1 + ":1-5":                             u1 + ":1-5",
		u1 + ":5:1-3:4":                         u1 + ":1-5",
		u1 + ":7:1-3":                           u1 + ":1-3:7",
		u1 + ":1-5:3-9":                         u1 + ":1-9",
		u1 + ":1-3,\n" + u2 + ":2":              u1 + ":1-3," + u2 + ":2",
		u2 + ":2," + u1 + ":1":                  u1 + ":1," + u2 + ":2",
		"  " + u1 + ":1-3,\n" + u1 + ":9-10 \n": u1 + ":1-3:9-10",
		"":                                      "none", "none": "none",
		"3E11FA47-71CA-11E1-9E33-C80AA9429562:1": u1 + ":1",
	} {
		g, err := ParseGTIDSet(in)
		if err != nil {
			t.Errorf("%q: %v", in, err)
			continue
		}
		if g.String() != want {
			t.Errorf("%q -> %q, want %q", in, g.String(), want)
		}
		again, err := ParseOffset(g.Payload())
		if err != nil || again.Payload() != g.Payload() {
			t.Errorf("%q does not round-trip: %v", g.Payload(), err)
		}
	}
	for _, bad := range []string{"nonsense", u1, u1 + ":0", u1 + ":5-3", u1 + ":x", "zz:1"} {
		if _, err := ParseGTIDSet(bad); cdc.CodeOf(err) != cdc.ErrBadOffset {
			t.Errorf("%q: %v", bad, err)
		}
	}
}

func TestGTIDSetCoversMergeAndCompare(t *testing.T) {
	a := mustSet(t, u1+":1-10")
	b := mustSet(t, u1+":1-5")
	c := mustSet(t, u1+":1-5:8-12,"+u2+":1")
	if !a.Covers(b) || b.Covers(a) {
		t.Error("1-10 covers 1-5, not the other way")
	}
	if !a.Covers(a) {
		t.Error("a set covers itself")
	}
	if a.Covers(c) || c.Covers(a) {
		t.Error("1-10 and 1-5:8-12,u2:1 are incomparable")
	}
	m := a.Merge(c).(*GTIDSet)
	if m.Payload() != u1+":1-12,"+u2+":1" {
		t.Errorf("merge %s", m.Payload())
	}
	if !m.Covers(a) || !m.Covers(c) {
		t.Error("a merge covers both")
	}
	if a.Compare(b) <= 0 || b.Compare(a) >= 0 || a.Compare(a) != 0 {
		t.Error("compare by containment")
	}
	// Inputs are untouched by a merge.
	if a.Payload() != u1+":1-10" {
		t.Errorf("merge mutated its receiver: %s", a.Payload())
	}
	if a.Sequence() != 10 || m.Sequence() != 13 {
		t.Errorf("sequence %d %d", a.Sequence(), m.Sequence())
	}
	if d := mustSet(t, u1+":1-10").Minus(b); d.Payload() != u1+":6-10" {
		t.Errorf("minus %s", d.Payload())
	}
	if !NewGTIDSet().Subset(b) || NewGTIDSet().Covers(b) {
		t.Error("the empty set is inside everything and covers only itself")
	}
}

func TestGTIDSetAddKeepsItCanonical(t *testing.T) {
	g := NewGTIDSet()
	for _, n := range []int64{1, 2, 3, 5, 4, 9, 7} {
		g.Add(u1, n)
	}
	if g.String() != u1+":1-5:7:9" {
		t.Errorf("%s", g)
	}
	if !g.Contains(u1, 4) || g.Contains(u1, 6) || g.Contains(u2, 1) {
		t.Error("contains")
	}
	h := g.Clone()
	h.Add(u1, 6)
	if g.Contains(u1, 6) || h.String() != u1+":1-5:6-7:9" && h.String() != u1+":1-7:9" {
		t.Errorf("clone shares state: %s / %s", g, h)
	}
}

func TestFilePositionOffsets(t *testing.T) {
	p, err := ParseOffset("file:mysql-bin.000003:157")
	if err != nil {
		t.Fatal(err)
	}
	fp := p.(FilePos)
	if fp.File != "mysql-bin.000003" || fp.Pos != 157 || fp.Payload() != "file:mysql-bin.000003:157" {
		t.Errorf("%+v", fp)
	}
	later := FilePos{"mysql-bin.000004", 4}
	if !later.Covers(fp) || fp.Covers(later) || fp.Merge(later) != later {
		t.Error("ordering by file then position")
	}
	if fp.Sequence() >= later.Sequence() {
		t.Error("sequence rises along the log")
	}
	for _, bad := range []string{"file:x", "file::5", "file:mysql-bin.000003:2"} {
		if _, err := ParseOffset(bad); cdc.CodeOf(err) != cdc.ErrBadOffset {
			t.Errorf("%q: %v", bad, err)
		}
	}
	// Through the registry, as the engine reads a watermark.
	o, ok, err := cdc.FromWatermark(cdc.WatermarkColumn("mysql"), u1+":1-3")
	if err != nil || !ok || o.Payload() != u1+":1-3" {
		t.Errorf("watermark: %v %v %v", o, ok, err)
	}
}
