package kafka

import (
	"strings"
	"testing"

	"github.com/xogtatech/artio-etl/internal/cdc"
)

func vec(kv ...int64) Vec {
	m := map[int32]int64{}
	for i := 0; i+1 < len(kv); i += 2 {
		m[int32(kv[i])] = kv[i+1]
	}
	return NewVec(m)
}

func TestVecSerialisesAsThePerPartitionArray(t *testing.T) {
	v := vec(2, 1204, 0, 1200, 1, 1187)
	const want = `[{"partition":0,"last":1200},{"partition":1,"last":1187},{"partition":2,"last":1204}]`
	if v.Payload() != want {
		t.Fatalf("payload %s", v.Payload())
	}
	if cdc.Format(v) != "kafka:"+want {
		t.Errorf("format %s", cdc.Format(v))
	}
	got, err := cdc.ParseOffset(cdc.Format(v))
	if err != nil {
		t.Fatal(err)
	}
	if got.Payload() != want {
		t.Errorf("round trip %s", got.Payload())
	}
	// The estate's existing watermark written by artio-extract also reads.
	ext, err := ParseVec(`[{"partition":0,"first":0,"last":100},{"partition":1,"first":5,"last":90}]`)
	if err != nil || ext.Payload() != `[{"partition":0,"last":100},{"partition":1,"last":90}]` {
		t.Errorf("extract watermark: %v %v", ext, err)
	}
	for _, bad := range []string{``, `{}`, `[{"partition":0}]x`, `[{"partition":-1,"last":1}]`, `[{"partition":0,"last":1},{"partition":0,"last":2}]`, `[{"partition":0,"last":1,"x":1}]`} {
		if _, err := ParseVec(bad); err == nil {
			t.Errorf("%q parsed", bad)
		} else if !strings.Contains(err.Error(), cdc.ErrBadOffset) {
			t.Errorf("%q: %v", bad, err)
		}
	}
}

func TestVecCoversMergeCompare(t *testing.T) {
	a := vec(0, 10, 1, 20, 2, 30)
	b := vec(0, 10, 1, 25, 2, 30)
	c := vec(0, 12, 1, 18)
	if !b.Covers(a) || a.Covers(b) {
		t.Error("b leads a in partition 1")
	}
	if !a.Covers(a) {
		t.Error("an offset covers itself")
	}
	if a.Covers(c) || c.Covers(a) {
		t.Error("a and c each lead somewhere: neither covers")
	}
	// A partition one side does not name reads as 0.
	if !a.Covers(vec(0, 5)) || vec(0, 5).Covers(a) {
		t.Error("missing partitions read as 0")
	}
	if !a.Covers(vec(7, 0)) {
		t.Error("a partition at 0 is covered by absence")
	}
	m := a.Merge(c).(Vec)
	if m.Payload() != vec(0, 12, 1, 20, 2, 30).Payload() {
		t.Errorf("merge %s", m.Payload())
	}
	if !m.Covers(a) || !m.Covers(c) {
		t.Error("the merge covers both")
	}
	if m2 := c.Merge(a).(Vec); m2.Payload() != m.Payload() {
		t.Error("merge is commutative")
	}
	if vec(0, 1, 5, 9).Merge(vec(1, 2)).(Vec).Payload() != vec(0, 1, 1, 2, 5, 9).Payload() {
		t.Error("merge unions partitions")
	}
	if a.Compare(a) != 0 || b.Compare(a) <= 0 || a.Compare(b) >= 0 {
		t.Error("compare on comparable offsets")
	}
	// Merge does not touch its operands.
	if a.Payload() != vec(0, 10, 1, 20, 2, 30).Payload() {
		t.Error("merge modified its receiver")
	}
	if d := distance(a, vec(0, 15, 1, 20, 2, 29, 3, 4)); d != 5+4 {
		t.Errorf("distance %d", d)
	}
}
