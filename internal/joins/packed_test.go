package joins

import (
	"fmt"
	"testing"
)

// The packed join is a specialisation of the generic one, so the generic one
// over rendered keys is its specification: same rows, same order, same nulls,
// for every type it handles, serial and parallel.
func TestPackedJoinMatchesRenderedKeys(t *testing.T) {
	l, r := bigSides(parallelThreshold * 3)
	lIdx, rIdx := []int{l.Index("key")}, []int{r.Index("key")}
	for _, typ := range []Type{Inner, Left, Full, Semi, Anti} {
		spec := Spec{Type: typ, LeftKeys: []string{"key"}, RightKeys: []string{"key"}}
		want, err := joinOn(l, r, bindString, bindString, lIdx, rIdx, spec, 1)
		if err != nil {
			t.Fatal(err)
		}
		for _, w := range []int{1, 4, 12} {
			got, err := joinPacked(l, r, lIdx, rIdx, spec, w)
			if err != nil {
				t.Fatal(err)
			}
			sameFrame(t, got.Frame, want.Frame, fmt.Sprintf("%s packed vs rendered, %d workers", typ, w))
		}
	}
}

// Build rows beyond one morsel and keys that collide in the table: the
// parallel scatter has to keep row order inside a partition or chains come
// out in the wrong order.
func TestPackedBuildKeepsRowOrderAcrossMorsels(t *testing.T) {
	n := morselRows*2 + 7
	l, r := bigSides(2000)
	_ = l
	// A right side of n rows with 100 distinct keys: every key chains ~1300
	// rows across three morsels.
	big := r.CloneEmpty(n)
	for i := 0; i < n; i++ {
		big.Col(0).Append(r.Col(0).At(i % 50))
		big.Col(1).Append(r.Col(1).At(i))
	}
	_ = big
	left := l.CloneEmpty(50)
	for i := 0; i < 50; i++ {
		left.Col(0).Append(l.Col(0).At(i))
		left.Col(1).Append(r.Col(0).At(i))
	}
	lIdx, rIdx := []int{1}, []int{0}
	spec := Spec{Type: Inner, LeftKeys: []string{"key"}, RightKeys: []string{"key"}}
	want, err := joinOn(left, big, bindString, bindString, lIdx, rIdx, spec, 1)
	if err != nil {
		t.Fatal(err)
	}
	got, err := joinPacked(left, big, lIdx, rIdx, spec, 8)
	if err != nil {
		t.Fatal(err)
	}
	sameFrame(t, got.Frame, want.Frame, "fan-out across build morsels")
}
