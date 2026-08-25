package transforms

import (
	"testing"

	"github.com/xogtatech/etl-engine-go/internal/frame"
)

// The nested-type vertical slice: split produces a list, size reads one,
// element_at navigates one — the three shapes every other array function
// will follow.
func TestSplitProducesAList(t *testing.T) {
	got := apply(t, "split", frame.Str("a,b,c"), lit(","))
	if got.Kind != frame.KindList || got.ListLen() != 3 {
		t.Fatalf("split = len %d, want a 3-element list", got.ListLen())
	}
	if got.ListAt(0).S != "a" || got.ListAt(2).S != "c" {
		t.Errorf("elements = %q %q", got.ListAt(0).S, got.ListAt(2).S)
	}
	// Null propagation: null in, null out.
	if !apply(t, "split", frame.NullOf(frame.KindString), lit(",")).Null {
		t.Error("split of null should be null")
	}
}

func TestSizeCountsListElements(t *testing.T) {
	list := apply(t, "split", frame.Str("a,b,c"), lit(","))
	if got := apply(t, "size", list).I; got != 3 {
		t.Errorf("size = %d, want 3", got)
	}
	if got := apply(t, "cardinality", list).I; got != 3 {
		t.Errorf("cardinality = %d, want 3", got)
	}
	// A null list answers null rather than claiming zero elements.
	if !apply(t, "size", frame.NullOf(frame.KindList)).Null {
		t.Error("size of a null list should be null")
	}
}

func TestElementAtNavigatesOneBasedAndFromTheEnd(t *testing.T) {
	list := apply(t, "split", frame.Str("x,y,z"), lit(","))
	if got := apply(t, "element_at", list, lit(1)).S; got != "x" {
		t.Errorf("element_at(1) = %q, want x (1-based like Spark)", got)
	}
	if got := apply(t, "element_at", list, lit(-1)).S; got != "z" {
		t.Errorf("element_at(-1) = %q, want z (from the end)", got)
	}
	if !apply(t, "element_at", list, lit(9)).Null {
		t.Error("out-of-range element_at should answer null")
	}
}

// The value that travels through the row path keeps its contents: a list
// produced by one column's transform survives being appended to a frame.
func TestAListValueSurvivesTheRowPath(t *testing.T) {
	out := frame.New([]frame.Field{
		{Name: "tags", Kind: frame.KindList, Elem: &frame.Field{Kind: frame.KindString}},
	})
	got := apply(t, "split", frame.Str("a,b,c"), lit(","))
	if err := out.Append([]frame.Value{got}); err != nil {
		t.Fatal(err)
	}
	back := out.At(0, 0)
	if back.ListLen() != 3 || back.ListAt(1).S != "b" {
		t.Errorf("list through the row path = len %d elem1 %q",
			back.ListLen(), back.ListAt(1).S)
	}
}
