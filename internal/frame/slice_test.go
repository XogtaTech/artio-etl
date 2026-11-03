package frame

import (
	"strconv"
	"testing"
)

// A slice is the same rows, read through a window, and appending to it must
// not write into the frame it came from.
func TestSliceIsAWindowThatDoesNotAlias(t *testing.T) {
	fields, cols := gatherSources(1000)
	f := &Frame{Fields: fields, cols: cols}
	for _, bounds := range [][2]int{{0, 1000}, {0, 64}, {37, 701}, {640, 640}, {999, 1000}, {64, 128}} {
		lo, hi := bounds[0], bounds[1]
		s := f.Slice(lo, hi)
		if s.NumRows() != hi-lo || !s.Consistent() {
			t.Fatalf("slice [%d,%d) has %d rows, consistent=%v", lo, hi, s.NumRows(), s.Consistent())
		}
		for r := 0; r < s.NumRows(); r++ {
			for c := range fields {
				a, b := s.At(r, c), f.At(lo+r, c)
				if a.Null != b.Null || a.Kind != b.Kind || (!a.Null && a.String() != b.String()) {
					t.Fatalf("slice [%d,%d) row %d col %d is %s (null=%v), want %s (null=%v)",
						lo, hi, r, c, a, a.Null, b, b.Null)
				}
			}
		}
	}
	// Appending to a slice allocates rather than overwriting the parent.
	s := f.Slice(10, 20)
	before := f.At(20, 0)
	s.Col(0).Append(Int(-999))
	s.Col(0).AppendNull()
	if got := f.At(20, 0); got.Null != before.Null || got.I != before.I {
		t.Fatalf("appending to a slice changed the parent's row 20: %v -> %v", before, got)
	}
	if f.At(21, 0).Null {
		t.Fatal("appending a null to a slice marked the parent's row 21 null")
	}
}

func TestSliceOfAWidenedColumnCopies(t *testing.T) {
	f := New([]Field{{Name: "w", Kind: KindInt}})
	for i := 0; i < 100; i++ {
		if i%7 == 3 {
			f.Col(0).Append(Str("s" + strconv.Itoa(i)))
		} else {
			f.Col(0).Append(Int(int64(i)))
		}
	}
	s := f.Slice(5, 50)
	for r := 0; r < 45; r++ {
		if s.At(r, 0).String() != f.At(5+r, 0).String() {
			t.Fatalf("row %d: %s, want %s", r, s.At(r, 0), f.At(5+r, 0))
		}
	}
}
