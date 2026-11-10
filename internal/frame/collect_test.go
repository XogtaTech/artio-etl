package frame

import (
	"reflect"
	"testing"
)

// Collect fills flat columns in parallel at batch offsets; the result must be
// the cells and nulls the appending path produces, including nulls that start
// mid-word and batches that are not word multiples.
func TestCollectParallelFillMatchesAppend(t *testing.T) {
	fields := []Field{{Name: "i", Kind: KindInt}, {Name: "s", Kind: KindString}, {Name: "f", Kind: KindFloat}}
	var batches []*Frame
	var want = New(fields)
	row := 0
	for b := 0; b < 9; b++ {
		fr := New(fields)
		for k := 0; k < 9000+b*37; k++ {
			var r []Value
			if row%7 == 3 {
				r = []Value{NullOf(KindInt), Str("x"), Float(1.5)}
			} else if row%11 == 0 {
				r = []Value{Int(int64(row)), NullOf(KindString), NullOf(KindFloat)}
			} else {
				r = []Value{Int(int64(row)), Str("v" + string(rune('a'+row%26))), Float(float64(row) / 3)}
			}
			if err := fr.Append(r); err != nil {
				t.Fatal(err)
			}
			if err := want.Append(r); err != nil {
				t.Fatal(err)
			}
			row++
		}
		batches = append(batches, fr)
	}
	got, err := Collect(func(yield func(*Frame, error) bool) {
		for _, b := range batches {
			if !yield(b, nil) {
				return
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	if got.NumRows() != want.NumRows() {
		t.Fatalf("rows %d, want %d", got.NumRows(), want.NumRows())
	}
	for r := 0; r < want.NumRows(); r++ {
		if !reflect.DeepEqual(got.Row(r), want.Row(r)) {
			t.Fatalf("row %d: %v, want %v", r, got.Row(r), want.Row(r))
		}
	}
}
