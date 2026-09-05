package targets

import (
	"fmt"
	"testing"

	"github.com/xogtatech/snook-etl/internal/frame"
)

// A frame of seven rows written in batches of three comes out as three
// records of 3, 3 and 1 rows, in order, with the values of the frame.
func TestFrameBatchesWalkTheFrameInOrder(t *testing.T) {
	f := frame.NewSized([]frame.Field{
		{Name: "id", Kind: frame.KindInt},
		{Name: "name", Kind: frame.KindString},
	}, 7)
	for i := 0; i < 7; i++ {
		if err := f.Append([]frame.Value{frame.Int(int64(i)), frame.Str(fmt.Sprintf("r%d", i))}); err != nil {
			t.Fatal(err)
		}
	}
	rdr := newFrameBatches(f, 3)
	defer rdr.Release()
	var sizes []int
	next := int64(0)
	for rdr.Next() {
		rec := rdr.RecordBatch()
		sizes = append(sizes, int(rec.NumRows()))
		ids := rec.Column(0).(interface{ Value(int) int64 })
		names := rec.Column(1).(interface{ Value(int) string })
		for r := 0; r < int(rec.NumRows()); r++ {
			if ids.Value(r) != next || names.Value(r) != fmt.Sprintf("r%d", next) {
				t.Fatalf("row %d: got %d %q", next, ids.Value(r), names.Value(r))
			}
			next++
		}
	}
	if err := rdr.Err(); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(sizes) != "[3 3 1]" || next != 7 {
		t.Fatalf("batches %v, rows %d", sizes, next)
	}
}

// An empty frame yields no batch and no error.
func TestFrameBatchesOfNothing(t *testing.T) {
	f := frame.New([]frame.Field{{Name: "id", Kind: frame.KindInt}})
	rdr := newFrameBatches(f, 3)
	defer rdr.Release()
	if rdr.Next() || rdr.Err() != nil {
		t.Fatal("an empty frame has no batch")
	}
}
