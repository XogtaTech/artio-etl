package sources

import (
	"fmt"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// The column-at-a-time reader and the cell-at-a-time one produce the same
// cells, for every type the fast path claims and with nulls among them.
//
// This is the only thing that makes the fast path safe to take: it is an
// optimisation of valueFromArrow, so the test compares against
// valueFromArrow rather than against a hand-written expectation, and a type
// whose two paths ever disagree fails here rather than in a table.
func TestTheBulkReaderAgreesWithTheCellReader(t *testing.T) {
	pool := memory.NewGoAllocator()
	cases := []struct {
		name  string
		build func() arrow.Array
		want  frame.Field
	}{
		{"int64", func() arrow.Array {
			b := array.NewInt64Builder(pool)
			b.AppendValues([]int64{1, -2, 0, 9223372036854775807}, []bool{true, true, false, true})
			return b.NewArray()
		}, frame.Field{Name: "a", Kind: frame.KindInt}},
		{"int32", func() arrow.Array {
			b := array.NewInt32Builder(pool)
			b.AppendValues([]int32{7, -7, 0}, []bool{true, true, false})
			return b.NewArray()
		}, frame.Field{Name: "a", Kind: frame.KindInt}},
		{"float64", func() arrow.Array {
			b := array.NewFloat64Builder(pool)
			b.AppendValues([]float64{1.5, -0.25, 0}, []bool{true, true, false})
			return b.NewArray()
		}, frame.Field{Name: "a", Kind: frame.KindFloat}},
		{"float32", func() arrow.Array {
			b := array.NewFloat32Builder(pool)
			b.AppendValues([]float32{1.5, -0.25, 0}, []bool{true, true, false})
			return b.NewArray()
		}, frame.Field{Name: "a", Kind: frame.KindFloat}},
		{"bool", func() arrow.Array {
			b := array.NewBooleanBuilder(pool)
			b.AppendValues([]bool{true, false, true}, []bool{true, true, false})
			return b.NewArray()
		}, frame.Field{Name: "a", Kind: frame.KindBool}},
		{"string", func() arrow.Array {
			b := array.NewStringBuilder(pool)
			b.AppendValues([]string{"a", "", "z"}, []bool{true, true, false})
			return b.NewArray()
		}, frame.Field{Name: "a", Kind: frame.KindString}},
		{"date32", func() arrow.Array {
			b := array.NewDate32Builder(pool)
			// The epoch, a day after it, and a day before it: the negative
			// side is where a multiplication and a time.Time can part company.
			b.AppendValues([]arrow.Date32{0, 1, -1, 20000}, []bool{true, true, true, false})
			return b.NewArray()
		}, frame.Field{Name: "a", Kind: frame.KindDate}},
		{"timestamp_us", func() arrow.Array {
			b := array.NewTimestampBuilder(pool, &arrow.TimestampType{Unit: arrow.Microsecond})
			b.AppendValues([]arrow.Timestamp{0, 1_000_000, -1_000_000}, []bool{true, true, true})
			return b.NewArray()
		}, frame.Field{Name: "a", Kind: frame.KindTimestamp}},
		{"timestamp_ms", func() arrow.Array {
			b := array.NewTimestampBuilder(pool, &arrow.TimestampType{Unit: arrow.Millisecond})
			b.AppendValues([]arrow.Timestamp{0, 1_500, -1_500}, []bool{true, true, true})
			return b.NewArray()
		}, frame.Field{Name: "a", Kind: frame.KindTimestamp}},
		{"timestamp_s", func() arrow.Array {
			b := array.NewTimestampBuilder(pool, &arrow.TimestampType{Unit: arrow.Second})
			b.AppendValues([]arrow.Timestamp{0, 60, -60}, []bool{true, true, false})
			return b.NewArray()
		}, frame.Field{Name: "a", Kind: frame.KindTimestamp}},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			col := c.build()
			defer col.Release()

			bulk := frame.NewColumnFor(c.want, col.Len())
			if !bulkFromArrow(bulk, col, c.want) {
				t.Fatalf("%s: the bulk path declined a type it claims", c.name)
			}
			cell := frame.NewColumnFor(c.want, col.Len())
			for r := 0; r < col.Len(); r++ {
				cell.Append(valueFromArrow(col, r, c.want))
			}
			if bulk.Len() != cell.Len() {
				t.Fatalf("%s: bulk %d cells, cell-at-a-time %d", c.name, bulk.Len(), cell.Len())
			}
			for r := 0; r < cell.Len(); r++ {
				if bulk.IsNull(r) != cell.IsNull(r) {
					t.Fatalf("%s: row %d null %v, want %v", c.name, r, bulk.IsNull(r), cell.IsNull(r))
				}
				if bulk.IsNull(r) {
					continue
				}
				if got, want := fmt.Sprint(bulk.At(r)), fmt.Sprint(cell.At(r)); got != want {
					t.Fatalf("%s: row %d is %s, want %s", c.name, r, got, want)
				}
			}
		})
	}
}

// A declared type that disagrees with the file's keeps the cell path, which is
// what converts between them. Taking the fast path there would land the file's
// type and call it the declared one.
func TestTheBulkReaderDeclinesWhatItCannotConvert(t *testing.T) {
	pool := memory.NewGoAllocator()
	b := array.NewInt64Builder(pool)
	b.AppendValues([]int64{1, 2}, nil)
	col := b.NewArray()
	defer col.Release()

	for _, want := range []frame.Field{
		{Name: "a", Kind: frame.KindString},
		{Name: "a", Kind: frame.KindFloat},
		{Name: "a", Kind: frame.KindTimestamp},
	} {
		dst := frame.NewColumnFor(want, 2)
		if bulkFromArrow(dst, col, want) {
			t.Fatalf("an int64 column was taken in bulk as %v", want.Kind)
		}
		if dst.Len() != 0 {
			t.Fatalf("a declined column was left with %d cells", dst.Len())
		}
	}
}

// Nanoseconds keep the cell path: dividing to microseconds does not truncate
// the way a time.Time does before the epoch.
func TestNanosecondTimestampsKeepTheCellPath(t *testing.T) {
	pool := memory.NewGoAllocator()
	b := array.NewTimestampBuilder(pool, &arrow.TimestampType{Unit: arrow.Nanosecond})
	b.AppendValues([]arrow.Timestamp{-1_500, 1_500}, nil)
	col := b.NewArray()
	defer col.Release()

	want := frame.Field{Name: "a", Kind: frame.KindTimestamp}
	if bulkFromArrow(frame.NewColumnFor(want, 2), col, want) {
		t.Fatal("nanosecond timestamps were taken in bulk")
	}
}
