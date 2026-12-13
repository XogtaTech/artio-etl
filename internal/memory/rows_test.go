package memory

import (
	"errors"
	"strings"
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
)

func stream(frames ...*frame.Frame) frame.Stream {
	return func(yield func(*frame.Frame, error) bool) {
		for _, f := range frames {
			if !yield(f, nil) {
				return
			}
		}
	}
}

func textBatch(t *testing.T, sizes ...int) *frame.Frame {
	t.Helper()
	f := frame.New([]frame.Field{{Name: "id", Kind: frame.KindInt}, {Name: "body", Kind: frame.KindString}})
	for i, n := range sizes {
		if err := f.Append([]frame.Value{frame.Int(int64(i)), frame.Str(strings.Repeat("x", n))}); err != nil {
			t.Fatal(err)
		}
	}
	return f
}

func drain(s frame.Stream) (rows int, err error) {
	for b, e := range s {
		if e != nil {
			return rows, e
		}
		rows += b.NumRows()
	}
	return rows, nil
}

// A row that does not fit the budget is refused where it is read, naming the
// shape and the row; the rows before it were delivered.
func TestARowLargerThanTheBudgetIsRefusedWhereItIsRead(t *testing.T) {
	b := Budget{Allocated: 64 << 10, Policy: Refuse}
	s := b.RefuseOversizeRows(stream(textBatch(t, 10, 10), textBatch(t, 10, 100<<10, 10)), "block raw")
	rows, err := drain(s)
	var ex *Exceeded
	if !errors.As(err, &ex) {
		t.Fatalf("err = %v, want a budget refusal", err)
	}
	if ex.Shape != ShapeOversizeRow || ex.Held <= b.Allocated {
		t.Fatalf("refusal = %+v", ex)
	}
	if !strings.Contains(err.Error(), "block raw (row 4 read)") || !strings.Contains(err.Error(), "MEMORY_BUDGET_EXCEEDED") {
		t.Fatalf("message = %q", err)
	}
	if rows != 2 {
		t.Fatalf("delivered %d rows before the refusal, want the first batch's 2", rows)
	}
}

// A batch heavier than the budget whose rows each fit it passes: the batch
// is not the unit nothing can divide, the row is.
func TestABatchOverTheBudgetOfRowsThatFitPasses(t *testing.T) {
	b := Budget{Allocated: 64 << 10, Policy: Refuse}
	sizes := make([]int, 100)
	for i := range sizes {
		sizes[i] = 2 << 10
	}
	f := textBatch(t, sizes...)
	if f.Bytes() <= b.Allocated {
		t.Fatalf("fixture batch is %d bytes, not over the budget", f.Bytes())
	}
	if rows, err := drain(b.RefuseOversizeRows(stream(f), "block raw")); err != nil || rows != 100 {
		t.Fatalf("rows=%d err=%v", rows, err)
	}
}

// The permit policy and an undeclared budget read the row as before.
func TestNoBudgetOrPermitReadsAnOversizedRow(t *testing.T) {
	for _, b := range []Budget{{}, {Allocated: 1 << 10, Policy: Permit}} {
		if rows, err := drain(b.RefuseOversizeRows(stream(textBatch(t, 10<<10)), "block raw")); err != nil || rows != 1 {
			t.Fatalf("%v: rows=%d err=%v", b, rows, err)
		}
	}
}

// A nested cell is measured through its elements.
func TestLargestRowCountsAListCellsElements(t *testing.T) {
	elem := frame.Field{Kind: frame.KindString}
	fields := []frame.Field{{Name: "tags", Kind: frame.KindList, Elem: &elem}}
	col := frame.NewColumnFor(fields[0], 2)
	col.AppendList([]frame.Value{frame.Str("a")})
	col.AppendList([]frame.Value{frame.Str(strings.Repeat("y", 50<<10)), frame.Str(strings.Repeat("z", 50<<10))})
	f := frame.NewFromColumns(fields, []*frame.Column{col})
	row, n := LargestRow(f)
	if row != 1 || n < 100<<10 {
		t.Fatalf("LargestRow = %d, %d; want row 1 over 100KiB", row, n)
	}
}
