package targets

import (
	"os"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/parquet/file"

	"github.com/xogtatech/etl-engine-go/internal/frame"
)

func fixture(t *testing.T, rows int) *frame.Frame {
	t.Helper()
	f := frame.NewSized([]frame.Field{
		{Name: "id", Kind: frame.KindInt},
		{Name: "name", Kind: frame.KindString},
		{Name: "score", Kind: frame.KindFloat},
		{Name: "ok", Kind: frame.KindBool},
		{Name: "at", Kind: frame.KindTimestamp},
	}, rows)
	for i := 0; i < rows; i++ {
		row := []frame.Value{
			frame.Int(int64(i)),
			frame.Str("name-with,comma-and\"quote"),
			frame.Float(float64(i) / 3),
			frame.Bool(i%2 == 0),
			frame.Time(time.Date(2026, 8, 18, 9, 0, 0, 0, time.UTC)),
		}
		// Every seventh row carries a null, which is the thing CSV and JSONL
		// disagree about and therefore the thing worth batching across.
		if i%7 == 0 {
			row[1] = frame.NullOf(frame.KindString)
			row[2] = frame.NullOf(frame.KindFloat)
		}
		if err := f.Append(row); err != nil {
			t.Fatal(err)
		}
	}
	return f
}

func read(t *testing.T, w *Written) []byte {
	t.Helper()
	if len(w.Files) != 1 {
		t.Fatalf("wrote %d files, want 1", len(w.Files))
	}
	b, err := os.ReadFile(w.Files[0])
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// How many round trips a source made is not a property of the data, so it must
// not be a property of the file. For the text formats that means the bytes are
// identical however the rows arrive.
func TestBatchingDoesNotChangeTheTextFormats(t *testing.T) {
	const rows = 5_000
	f := fixture(t, rows)

	for _, format := range []string{"csv", "jsonl"} {
		whole, err := Write(f, "t.whole", "overwrite",
			Options{Warehouse: t.TempDir(), Format: format})
		if err != nil {
			t.Fatal(err)
		}
		want := read(t, whole)

		for _, batch := range []int{1, 13, 997, rows * 2} {
			got, err := WriteStream(frame.Batches(f, batch), f.Fields, "t.batched", "overwrite",
				Options{Warehouse: t.TempDir(), Format: format})
			if err != nil {
				t.Fatalf("%s in %d-row batches: %v", format, batch, err)
			}
			if got.RowCount != rows {
				t.Errorf("%s in %d-row batches reported %d rows, want %d",
					format, batch, got.RowCount, rows)
			}
			if b := read(t, got); string(b) != string(want) {
				t.Errorf("%s in %d-row batches wrote %d bytes against %d for one batch",
					format, batch, len(b), len(want))
			}
		}
	}
}

// Parquet cannot be compared byte for byte, because a batch becomes a row group
// and the grouping is visible in the file. What must hold is that every row
// arrives and the file is a real one.
func TestParquetStreamsAsRowGroups(t *testing.T) {
	const rows = 5_000
	f := fixture(t, rows)

	for _, batch := range []int{1000, rows * 2} {
		got, err := WriteStream(frame.Batches(f, batch), f.Fields, "t.pq", "overwrite",
			Options{Warehouse: t.TempDir(), Format: "parquet"})
		if err != nil {
			t.Fatalf("parquet in %d-row batches: %v", batch, err)
		}
		if got.RowCount != rows {
			t.Errorf("parquet in %d-row batches reported %d rows, want %d",
				batch, got.RowCount, rows)
		}
		b := read(t, got)
		if len(b) < 8 || string(b[:4]) != "PAR1" || string(b[len(b)-4:]) != "PAR1" {
			t.Errorf("parquet in %d-row batches did not write a Parquet file (%d bytes)",
				batch, len(b))
		}
	}
}

// An empty stream still has to produce a file with its header, or a downstream
// reader sees a missing table rather than an empty one.
func TestAnEmptyStreamStillWritesTheFile(t *testing.T) {
	f := fixture(t, 0)
	empty := func(yield func(*frame.Frame, error) bool) {}

	got, err := WriteStream(empty, f.Fields, "t.empty", "overwrite",
		Options{Warehouse: t.TempDir(), Format: "csv"})
	if err != nil {
		t.Fatal(err)
	}
	if got.RowCount != 0 {
		t.Errorf("an empty stream reported %d rows", got.RowCount)
	}
	if b := read(t, got); string(b) != "id,name,score,ok,at\n" {
		t.Errorf("an empty stream wrote %q, want just the header", string(b))
	}
}

// A source that fails part-way must not leave a half-written file reported as a
// success.
func TestAFailingStreamDoesNotReportSuccess(t *testing.T) {
	f := fixture(t, 100)
	boom := func(yield func(*frame.Frame, error) bool) {
		for batch, err := range frame.Batches(f, 10) {
			if !yield(batch, err) {
				return
			}
			break
		}
		yield(nil, os.ErrClosed)
	}

	if _, err := WriteStream(boom, f.Fields, "t.boom", "overwrite",
		Options{Warehouse: t.TempDir(), Format: "csv"}); err == nil {
		t.Fatal("a stream that failed part-way reported success")
	}
}

// A batch is sized for the memory a pipeline holds; a row group is sized for
// the file a reader will open. Tying them together makes a wide pipeline, whose
// batches are necessarily small, write a Parquet file of hundreds of tiny row
// groups — mostly footer, with statistics too fine-grained to prune on.
func TestSmallBatchesDoNotFragmentTheParquetFile(t *testing.T) {
	const rows = 20_000
	f := fixture(t, rows)

	got, err := WriteStream(frame.Batches(f, 100), f.Fields, "t.groups", "overwrite",
		Options{Warehouse: t.TempDir(), Format: "parquet"})
	if err != nil {
		t.Fatal(err)
	}
	if got.RowCount != rows {
		t.Fatalf("wrote %d rows, want %d", got.RowCount, rows)
	}

	rdr, err := file.OpenParquetFile(got.Files[0], false)
	if err != nil {
		t.Fatal(err)
	}
	defer rdr.Close()

	groups := rdr.NumRowGroups()
	if groups >= rows/100 {
		t.Errorf("200 batches produced %d row groups; the writer is following "+
			"the batch size instead of the row-group size", groups)
	}
	var total int64
	for i := 0; i < groups; i++ {
		total += rdr.RowGroup(i).NumRows()
	}
	if total != rows {
		t.Errorf("the row groups hold %d rows between them, want %d", total, rows)
	}
}

// The row group is sized in bytes for the same reason a batch is.
func TestRowGroupRowsShrinkAsTheRowGrows(t *testing.T) {
	narrow := rowGroupRowsFor([]frame.Field{{Kind: frame.KindInt}, {Kind: frame.KindInt}})
	wide := make([]frame.Field, 333)
	for i := range wide {
		wide[i] = frame.Field{Kind: frame.KindString}
	}
	if got := rowGroupRowsFor(wide); got >= narrow {
		t.Errorf("a 333-column row group takes %d rows, no fewer than a two-column one's %d",
			got, narrow)
	}
	for _, n := range []int{narrow, rowGroupRowsFor(wide)} {
		if n < MinRowGroupRows || n > MaxRowGroupRows {
			t.Errorf("row group of %d rows is outside [%d, %d]", n, MinRowGroupRows, MaxRowGroupRows)
		}
	}
}
