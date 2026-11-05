package targets

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/parquet/file"

	"github.com/xogtatech/snook-etl/internal/frame"
)

// mixedFixture is rows of every flat kind the writer wraps or builds, with
// nulls scattered unevenly: a column with none, one that is all null, and the
// rest with runs and singletons, so each definition-level case is exercised
// within one row group and across several.
func mixedFixture(t *testing.T, rows int) *frame.Frame {
	t.Helper()
	fields := []frame.Field{
		{Name: "id", Kind: frame.KindInt},
		{Name: "amount", Kind: frame.KindFloat},
		{Name: "name", Kind: frame.KindString},
		{Name: "ok", Kind: frame.KindBool},
		{Name: "day", Kind: frame.KindDate},
		{Name: "at", Kind: frame.KindTimestamp},
		frame.DecimalField("price", 12, 2),
		{Name: "gone", Kind: frame.KindString},
	}
	f := frame.NewSized(fields, rows)
	t0 := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	for i := 0; i < rows; i++ {
		row := []frame.Value{
			frame.Int(int64(i)),
			frame.Float(float64(i) * 1.25),
			frame.Str("name-" + itoa(i%977)),
			frame.Bool(i%3 == 0),
			frame.Date(t0.AddDate(0, 0, i%400)),
			frame.Time(t0.Add(time.Duration(i) * time.Minute)),
			frame.Decimal(int64(i)*100+int64(i%100), 2),
			frame.NullOf(frame.KindString),
		}
		// nulls: a run in the middle of each thousand, every seventh float,
		// every eleventh name, every thirteenth day and decimal
		if i%1000 >= 400 && i%1000 < 450 {
			row[1] = frame.NullOf(frame.KindFloat)
			row[3] = frame.NullOf(frame.KindBool)
		}
		if i%7 == 0 {
			row[1] = frame.NullOf(frame.KindFloat)
		}
		if i%11 == 0 {
			row[2] = frame.NullOf(frame.KindString)
		}
		if i%13 == 0 {
			row[4] = frame.NullOf(frame.KindDate)
			row[6] = frame.NullOf(frame.KindDecimal)
		}
		if err := f.Append(row); err != nil {
			t.Fatal(err)
		}
	}
	return f
}

func writeParquetWith(t *testing.T, parallel bool, f *frame.Frame, batch int) []byte {
	t.Helper()
	was := parallelColumns
	parallelColumns = parallel
	defer func() { parallelColumns = was }()
	got, err := WriteStream(frame.Batches(f, batch), f.Fields, "t.cols", "overwrite",
		Options{Warehouse: t.TempDir(), Format: "parquet"})
	if err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(got.Files[0])
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// The column-parallel file is the serial file: the same pages, statistics,
// page index and footer, byte for byte, across several row groups of several
// batches each.
func TestParallelColumnsWriteTheSerialFile(t *testing.T) {
	t.Setenv("SNOOK_PQ_ROW_GROUP_BYTES", itoa(1<<20))
	f := mixedFixture(t, 60_000)
	serial := writeParquetWith(t, false, f, 7_000)
	parallel := writeParquetWith(t, true, f, 7_000)
	if !bytes.Equal(serial, parallel) {
		t.Fatalf("parallel file differs from the serial one: %d vs %d bytes", len(parallel), len(serial))
	}
	// and it is a file with more than one row group, or the test proves little
	dir := t.TempDir()
	path := filepath.Join(dir, "p.parquet")
	if err := os.WriteFile(path, parallel, 0o644); err != nil {
		t.Fatal(err)
	}
	r, err := file.OpenParquetFile(path, false)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if r.NumRowGroups() < 2 {
		t.Fatalf("%d row groups, want several", r.NumRowGroups())
	}
	if r.NumRows() != 60_000 {
		t.Fatalf("%d rows, want 60000", r.NumRows())
	}
	// the page index is there in both
	idx := r.GetPageIndexReader()
	oi, err := idx.RowGroup(0)
	if err != nil {
		t.Fatal(err)
	}
	ci, err := oi.GetColumnIndex(0)
	if err != nil || ci == nil {
		t.Fatalf("column index of column 0: %v %v", ci, err)
	}
}

// A schema with a container column keeps the serial front end.
func TestNestedSchemaKeepsTheSerialEncoder(t *testing.T) {
	flat := arrowSchemaOf([]frame.Field{{Name: "a", Kind: frame.KindInt}, {Name: "s", Kind: frame.KindString}})
	if !flatSchema(flat) {
		t.Fatal("a schema of scalars is flat")
	}
	nested := arrowSchemaOf([]frame.Field{{Name: "a", Kind: frame.KindInt}, {Name: "l", Kind: frame.KindList, Elem: &frame.Field{Kind: frame.KindString}}})
	if flatSchema(nested) {
		t.Fatal("a schema with a list is not flat")
	}
	for _, id := range []arrow.Type{arrow.LIST, arrow.MAP, arrow.STRUCT} {
		if !arrow.IsNested(id) {
			t.Fatalf("%v should count as nested", id)
		}
	}
}
