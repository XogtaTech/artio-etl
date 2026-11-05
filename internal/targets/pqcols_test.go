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
		{Name: "tags", Kind: frame.KindList, Elem: &frame.Field{Kind: frame.KindString}},
		{Name: "nums", Kind: frame.KindList, Elem: &frame.Field{Kind: frame.KindInt}},
	}
	f := frame.NewSized(fields, rows)
	t0 := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	// list cells: null lists, empty lists, lists with null elements and plain
	// lists, each in runs and singly
	tags := frame.NewColumnFor(fields[8], rows)
	nums := frame.NewColumnFor(fields[9], rows)
	for i := 0; i < rows; i++ {
		switch {
		case i%17 == 0 || (i%1000 >= 100 && i%1000 < 130):
			tags.AppendList(nil)
		case i%5 == 0:
			tags.AppendList([]frame.Value{})
		case i%3 == 0:
			tags.AppendList([]frame.Value{frame.Str("x"), frame.NullOf(frame.KindString), frame.Str(itoa(i))})
		default:
			tags.AppendList([]frame.Value{frame.Str(itoa(i % 50))})
		}
		switch {
		case i%1000 < 20:
			nums.AppendList([]frame.Value{})
		case i%23 == 0:
			nums.AppendList(nil)
		default:
			nums.AppendList([]frame.Value{frame.Int(int64(i)), frame.Int(int64(i) * 2)})
		}
	}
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
			tags.At(i),
			nums.At(i),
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

// Scalars and lists of scalars take the parallel path; a map, a struct or a
// nested list keeps the serial front end.
func TestNestedSchemaKeepsTheSerialEncoder(t *testing.T) {
	ok := []frame.Field{{Name: "a", Kind: frame.KindInt}, {Name: "s", Kind: frame.KindString},
		{Name: "l", Kind: frame.KindList, Elem: &frame.Field{Kind: frame.KindString}}}
	if !parallelSchema(arrowSchemaOf(ok)) {
		t.Fatal("scalars and a list of strings are parallel-encodable")
	}
	for _, f := range []frame.Field{
		{Name: "m", Kind: frame.KindMap, Elem: &frame.Field{Kind: frame.KindStruct, Child: []frame.Field{{Name: "key", Kind: frame.KindString}, {Name: "value", Kind: frame.KindInt}}}},
		{Name: "st", Kind: frame.KindStruct, Child: []frame.Field{{Name: "x", Kind: frame.KindFloat}}},
		{Name: "ll", Kind: frame.KindList, Elem: &frame.Field{Kind: frame.KindList, Elem: &frame.Field{Kind: frame.KindInt}}},
	} {
		if parallelSchema(arrowSchemaOf(append(ok, f))) {
			t.Fatalf("%s (%v) should keep the serial encoder", f.Name, f.Kind)
		}
	}
	for _, id := range []arrow.Type{arrow.LIST, arrow.MAP, arrow.STRUCT} {
		if !arrow.IsNested(id) {
			t.Fatalf("%v should count as nested", id)
		}
	}
}
