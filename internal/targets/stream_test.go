package targets

import (
	"os"
	"path/filepath"
	"encoding/json"
	"strconv"
	"strings"
	"context"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	arrowmem "github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"

	"github.com/xogtatech/etl-engine-go/internal/frame"
	"github.com/xogtatech/etl-engine-go/internal/transforms"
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

// Overwrite stages its replacement and swaps it in only at the end. Before
// that, the table directory was deleted up front, so a stream that failed
// part-way destroyed good data — on a retry-based scheduler, a matter of time.
func TestAFailedOverwriteLeavesThePreviousTableStanding(t *testing.T) {
	f := fixture(t, 100)
	wh := t.TempDir()

	first, err := Write(f, "t.keep", "overwrite", Options{Warehouse: wh, Format: "csv"})
	if err != nil {
		t.Fatal(err)
	}
	want := read(t, first)

	boom := func(yield func(*frame.Frame, error) bool) {
		for batch, err := range frame.Batches(f, 10) {
			if !yield(batch, err) {
				return
			}
			break
		}
		yield(nil, os.ErrClosed)
	}
	if _, err := WriteStream(boom, f.Fields, "t.keep", "overwrite",
		Options{Warehouse: wh, Format: "csv"}); err == nil {
		t.Fatal("the failing overwrite reported success")
	}

	table := filepath.Join(wh, "t", "keep")
	entries, err := os.ReadDir(table)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != filepath.Base(first.Files[0]) {
		t.Fatalf("the failed overwrite disturbed the table: %v", entries)
	}
	got, err := os.ReadFile(filepath.Join(table, filepath.Base(first.Files[0])))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(want) {
		t.Error("the previous table's contents changed after a failed overwrite")
	}
	// Nothing staged may survive the failure either; the .staging root itself
	// is a working area and may stay.
	if entries, err := os.ReadDir(filepath.Join(wh, ".staging")); err == nil && len(entries) != 0 {
		t.Errorf("a staging directory survived the failed overwrite: %v", entries)
	}
}

// A successful overwrite must leave the manifest pointing at files that exist,
// under the table's own directory rather than the staging one it was written
// through.
func TestASuccessfulOverwriteRelinksTheManifestAndReplacesTheTable(t *testing.T) {
	f := fixture(t, 100)
	wh := t.TempDir()

	if _, err := Write(f, "t.swap", "overwrite", Options{Warehouse: wh, Format: "csv"}); err != nil {
		t.Fatal(err)
	}
	half := frame.NewSized(f.Fields, 10)
	for i, row := range f.Rows() {
		if i == 10 {
			break
		}
		if err := half.Append(row); err != nil {
			t.Fatal(err)
		}
	}
	second, err := WriteStream(frame.Of(half), f.Fields, "t.swap", "overwrite",
		Options{Warehouse: wh, Format: "csv"})
	if err != nil {
		t.Fatal(err)
	}
	if second.RowCount != 10 {
		t.Fatalf("the replaced table holds %d rows, want 10", second.RowCount)
	}
	if strings.Contains(second.Files[0], ".staging") {
		t.Fatalf("manifest still points into staging: %v", second.Files)
	}
	if _, err := os.Stat(second.Files[0]); err != nil {
		t.Fatalf("manifest points at a missing file: %v", err)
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

// The column path and the per-cell path have to produce the same file, byte for
// byte. The frame here carries every kind, nulls throughout, and a column that
// has widened — which is the one case the column path hands back to the
// per-cell one.
func TestColumnAppendMatchesCellAppend(t *testing.T) {
	fields := []frame.Field{
		{Name: "i", Kind: frame.KindInt},
		{Name: "s", Kind: frame.KindString},
		{Name: "f", Kind: frame.KindFloat},
		{Name: "b", Kind: frame.KindBool},
		{Name: "t", Kind: frame.KindTimestamp},
		{Name: "d", Kind: frame.KindDate},
		{Name: "mixed", Kind: frame.KindInt},
	}
	const rows = 3000
	f := frame.NewSized(fields, rows)
	when := time.Date(2026, 8, 18, 9, 30, 15, 0, time.UTC)
	for r := 0; r < rows; r++ {
		null := r%13 == 0
		vals := []frame.Value{
			frame.Int(int64(r)),
			frame.Str("row-" + strconv.Itoa(r)),
			frame.Float(float64(r) / 7),
			frame.Bool(r%2 == 0),
			frame.Time(when.Add(time.Duration(r) * time.Second)),
			frame.Date(when.AddDate(0, 0, r%400)),
			frame.Int(int64(r)),
		}
		if null {
			for i := range vals {
				vals[i] = frame.NullOf(fields[i].Kind)
			}
		}
		// Every hundredth row puts a string in the int column, which widens it
		// and forces the per-cell path for that column alone.
		if r%100 == 50 {
			vals[6] = frame.Str("widened-" + strconv.Itoa(r))
		}
		if err := f.Append(vals); err != nil {
			t.Fatal(err)
		}
	}

	viaColumns, err := WriteStream(frame.Of(f), fields, "t.cols", "overwrite",
		Options{Warehouse: t.TempDir(), Format: "parquet"})
	if err != nil {
		t.Fatal(err)
	}

	// The same data written the old way: a record built a cell at a time.
	dir := t.TempDir()
	path := filepath.Join(dir, "cells.parquet")
	fh, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	schema := arrowSchemaOf(fields)
	props := parquet.NewWriterProperties(parquet.WithCompression(compress.Codecs.Snappy))
	pw, err := pqarrow.NewFileWriter(schema, fh, props, pqarrow.DefaultWriterProps())
	if err != nil {
		t.Fatal(err)
	}
	bld := array.NewRecordBuilder(arrowmem.NewGoAllocator(), schema)
	for _, row := range f.Rows() {
		for i, v := range row {
			appendValue(bld.Field(i), v, fields[i].Kind)
		}
	}
	rec := bld.NewRecord()
	if err := pw.Write(rec); err != nil {
		t.Fatal(err)
	}
	rec.Release()
	bld.Release()
	if err := pw.Close(); err != nil {
		t.Fatal(err)
	}

	wantBytes, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	gotBytes, err := os.ReadFile(viaColumns.Files[0])
	if err != nil {
		t.Fatal(err)
	}
	if len(gotBytes) != len(wantBytes) {
		t.Fatalf("column path wrote %d bytes, cell path wrote %d", len(gotBytes), len(wantBytes))
	}
	for i := range wantBytes {
		if gotBytes[i] != wantBytes[i] {
			t.Fatalf("files differ at byte %d of %d", i, len(wantBytes))
		}
	}
}

// Writing across several part files must not lose or duplicate a row. Order
// across files is not preserved by design — a table is an unordered set of
// files — so the rows are compared as a multiset.
func TestParallelWriteKeepsEveryRow(t *testing.T) {
	const rows = 20_000
	f := fixture(t, rows)

	for _, writers := range []int{1, 2, 4, 8} {
		got, err := WriteStreamParallel(frame.Batches(f, 500), f.Fields, "t.par", "overwrite",
			Options{Warehouse: t.TempDir(), Format: "csv"}, writers)
		if err != nil {
			t.Fatalf("%d writers: %v", writers, err)
		}
		if got.RowCount != rows {
			t.Errorf("%d writers reported %d rows, want %d", writers, got.RowCount, rows)
		}
		want := 1
		if writers > 1 {
			want = writers
		}
		if len(got.Files) != want {
			t.Errorf("%d writers produced %d files, want %d", writers, len(got.Files), want)
		}

		// Every data line exactly once, across all the parts.
		seen := map[string]int{}
		for _, path := range got.Files {
			b, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			lines := strings.Split(strings.TrimRight(string(b), "\n"), "\n")
			for _, l := range lines[1:] { // each part carries its own header
				seen[l]++
			}
		}
		if len(seen) == 0 {
			t.Fatalf("%d writers wrote no rows", writers)
		}
		var total int
		for l, n := range seen {
			total += n
			if n != 1 {
				t.Fatalf("%d writers: row %q appears %d times", writers, l, n)
			}
		}
		if total != rows {
			t.Errorf("%d writers wrote %d distinct rows, want %d", writers, total, rows)
		}
	}
}

// An overwrite must clear the directory once, not once per writer, or the
// writers delete each other's files.
func TestParallelOverwriteClearsTheDirectoryOnce(t *testing.T) {
	f := fixture(t, 1000)
	dir := t.TempDir()
	opts := Options{Warehouse: dir, Format: "csv"}

	if _, err := WriteStreamParallel(frame.Batches(f, 100), f.Fields, "t.ow", "overwrite", opts, 4); err != nil {
		t.Fatal(err)
	}
	second, err := WriteStreamParallel(frame.Batches(f, 100), f.Fields, "t.ow", "overwrite", opts, 4)
	if err != nil {
		t.Fatal(err)
	}
	if len(second.Files) != 4 {
		t.Fatalf("the second overwrite left %d files, want 4", len(second.Files))
	}
	entries, err := os.ReadDir(filepath.Dir(second.Files[0]))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 4 {
		t.Errorf("the directory holds %d files after an overwrite, want 4", len(entries))
	}
}

// Container columns land as JSON text in CSV and as native structures in
// JSONL — a list that reads back as the string "[a,b]" would be silently
// wrong for every downstream consumer.
func TestContainerColumnsLandAsJSON(t *testing.T) {
	f := frame.New([]frame.Field{
		{Name: "id", Kind: frame.KindInt},
		{Name: "tags", Kind: frame.KindList, Elem: &frame.Field{Kind: frame.KindString}},
	})
	for i, tags := range []string{"x,y", "z"} {
		list := applySplit(t, tags)
		if err := f.Append([]frame.Value{frame.Int(int64(i + 1)), list}); err != nil {
			t.Fatal(err)
		}
	}

	csvOut, err := Write(f, "t.containers", "overwrite",
		Options{Warehouse: t.TempDir(), Format: "csv"})
	if err != nil {
		t.Fatal(err)
	}
	body := read(t, csvOut)
	// CSV quotes the JSON text, doubling the embedded quotes — that is the
	// encoding doing its job, and a csv reader reverses it exactly.
	if !strings.Contains(string(body), `[""x"",""y""]`) {
		t.Errorf("csv did not carry the list as quoted JSON text: %q", body)
	}
	jsonlOut, err := Write(f, "t.containers_jsonl", "overwrite",
		Options{Warehouse: t.TempDir(), Format: "jsonl"})
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(string(read(t, jsonlOut)), "\n")
	var first map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &first); err != nil {
		t.Fatal(err)
	}
	tags, ok := first["tags"].([]any)
	if !ok || len(tags) != 2 || tags[0] != "x" {
		t.Errorf("jsonl tags = %v, want a native two-element array", first["tags"])
	}
}

func applySplit(t *testing.T, s string) frame.Value {
	t.Helper()
	got, err := transforms.Apply(transforms.Call{
		Fn: "split", Args: []transforms.Arg{transforms.Arg{Kind: transforms.ArgLiteral, Value: ","}},
	}, frame.Str(s), nil, map[string]int{})
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// Containers land as real Parquet LIST/STRUCT/MAP columns and round-trip:
// the read-back values match what was written, element nulls included.
func TestContainerColumnsRoundTripThroughParquet(t *testing.T) {
	f := frame.New([]frame.Field{
		{Name: "id", Kind: frame.KindInt},
		{Name: "tags", Kind: frame.KindList, Elem: &frame.Field{Kind: frame.KindString}},
		{Name: "pt", Kind: frame.KindStruct, Child: []frame.Field{
			{Name: "x", Kind: frame.KindFloat},
			{Name: "label", Kind: frame.KindString},
		}},
		{Name: "props", Kind: frame.KindMap, Elem: &frame.Field{Kind: frame.KindStruct,
			Child: []frame.Field{
				{Name: "key", Kind: frame.KindString},
				{Name: "value", Kind: frame.KindInt},
			}}},
	})

	tagsCol := frame.NewColumnFor(frame.Field{
		Kind: frame.KindList, Elem: &frame.Field{Kind: frame.KindString}}, 4)
	tagsCol.AppendList([]frame.Value{frame.Str("a"), frame.Str("b")})
	tagsCol.AppendList(nil) // a null list cell

	props := frame.NewColumnFor(frame.Field{Kind: frame.KindMap, Elem: &frame.Field{
		Kind: frame.KindStruct, Child: []frame.Field{
			{Name: "key", Kind: frame.KindString}, {Name: "value", Kind: frame.KindInt}}}}, 4)
	props.AppendMap(
		[]frame.Value{frame.Str("k1"), frame.Str("k2")},
		[]frame.Value{frame.Int(1), frame.Int(2)})
	props.AppendMap(nil, nil)

	pt := frame.NewColumnFor(frame.Field{Kind: frame.KindStruct, Child: []frame.Field{
		{Name: "x", Kind: frame.KindFloat}, {Name: "label", Kind: frame.KindString}}}, 4)
	if err := pt.AppendStruct([]frame.Value{frame.Float(1.5), frame.Str("a")}); err != nil {
		t.Fatal(err)
	}
	if err := pt.AppendStruct([]frame.Value{frame.NullOf(frame.KindFloat), frame.Str("")}); err != nil {
		t.Fatal(err)
	}

	if err := f.Append([]frame.Value{
		frame.Int(1), tagsCol.At(0), pt.At(0), props.At(0),
	}); err != nil {
		t.Fatal(err)
	}
	if err := f.Append([]frame.Value{
		frame.Int(2), tagsCol.At(1), pt.At(1), props.At(1),
	}); err != nil {
		t.Fatal(err)
	}

	out, err := Write(f, "t.nested", "overwrite",
		Options{Warehouse: t.TempDir(), Format: "parquet"})
	if err != nil {
		t.Fatal(err)
	}

	pf, err := file.OpenParquetFile(out.Files[0], false)
	if err != nil {
		t.Fatal(err)
	}
	defer pf.Close()
	rd, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{}, arrowmem.NewGoAllocator())
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := rd.ReadTable(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer tbl.Release()

	// The physical schema must be containers, not strings that look like them.
	if got := tbl.Schema().Field(1).Type.ID(); got != arrow.LIST {
		t.Errorf("tags type = %v, want LIST", got)
	}
	if got := tbl.Schema().Field(2).Type.ID(); got != arrow.STRUCT {
		t.Errorf("pt type = %v, want STRUCT", got)
	}
	if got := tbl.Schema().Field(3).Type.ID(); got != arrow.MAP {
		t.Errorf("props type = %v, want MAP", got)
	}

	// Map entries survive with keys and values aligned.
	mapCol := tbl.Column(3).Data().Chunk(0).(*array.Map)
	if got := mapCol.Len(); got != 2 {
		t.Fatalf("map column has %d cells, want 2", got)
	}
	var hasK1 bool
	var k1v int64
	for j := int(mapCol.Offsets()[0]); j < int(mapCol.Offsets()[1]); j++ {
		if mapCol.Keys().(*array.String).Value(j) == "k2" {
			hasK1 = true
			k1v = mapCol.Items().(*array.Int64).Value(j)
		}
	}
	if !hasK1 || k1v != 2 {
		t.Errorf("map entry k2 missing or wrong value (%v, %d)", hasK1, k1v)
	}

	// And the values must survive: convert back through the same path an
	// Iceberg read takes (fillColumn lives in sources; here we assert the
	// Arrow arrays directly).
	listCol := tbl.Column(1).Data().Chunk(0).(*array.List)
	if got := listCol.ListValues().(*array.String).Value(0); got != "a" {
		t.Errorf("first tag = %q, want a", got)
	}
	if !listCol.IsNull(1) {
		t.Error("row 1 was written with a null list; it should read back null")
	}
}
