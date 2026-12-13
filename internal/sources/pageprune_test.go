package sources

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icecatalog "github.com/xogtatech/artio-ingest/third_party/iceberg-go/catalog"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// pageFixtureRows per file: two files, four row groups of 5,000 rows each.
// With 2 KiB pages an int64 column has about 20 pages a row group.
const (
	pageFixtureRows     = 20000
	pageFixtureRowGroup = 5000
)

func pfield(name string, ty arrow.DataType, id int) arrow.Field {
	return arrow.Field{Name: name, Type: ty, Nullable: true,
		Metadata: arrow.NewMetadata([]string{"PARQUET:field_id"}, []string{fmt.Sprint(id)})}
}

// writePageFile writes one Parquet file of the fixture's schema, rows
// [from, from+pageFixtureRows), with or without the page index. id is sorted,
// u is a permutation (unsorted) with a stretch of nulls, name is dictionary
// encoded, score is read late, flag goes through the Arrow record reader and
// tags through the list decoder.
func writePageFile(t *testing.T, path string, from int, index bool) {
	t.Helper()
	tagElem := pfield("element", arrow.BinaryTypes.String, 8)
	as := arrow.NewSchema([]arrow.Field{
		pfield("id", arrow.PrimitiveTypes.Int64, 1), pfield("u", arrow.PrimitiveTypes.Int64, 2),
		pfield("name", arrow.BinaryTypes.String, 3), pfield("score", arrow.PrimitiveTypes.Float64, 4),
		pfield("flag", arrow.FixedWidthTypes.Boolean, 5),
		pfield("n32", arrow.PrimitiveTypes.Int32, 6),
		pfield("tags", arrow.ListOfField(tagElem), 7),
	}, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, as)
	defer b.Release()
	tags := b.Field(6).(*array.ListBuilder)
	tv := tags.ValueBuilder().(*array.StringBuilder)
	for i := from; i < from+pageFixtureRows; i++ {
		b.Field(0).(*array.Int64Builder).Append(int64(i))
		if i%1000 >= 400 && i%1000 < 700 {
			b.Field(1).(*array.Int64Builder).AppendNull()
		} else {
			b.Field(1).(*array.Int64Builder).Append(int64((i * 7919) % 40009))
		}
		b.Field(2).(*array.StringBuilder).Append(fmt.Sprintf("name-%d", i%31))
		b.Field(3).(*array.Float64Builder).Append(float64(i%97) / 3)
		b.Field(4).(*array.BooleanBuilder).Append(i%3 == 0)
		tags.Append(true)
		for j := 0; j < i%3; j++ {
			tv.Append(fmt.Sprintf("t%d", j))
		}
		b.Field(5).(*array.Int32Builder).Append(int32(i % 1000))
	}
	rec := b.NewRecord()
	defer rec.Release()
	props := parquet.NewWriterProperties(
		parquet.WithCompression(compress.Codecs.Zstd), parquet.WithDictionaryDefault(false),
		parquet.WithDictionaryFor("name", true), parquet.WithPageIndexEnabled(index),
		parquet.WithDataPageSize(2048), parquet.WithBatchSize(64), parquet.WithMaxRowGroupLength(pageFixtureRowGroup))
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	w, err := pqarrow.NewFileWriter(as, f, props, pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(memory.DefaultAllocator)))
	if err != nil {
		t.Fatal(err)
	}
	tbl := array.NewTableFromRecords(as, []arrow.RecordBatch{rec})
	defer tbl.Release()
	if err := w.WriteTable(tbl, pageFixtureRowGroup); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

// pageFixture is lake.pg.t: two files written with writePageFile and added to
// an Iceberg v2 table whose deletes are merge-on-read.
func pageFixture(t *testing.T, index bool) (Catalogs, *icetable.Table) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	cats := Catalogs{"lake": {Kind: "hadoop", Warehouse: filepath.Join(dir, "wh")}}
	cat, err := openCatalog(ctx, "lake", cats["lake"])
	if err != nil {
		t.Fatal(err)
	}
	pt := iceberg.PrimitiveTypes
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: pt.Int64},
		iceberg.NestedField{ID: 2, Name: "u", Type: pt.Int64},
		iceberg.NestedField{ID: 3, Name: "name", Type: pt.String},
		iceberg.NestedField{ID: 4, Name: "score", Type: pt.Float64},
		iceberg.NestedField{ID: 5, Name: "flag", Type: pt.Bool},
		iceberg.NestedField{ID: 6, Name: "n32", Type: pt.Int32},
		iceberg.NestedField{ID: 7, Name: "tags", Type: &iceberg.ListType{ElementID: 8, Element: pt.String}},
	)
	if err := cat.CreateNamespace(ctx, icetable.Identifier{"pg"}, nil); err != nil {
		t.Fatal(err)
	}
	tbl, err := cat.CreateTable(ctx, icetable.Identifier{"pg", "t"}, schema, icecatalog.WithProperties(
		iceberg.Properties{"format-version": "2", "write.delete.mode": "merge-on-read"}))
	if err != nil {
		t.Fatal(err)
	}
	var paths []string
	for k := 0; k < 2; k++ {
		p := filepath.Join(dir, fmt.Sprintf("f%d.parquet", k))
		writePageFile(t, p, k*pageFixtureRows, index)
		paths = append(paths, p)
	}
	txn := tbl.NewTransaction()
	if err := txn.AddDataFilesByPath(ctx, paths, nil, false); err != nil {
		t.Fatal(err)
	}
	if tbl, err = txn.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	return cats, tbl
}

func framesToRows(t *testing.T, batches frame.Stream) []string {
	t.Helper()
	f, err := frame.Collect(batches)
	if err != nil {
		t.Fatal(err)
	}
	if f == nil {
		return nil
	}
	var out []string
	row := make([]frame.Value, f.NumCols())
	for r := 0; r < f.NumRows(); r++ {
		f.RowInto(r, row)
		var sb strings.Builder
		for _, v := range row {
			if v.Null {
				sb.WriteString("<null>|")
				continue
			}
			sb.WriteString(v.String() + "|")
		}
		out = append(out, sb.String())
	}
	return out
}

func pageRows(t *testing.T, cats Catalogs, cols []contract.Column, filters []string) []string {
	t.Helper()
	s, err := Open(contract.Source{Kind: "iceberg", Catalog: "lake", Table: "pg.t"}, cols, nil, cats, ReadOptions{Filters: filters})
	if err != nil {
		t.Fatal(err)
	}
	return framesToRows(t, s.Batches)
}

var pgCols = []contract.Column{
	{Name: "id", Type: "bigint", Keep: true}, {Name: "u", Type: "bigint", Keep: true},
	{Name: "name", Type: "string", Keep: true}, {Name: "score", Type: "double", Keep: true},
	{Name: "tags", Type: "array<string>", Keep: true},
}

var pageFilters = []struct {
	name    string
	filters []string
	prunes  bool
}{
	{"start", []string{"id < 700"}, true},
	{"middle", []string{"id >= 9000", "id < 9400"}, true},
	{"end", []string{"id > 39000"}, true},
	{"equality", []string{"id = 23456"}, true},
	{"between", []string{"id BETWEEN 12000 AND 12100"}, true},
	{"in", []string{"id IN (5, 17000, 39999)"}, true},
	{"or", []string{"id < 300 OR id >= 39700"}, true},
	{"two columns", []string{"id >= 15000", "id < 26000", "u < 5000"}, true},
	{"unsorted", []string{"u < 3000"}, false}, // answered the same, pages may or may not go
	{"unsorted equality", []string{"u = 12345"}, false},
	{"null pages", []string{"u IS NULL", "id < 3000"}, true},
	{"not null", []string{"u IS NOT NULL", "id >= 39000"}, true},
	{"none match", []string{"id >= 18000", "id < 18000"}, false},
	{"late and string filters", []string{"id >= 30000", "id < 30500", "name <> 'name-3'", "score > 5.0"}, true},
	{"no prunable", []string{"name = 'name-7'"}, false},
}

// Page pruning returns exactly the rows that reading every page does, with the
// same rows as iceberg-go, and skips pages where the page statistics say so.
func TestPagePruningMatchesTheFullRead(t *testing.T) {
	cats, _ := pageFixture(t, true)
	for _, proj := range []struct {
		name string
		cols []contract.Column
	}{
		{"direct and late columns", pgCols},
		{"with a record-reader column", append(append([]contract.Column(nil), pgCols...), contract.Column{Name: "n32", Type: "int", Keep: true})},
		{"with a boolean record-reader column", append(append([]contract.Column(nil), pgCols...), contract.Column{Name: "flag", Type: "boolean", Keep: true})},
		{"flat columns", pgCols[:4]},
	} {
		for _, c := range pageFilters {
			t.Run(proj.name+"/"+c.name, func(t *testing.T) {
				t.Setenv("ARTIO_ICEBERG_FASTSCAN", "0")
				want := pageRows(t, cats, proj.cols, c.filters)
				t.Setenv("ARTIO_ICEBERG_FASTSCAN", "")
				prev := pagePrune
				defer func() { pagePrune = prev }()
				pagePrune = false
				whole := pageRows(t, cats, proj.cols, c.filters)
				pagePrune = true
				before := pagesSkipped.Load()
				got := pageRows(t, cats, proj.cols, c.filters)
				skipped := pagesSkipped.Load() - before
				for _, other := range [][]string{whole, want} {
					if len(got) != len(other) {
						t.Fatalf("rows = %d, other read %d", len(got), len(other))
					}
				}
				sort.Strings(got)
				sort.Strings(whole)
				sort.Strings(want)
				for i := range want {
					if got[i] != want[i] || got[i] != whole[i] {
						t.Fatalf("row %d differs:\n page %s\n full %s\n go   %s", i, got[i], whole[i], want[i])
					}
				}
				withRecordReader := strings.Contains(proj.name, "record-reader")
				if c.prunes && skipped == 0 && !withRecordReader {
					t.Errorf("no page was skipped for %v", c.filters)
				}
				if withRecordReader && skipped != 0 {
					t.Errorf("%d pages skipped in units the Arrow record reader decodes", skipped)
				}
			})
		}
	}
}

// A file without a page index reads as it always did: every row group whole,
// nothing skipped, the same rows.
func TestPagePruningWithoutAPageIndex(t *testing.T) {
	cats, _ := pageFixture(t, false)
	for _, c := range pageFilters {
		t.Run(c.name, func(t *testing.T) {
			t.Setenv("ARTIO_ICEBERG_FASTSCAN", "0")
			want := pageRows(t, cats, pgCols, c.filters)
			t.Setenv("ARTIO_ICEBERG_FASTSCAN", "")
			before := pagesSkipped.Load()
			got := pageRows(t, cats, pgCols, c.filters)
			if n := pagesSkipped.Load() - before; n != 0 {
				t.Errorf("%d pages skipped in a file with no page index", n)
			}
			sort.Strings(got)
			sort.Strings(want)
			if strings.Join(got, "\n") != strings.Join(want, "\n") {
				t.Fatalf("rows differ: %d vs %d", len(got), len(want))
			}
		})
	}
}

// The fixture really has what the tests above claim: many pages per row group.
func TestPageFixtureHasManyPages(t *testing.T) {
	_, tbl := pageFixture(t, true)
	for _, task := range mustPlan(t, tbl) {
		rdr, err := file.OpenParquetFile(strings.TrimPrefix(task.File.FilePath(), "file://"), false)
		if err != nil {
			t.Fatal(err)
		}
		pir, err := rdr.GetPageIndexReader().RowGroup(0)
		if err != nil || pir == nil {
			t.Fatalf("no page index: %v", err)
		}
		oi, err := pir.GetOffsetIndex(0)
		if err != nil || len(oi.GetPageLocations()) < 10 {
			t.Fatalf("id column has %v pages (%v), want many", oi, err)
		}
		rdr.Close()
	}
}

func mustPlan(t *testing.T, tbl *icetable.Table) []icetable.FileScanTask {
	t.Helper()
	tasks, err := tbl.Scan().PlanFiles(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return tasks
}

// Positional deletes name rows by their position in the file. A task that has
// delete files is not read by the fast reader at all, so positions are never
// shifted by page pruning. (An unpartitioned table's delete file is attached
// to every data file's task, so here every task falls back and nothing is
// skipped; the answer is the one iceberg-go gives, deleted rows absent.)
func TestPagePruningWithPositionalDeletes(t *testing.T) {
	cats, tbl := pageFixture(t, true)
	ctx := context.Background()
	txn := tbl.NewTransaction()
	del := iceberg.NewAnd(iceberg.GreaterThanEqual(iceberg.Reference("id"), int64(9100)), iceberg.LessThan(iceberg.Reference("id"), int64(9140)))
	if err := txn.Delete(ctx, del, nil); err != nil {
		t.Fatal(err)
	}
	tbl, err := txn.Commit(ctx)
	if err != nil {
		t.Fatal(err)
	}
	withDeletes, tasks := 0, mustPlan(t, tbl)
	for _, task := range tasks {
		if len(task.DeleteFiles) > 0 {
			withDeletes++
		}
	}
	if withDeletes == 0 {
		t.Skip("the delete was not written as a positional delete file")
	}
	for _, filters := range [][]string{
		{"id >= 9000", "id < 9400"},   // the file with the deletes
		{"id >= 29000", "id < 29400"}, // the file without
		{"id >= 9000", "id < 29400"},  // both
		{"id < 9120"},
	} {
		t.Setenv("ARTIO_ICEBERG_FASTSCAN", "0")
		want := pageRows(t, cats, pgCols, filters)
		t.Setenv("ARTIO_ICEBERG_FASTSCAN", "")
		before := pagesSkipped.Load()
		got := pageRows(t, cats, pgCols, filters)
		skipped := pagesSkipped.Load() - before
		sort.Strings(got)
		sort.Strings(want)
		if strings.Join(got, "\n") != strings.Join(want, "\n") {
			t.Fatalf("%v: %d rows, iceberg-go read %d", filters, len(got), len(want))
		}
		for _, r := range got {
			for id := 9100; id < 9140; id++ {
				if strings.HasPrefix(r, fmt.Sprintf("%d|", id)) {
					t.Fatalf("%v: deleted row %d came back", filters, id)
				}
			}
		}
		if withDeletes == len(tasks) && skipped != 0 {
			t.Errorf("%v: %d pages skipped in tasks that carry positional deletes", filters, skipped)
		}
	}
}
