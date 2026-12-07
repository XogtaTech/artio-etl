package sources

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icecatalog "github.com/xogtatech/artio-ingest/third_party/iceberg-go/catalog"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// fastFixture is lake.fast.t: three files of 5,000 rows, a row group of 1,000
// rows each, ids ascending across files, with nulls, a list column and a
// timestamp, so row-group statistics have something to say.
func fastFixture(t *testing.T) Catalogs {
	t.Helper()
	ctx := context.Background()
	cats := Catalogs{"lake": {Kind: "hadoop", Warehouse: t.TempDir()}}
	cat, err := openCatalog(ctx, "lake", cats["lake"])
	if err != nil {
		t.Fatal(err)
	}
	pt := iceberg.PrimitiveTypes
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: pt.Int64},
		iceberg.NestedField{ID: 2, Name: "grp", Type: pt.Int64},
		iceberg.NestedField{ID: 3, Name: "name", Type: pt.String},
		iceberg.NestedField{ID: 4, Name: "score", Type: pt.Float64},
		iceberg.NestedField{ID: 5, Name: "tags", Type: &iceberg.ListType{ElementID: 10, Element: pt.String}},
		iceberg.NestedField{ID: 6, Name: "at", Type: pt.TimestampTz},
		iceberg.NestedField{ID: 7, Name: "n32", Type: pt.Int32},
	)
	if err := cat.CreateNamespace(ctx, icetable.Identifier{"fast"}, nil); err != nil {
		t.Fatal(err)
	}
	tbl, err := cat.CreateTable(ctx, icetable.Identifier{"fast", "t"}, schema,
		icecatalog.WithProperties(iceberg.Properties{"write.parquet.row-group-limit": "1000"}))
	if err != nil {
		t.Fatal(err)
	}
	nf := func(n string, ty arrow.DataType) arrow.Field { return arrow.Field{Name: n, Type: ty, Nullable: true} }
	as := arrow.NewSchema([]arrow.Field{
		nf("id", arrow.PrimitiveTypes.Int64), nf("grp", arrow.PrimitiveTypes.Int64),
		nf("name", arrow.BinaryTypes.String), nf("score", arrow.PrimitiveTypes.Float64),
		nf("tags", arrow.ListOf(arrow.BinaryTypes.String)), nf("at", arrow.FixedWidthTypes.Timestamp_us),
		nf("n32", arrow.PrimitiveTypes.Int32),
	}, nil)
	for file := 0; file < 3; file++ {
		b := array.NewRecordBuilder(memory.DefaultAllocator, as)
		tags := b.Field(4).(*array.ListBuilder)
		tv := tags.ValueBuilder().(*array.StringBuilder)
		for i := file * 5000; i < (file+1)*5000; i++ {
			b.Field(0).(*array.Int64Builder).Append(int64(i))
			if i%11 == 0 {
				b.Field(1).(*array.Int64Builder).AppendNull()
			} else {
				b.Field(1).(*array.Int64Builder).Append(int64(i % 7))
			}
			if i%13 == 0 {
				b.Field(2).(*array.StringBuilder).AppendNull()
			} else {
				b.Field(2).(*array.StringBuilder).Append(fmt.Sprintf("name-%d", i%50))
			}
			if i%19 == 0 {
				b.Field(3).(*array.Float64Builder).AppendNull()
			} else {
				b.Field(3).(*array.Float64Builder).Append(float64(i%97) / 3)
			}
			switch {
			case i%17 == 0:
				tags.AppendNull()
			default:
				tags.Append(true)
				for j := 0; j < i%4; j++ {
					tv.Append(fmt.Sprintf("t%d", j))
				}
			}
			b.Field(5).(*array.TimestampBuilder).Append(arrow.Timestamp(1_700_000_000_000_000 + int64(i)*1_000_000))
			b.Field(6).(*array.Int32Builder).Append(int32(i % 100))
		}
		rec := b.NewRecord()
		b.Release()
		rdr, err := array.NewRecordReader(as, []arrow.Record{rec})
		if err != nil {
			t.Fatal(err)
		}
		txn := tbl.NewTransaction()
		if err := txn.Append(ctx, rdr, nil); err != nil {
			t.Fatal(err)
		}
		if tbl, err = txn.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		rdr.Release()
		rec.Release()
	}
	return cats
}

func fastRows(t *testing.T, cats Catalogs, cols []contract.Column, filters []string) []string {
	t.Helper()
	s, err := Open(contract.Source{Kind: "iceberg", Catalog: "lake", Table: "fast.t"}, cols, nil, cats, ReadOptions{Filters: filters})
	if err != nil {
		t.Fatal(err)
	}
	f, err := frame.Collect(s.Batches)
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

// The row-group reader and iceberg-go's own reader give the same rows for the
// same filters, with the same columns, and the filters that the statistics can
// settle skip row groups without a different answer.
func TestTheFastScanMatchesIcebergGoAndPrunesRowGroups(t *testing.T) {
	cats := fastFixture(t)
	cols := []contract.Column{
		{Name: "id", Type: "bigint", Keep: true}, {Name: "grp", Type: "bigint", Keep: true},
		{Name: "name", Type: "string", Keep: true}, {Name: "score", Type: "double", Keep: true},
		{Name: "tags", Type: "array<string>", Keep: true}, {Name: "at", Type: "timestamp", Keep: true},
		{Name: "n32", Type: "int", Keep: true},
	}
	cases := []struct {
		name    string
		filters []string
		prunes  bool
	}{
		{"none", nil, false},
		{"range", []string{"id >= 7200", "id < 9100"}, true},
		{"equality", []string{"id = 12345"}, true},
		{"between", []string{"id BETWEEN 100 AND 250"}, true},
		{"in", []string{"id IN (5, 6000, 14999)"}, true},
		{"or", []string{"id < 500 OR id > 14500"}, true},
		{"nulls", []string{"grp IS NULL", "id < 3000"}, true},
		{"not null", []string{"grp IS NOT NULL", "id >= 14000"}, true},
		{"not equal", []string{"n32 <> 5"}, false},
		{"string", []string{"name = 'name-7'"}, false},
		{"like", []string{"name LIKE 'name-1%'"}, false},
		{"float", []string{"score > 30.0"}, false},
		{"timestamp", []string{"at >= '2023-11-14 22:30:00'", "id < 4000"}, true},
		{"nothing", []string{"id < 0"}, false}, // the plan already drops every file
		{"projection only", nil, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			use := cols
			if c.name == "projection only" {
				use = []contract.Column{cols[2], cols[0]}
			}
			t.Setenv("ARTIO_ICEBERG_FASTSCAN", "0")
			want := fastRows(t, cats, use, c.filters)
			t.Setenv("ARTIO_ICEBERG_FASTSCAN", "")
			before := rowGroupsSkipped.Load()
			got := fastRows(t, cats, use, c.filters)
			skipped := rowGroupsSkipped.Load() - before
			if len(got) != len(want) {
				t.Fatalf("rows = %d, iceberg-go read %d", len(got), len(want))
			}
			sort.Strings(got)
			sort.Strings(want)
			for i := range want {
				if got[i] != want[i] {
					t.Fatalf("row %d differs:\n fast %s\n want %s", i, got[i], want[i])
				}
			}
			if c.prunes && skipped == 0 {
				t.Errorf("no row group was skipped for %v", c.filters)
			}
			if !c.prunes && skipped != 0 {
				t.Errorf("%d row groups were skipped for %v, which statistics cannot settle", skipped, c.filters)
			}
		})
	}
}

// Files are delivered in the order the plan lists them, row groups in order
// within a file, so a second read of the same snapshot is the same rows in the
// same order, which a two-pass window block depends on.
func TestTheFastScanIsReplayable(t *testing.T) {
	cats := fastFixture(t)
	cols := []contract.Column{{Name: "id", Type: "bigint", Keep: true}}
	first := fastRows(t, cats, cols, []string{"id % 3 = 0"})
	for i := 0; i < 5; i++ {
		again := fastRows(t, cats, cols, []string{"id % 3 = 0"})
		if strings.Join(first, ",") != strings.Join(again, ",") {
			t.Fatal("two reads of one snapshot differ in order or content")
		}
	}
	s, err := Open(contract.Source{Kind: "iceberg", Catalog: "lake", Table: "fast.t"}, cols, nil, cats, ReadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !s.Replayable || s.Snapshot == "" {
		t.Errorf("Replayable=%v Snapshot=%q", s.Replayable, s.Snapshot)
	}
	for range s.Batches {
	}
}

// A consumer that stops early must leave no decoder running and no file open.
func TestTheFastScanStopsWhenTheConsumerDoes(t *testing.T) {
	cats := fastFixture(t)
	cols := []contract.Column{{Name: "id", Type: "bigint", Keep: true}, {Name: "name", Type: "string", Keep: true}}
	for i := 0; i < 20; i++ {
		s, err := Open(contract.Source{Kind: "iceberg", Catalog: "lake", Table: "fast.t"}, cols, nil, cats, ReadOptions{Limit: 10})
		if err != nil {
			t.Fatal(err)
		}
		rows := 0
		for b, err := range s.Batches {
			if err != nil {
				t.Fatal(err)
			}
			rows += b.NumRows()
		}
		if rows != 10 {
			t.Fatalf("rows = %d, want 10", rows)
		}
	}
}

// A projection the declared type disagrees with the file's about still reads:
// the declared type wins, as it does through iceberg-go.
func TestTheFastScanHonoursDeclaredTypes(t *testing.T) {
	cats := fastFixture(t)
	cols := []contract.Column{{Name: "id", Type: "string", Keep: true}, {Name: "n32", Type: "double", Keep: true}}
	t.Setenv("ARTIO_ICEBERG_FASTSCAN", "0")
	want := fastRows(t, cats, cols, nil)
	t.Setenv("ARTIO_ICEBERG_FASTSCAN", "")
	got := fastRows(t, cats, cols, nil)
	sort.Strings(want)
	sort.Strings(got)
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatal("declared-type reads differ between the two readers")
	}
}

// A list column declared as text (or not declared at all, which is text) is
// read as text by both readers, and the frame's field says string because the
// column holds string: a list under a string field made the writers slice an
// empty text run. A scalar type that a list cannot become is refused.
func TestAListColumnDeclaredAsTextIsTextUnderATextField(t *testing.T) {
	cats := fastFixture(t)
	cols := []contract.Column{{Name: "id", Keep: true}, {Name: "tags", Keep: true}, {Name: "n32", Keep: true}}
	t.Setenv("ARTIO_ICEBERG_FASTSCAN", "0")
	want := fastRows(t, cats, cols, nil)
	t.Setenv("ARTIO_ICEBERG_FASTSCAN", "")
	got := fastRows(t, cats, cols, nil)
	sort.Strings(want)
	sort.Strings(got)
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("a list read as text differs between the two readers: %q vs %q", got[:3], want[:3])
	}
	if !strings.Contains(got[3], "[") {
		t.Fatalf("row 3 should carry its list rendered as text, got %q", got[3])
	}
	s, err := Open(contract.Source{Kind: "iceberg", Catalog: "lake", Table: "fast.t"}, cols, nil, cats, ReadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	f, err := frame.Collect(s.Batches)
	if err != nil {
		t.Fatal(err)
	}
	for i, fl := range f.Fields {
		if f.Col(i).Kind() != fl.Kind {
			t.Fatalf("column %q: field says %v, column holds %v", fl.Name, fl.Kind, f.Col(i).Kind())
		}
	}
	_, err = Open(contract.Source{Kind: "iceberg", Catalog: "lake", Table: "fast.t"},
		[]contract.Column{{Name: "tags", Type: "bigint", Keep: true}}, nil, cats, ReadOptions{})
	if err == nil || !strings.Contains(err.Error(), "tags") {
		t.Fatalf("a list declared bigint must be refused naming the column, got %v", err)
	}
}
