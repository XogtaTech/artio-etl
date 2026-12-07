package sources

import (
	"context"
	"fmt"
	"sort"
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

// listFixture is a table whose tags column holds every shape a list<string>
// has: null lists, empty lists, one element, many, null elements, empty
// strings, and long strings; with small pages and row groups so a batch's rows
// span pages and the carry between batches is exercised.
func listFixture(t *testing.T, rows int, rowGroup, pageBytes string) Catalogs {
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
		iceberg.NestedField{ID: 5, Name: "tags", Type: &iceberg.ListType{ElementID: 10, Element: pt.String, ElementRequired: false}},
		iceberg.NestedField{ID: 6, Name: "name", Type: pt.String},
	)
	if err := cat.CreateNamespace(ctx, icetable.Identifier{"fast"}, nil); err != nil {
		t.Fatal(err)
	}
	tbl, err := cat.CreateTable(ctx, icetable.Identifier{"fast", "t"}, schema,
		icecatalog.WithProperties(iceberg.Properties{
			"write.parquet.row-group-limit":   rowGroup,
			"write.parquet.page-size-bytes":   pageBytes,
			"write.parquet.compression-codec": "zstd",
		}))
	if err != nil {
		t.Fatal(err)
	}
	as := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "tags", Type: arrow.ListOf(arrow.BinaryTypes.String), Nullable: true},
		{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, as)
	tags := b.Field(1).(*array.ListBuilder)
	tv := tags.ValueBuilder().(*array.StringBuilder)
	for i := 0; i < rows; i++ {
		b.Field(0).(*array.Int64Builder).Append(int64(i))
		switch {
		case i%9 == 0:
			tags.AppendNull()
		case i%5 == 0:
			tags.Append(true) // empty
		default:
			tags.Append(true)
			for j := 0; j < i%7+1; j++ {
				switch {
				case (i+j)%6 == 0:
					tv.AppendNull()
				case (i+j)%11 == 0:
					tv.Append("")
				case (i+j)%13 == 0:
					tv.Append(fmt.Sprintf("a-rather-long-tag-value-%d-%d-xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx", i, j))
				default:
					tv.Append(fmt.Sprintf("t%d", j))
				}
			}
		}
		if i%4 == 0 {
			b.Field(2).(*array.StringBuilder).AppendNull()
		} else {
			b.Field(2).(*array.StringBuilder).Append(fmt.Sprintf("n%d", i%30))
		}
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
	if _, err = txn.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	rdr.Release()
	rec.Release()
	return cats
}

// The direct list<string> decode gives the cells the Arrow reader gives, in the
// same order, for batches smaller than, equal to and larger than a row group,
// and for pages that split rows' elements.
func TestDirectListStringsMatchTheArrowPath(t *testing.T) {
	cols := []contract.Column{
		{Name: "id", Type: "bigint", Keep: true},
		{Name: "tags", Type: "array<string>", Keep: true},
		{Name: "name", Type: "string", Keep: true},
	}
	for _, c := range []struct {
		name      string
		rows      int
		rowGroup  string
		pageBytes string
		batch     int
		filters   []string
	}{
		{"one batch per row group", 3000, "1000", "4096", 1 << 17, nil},
		{"batches of 7 rows", 1000, "1000", "512", 7, nil},
		{"batches of 64 rows, pages of 300 bytes", 2500, "1000", "300", 64, nil},
		{"batch is exactly the row group", 2000, "1000", "1024", 1000, nil},
		{"batch is one row", 150, "100", "256", 1, nil},
		{"filtered (late path takes the rest)", 3000, "1000", "2048", 100, []string{"id % 50 = 7"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			cats := listFixture(t, c.rows, c.rowGroup, c.pageBytes)
			was := fastBatchRows
			fastBatchRows = c.batch
			defer func() { fastBatchRows = was }()
			read := func(direct bool) []string {
				prev := directLists
				directLists = direct
				defer func() { directLists = prev }()
				s, err := Open(contract.Source{Kind: "iceberg", Catalog: "lake", Table: "fast.t"}, cols, nil, cats,
					ReadOptions{Filters: c.filters})
				if err != nil {
					t.Fatal(err)
				}
				f, err := frame.Collect(s.Batches)
				if err != nil {
					t.Fatal(err)
				}
				var out []string
				row := make([]frame.Value, f.NumCols())
				for r := 0; r < f.NumRows(); r++ {
					f.RowInto(r, row)
					line := ""
					for _, v := range row {
						if v.Null {
							line += "<null>|"
						} else {
							line += v.String() + "|"
						}
					}
					out = append(out, line)
				}
				return out
			}
			before := directListBatches.Load()
			want := read(false)
			if directListBatches.Load() != before {
				t.Fatal("the Arrow path took the direct decode")
			}
			got := read(true)
			if directListBatches.Load() == before {
				t.Fatal("the direct list decode was never taken")
			}
			if len(want) == 0 {
				t.Fatal("the fixture read nothing")
			}
			if len(got) != len(want) {
				t.Fatalf("rows = %d, the Arrow path read %d", len(got), len(want))
			}
			sort.Strings(want)
			sort.Strings(got)
			for i := range want {
				if got[i] != want[i] {
					t.Fatalf("row %d differs:\n got  %s\n want %s", i, got[i], want[i])
				}
			}
		})
	}
}
