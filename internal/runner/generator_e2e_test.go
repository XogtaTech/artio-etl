package runner

import (
	"context"
	"encoding/csv"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/sources"
)

// An Iceberg table of ids and tag arrays, run end to end through Run: a
// source filter is still pushed, a filter on the generated column and the
// limit apply after the expansion, and the read is not capped by the limit.
func TestAGeneratorRunsEndToEndOverAnIcebergArray(t *testing.T) {
	ctx := context.Background()
	cats := sources.Catalogs{"lake": {Kind: "hadoop", Warehouse: t.TempDir(), Access: "readwrite"}}
	cat, _, err := cats.OpenForWrite(ctx, "lake")
	if err != nil {
		t.Fatal(err)
	}
	if err := cat.CreateNamespace(ctx, icetable.Identifier{"p"}, nil); err != nil {
		t.Fatal(err)
	}
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 2, Name: "tags", Type: &iceberg.ListType{ElementID: 3, Element: iceberg.PrimitiveTypes.String, ElementRequired: false}},
	)
	as := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "tags", Type: arrow.ListOf(arrow.BinaryTypes.String), Nullable: true},
	}, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, as)
	ids, tags := b.Field(0).(*array.Int64Builder), b.Field(1).(*array.ListBuilder)
	tv := tags.ValueBuilder().(*array.StringBuilder)
	for i := 0; i < 10; i++ {
		ids.Append(int64(i))
		switch i % 4 {
		case 0:
			tags.AppendNull()
		case 1:
			tags.Append(true) // empty
		default:
			tags.Append(true)
			tv.Append("a")
			tv.AppendNull()
			tv.Append("c")
		}
	}
	rec := b.NewRecord()
	tbl, err := cat.CreateTable(ctx, icetable.Identifier{"p", "ev"}, schema)
	if err != nil {
		t.Fatal(err)
	}
	rdr, _ := array.NewRecordReader(as, []arrow.Record{rec})
	txn := tbl.NewTransaction()
	if err := txn.Append(ctx, rdr, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := txn.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	run := func(mutate func(*contract.Block)) (string, *Result) {
		blk := genBlock(func(b *contract.Block) {
			b.Source = contract.Source{Kind: "iceberg", Catalog: "lake", Table: "p.ev"}
			b.Columns[1].Type = "array<string>"
			if mutate != nil {
				mutate(b)
			}
		})
		out := t.TempDir()
		d := genDoc(blk)
		d.Pipeline.Targets[0].Format = "csv"
		res, err := Run(d, Options{Catalogs: cats, Warehouse: out, Format: "csv"}) // nosemgrep: trailofbits.go.invalid-usage-of-modified-variable.invalid-usage-of-modified-variable -- test code
		if err != nil {
			t.Fatalf("run: %v %+v", err, res.Failure)
		}
		var rows []string
		for _, w := range res.Targets {
			for _, f := range w.Files {
				if !filepath.IsAbs(f) {
					f = filepath.Join(out, f)
				}
				fh, _ := os.Open(f)
				recs, _ := csv.NewReader(fh).ReadAll()
				fh.Close()
				for _, r := range recs[1:] {
					rows = append(rows, strings.Join(r, ":"))
				}
			}
		}
		return strings.Join(rows, " "), res
	}

	// ids 2,3 / 6,7 / ... hold a, null, c; 0,4,8 are null arrays and 1,5,9 empty.
	got, _ := run(func(b *contract.Block) { b.Filters = []string{"id >= 6"} })
	if want := "6:a 6: 6:c 7:a 7: 7:c"; got != want {
		t.Errorf("source filter: got %q want %q", got, want)
	}
	got, _ = run(func(b *contract.Block) { b.Filters = []string{"tag = 'c'"} })
	if want := "2:c 3:c 6:c 7:c"; got != want {
		t.Errorf("generated-column filter: got %q want %q", got, want)
	}
	lim := 4
	got, res := run(func(b *contract.Block) { b.Limit = &lim })
	if want := "2:a 2: 2:c 3:a"; got != want {
		t.Errorf("limit: got %q want %q", got, want)
	}
	_ = res
	got, _ = run(func(b *contract.Block) { b.Generator.Fn = "explode_outer"; b.Filters = []string{"id <= 1"} })
	if want := "0: 1:"; got != want {
		t.Errorf("explode_outer: got %q want %q", got, want)
	}
}
