package runner

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/sources"
)

// A wide scalar_wide-style output has list<string>, int32, boolean, timestamp,
// double and all-null columns side by side. A document that keeps every column
// without declaring a type reads them all as text; the list column used to come
// back as a list under a field that said string, and the writers, trusting the
// field, took d.Text[from:to] of a column whose cells live in a child run:
// "slice bounds out of range [:n] with capacity 0" on the first batch.
func TestAnUntypedKeepOfEveryColumnKindRoundTripsThroughBothWriters(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	lake := sources.Catalogs{
		"lake": {Kind: "hadoop", Warehouse: filepath.Join(dir, "lake"), Access: "readwrite"},
		"out":  {Kind: "hadoop", Warehouse: filepath.Join(dir, "out"), Access: "readwrite"},
	}
	for _, d := range []string{"lake", "out", "landed"} {
		if err := os.MkdirAll(filepath.Join(dir, d), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	cat, _, err := lake.OpenForWrite(ctx, "lake")
	if err != nil {
		t.Fatal(err)
	}
	pt := iceberg.PrimitiveTypes
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: pt.Int64},
		iceberg.NestedField{ID: 2, Name: "n32", Type: pt.Int32},
		iceberg.NestedField{ID: 3, Name: "flag", Type: pt.Bool},
		iceberg.NestedField{ID: 4, Name: "tags", Type: &iceberg.ListType{ElementID: 10, Element: pt.String}},
		iceberg.NestedField{ID: 5, Name: "score", Type: pt.Float64},
		iceberg.NestedField{ID: 6, Name: "at", Type: pt.TimestampTz},
		iceberg.NestedField{ID: 7, Name: "nothing", Type: pt.String},
		iceberg.NestedField{ID: 8, Name: "name", Type: pt.String},
		iceberg.NestedField{ID: 9, Name: "nums", Type: &iceberg.ListType{ElementID: 11, Element: pt.Int64}},
	)
	if err := cat.CreateNamespace(ctx, icetable.Identifier{"fn"}, nil); err != nil {
		t.Fatal(err)
	}
	tbl, err := cat.CreateTable(ctx, icetable.Identifier{"fn", "wide"}, schema)
	if err != nil {
		t.Fatal(err)
	}
	nf := func(n string, ty arrow.DataType) arrow.Field { return arrow.Field{Name: n, Type: ty, Nullable: true} }
	as := arrow.NewSchema([]arrow.Field{
		nf("id", arrow.PrimitiveTypes.Int64), nf("n32", arrow.PrimitiveTypes.Int32),
		nf("flag", arrow.FixedWidthTypes.Boolean), nf("tags", arrow.ListOf(arrow.BinaryTypes.String)),
		nf("score", arrow.PrimitiveTypes.Float64), nf("at", arrow.FixedWidthTypes.Timestamp_us),
		nf("nothing", arrow.BinaryTypes.String), nf("name", arrow.BinaryTypes.String),
		nf("nums", arrow.ListOf(arrow.PrimitiveTypes.Int64)),
	}, nil)
	const rows = 3000
	b := array.NewRecordBuilder(memory.DefaultAllocator, as)
	tags := b.Field(3).(*array.ListBuilder)
	tv := tags.ValueBuilder().(*array.StringBuilder)
	nums := b.Field(8).(*array.ListBuilder)
	nv := nums.ValueBuilder().(*array.Int64Builder)
	for i := 0; i < rows; i++ {
		b.Field(0).(*array.Int64Builder).Append(int64(i))
		b.Field(1).(*array.Int32Builder).Append(int32(i % 100))
		b.Field(2).(*array.BooleanBuilder).Append(i%3 == 0)
		if i%17 == 0 {
			tags.AppendNull()
		} else {
			tags.Append(true)
			for j := 0; j < i%4; j++ {
				tv.Append(fmt.Sprintf("t%d", j))
			}
		}
		b.Field(4).(*array.Float64Builder).Append(float64(i%97) / 3)
		b.Field(5).(*array.TimestampBuilder).Append(arrow.Timestamp(1_700_000_000_000_000 + int64(i)*1_000_000))
		b.Field(6).(*array.StringBuilder).AppendNull()
		b.Field(7).(*array.StringBuilder).Append(fmt.Sprintf("name-%d", i%50))
		nums.Append(true)
		for j := 0; j < i%3; j++ {
			nv.Append(int64(i + j))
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
	if _, err := txn.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	rdr.Release()
	rec.Release()

	names := []string{"id", "n32", "flag", "tags", "score", "at", "nothing", "name", "nums"}
	var cols []string
	for _, n := range names {
		cols = append(cols, fmt.Sprintf(`{"name": %q, "keep": true}`, n))
	}
	docPath := filepath.Join(dir, "d.json")
	docText := `{"version":"1.7","pipeline":{"name":"wide","blocks":[{"name":"df_in",
	  "source":{"kind":"iceberg","catalog":"lake","table":"fn.wide"},"columns":[` + strings.Join(cols, ",") + `]}],
	  "joins":[{"name":"df_f","type":"passthrough","left":"df_in","filters":["id < 2500"]}],
	  "targets":[
	   {"block":"df_f","catalog":"out","format":"iceberg","table":"out.rt","load":{"mode":"overwrite","strategy":"table"}},
	   {"block":"df_f","format":"parquet","table":"rtp","load":{"mode":"overwrite","strategy":"table"}}]}}`
	if err := os.WriteFile(docPath, []byte(docText), 0o644); err != nil {
		t.Fatal(err)
	}
	doc, err := contract.LoadDocument(docPath)
	if err != nil {
		t.Fatal(err)
	}
	res, err := Run(doc, Options{Catalogs: lake, Warehouse: filepath.Join(dir, "landed"), Format: "parquet", Ctx: ctx, TargetWriters: 2})
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != "succeeded" {
		t.Fatalf("status=%s failure=%+v", res.Status, res.Failure)
	}

	read := func(cat, table string, typed bool) []string {
		var cs []contract.Column
		for _, n := range names {
			cs = append(cs, contract.Column{Name: n, Keep: true})
		}
		if typed {
			cs = nil
		}
		s, err := sources.Open(contract.Source{Kind: "iceberg", Catalog: cat, Table: table}, cs, nil, lake, sources.ReadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		f, err := frame.Collect(s.Batches)
		if err != nil {
			t.Fatal(err)
		}
		for i, fl := range f.Fields {
			if got := f.Col(i).Kind(); got != fl.Kind {
				t.Fatalf("%s.%s: field says %v, column holds %v", table, fl.Name, fl.Kind, got)
			}
		}
		var out []string
		row := make([]frame.Value, f.NumCols())
		for r := 0; r < f.NumRows(); r++ {
			f.RowInto(r, row)
			var sb strings.Builder
			for _, v := range row {
				if v.Null {
					sb.WriteString("<null>|")
				} else {
					sb.WriteString(v.String() + "|")
				}
			}
			out = append(out, sb.String())
		}
		return out
	}
	// The expectation is the source read as text, restricted to the filter.
	want := read("lake", "fn.wide", false)[:2500]
	got := read("out", "out.rt", false)
	if len(got) != len(want) {
		t.Fatalf("round trip has %d rows, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("row %d: got %q, want %q", i, got[i], want[i])
		}
	}
	parts, _ := filepath.Glob(filepath.Join(dir, "landed", "rtp", "*.parquet"))
	if len(parts) == 0 {
		t.Fatal("the Parquet target wrote no files")
	}
	var parquetRows int64
	for _, p := range parts {
		pf, err := file.OpenParquetFile(p, false)
		if err != nil {
			t.Fatal(err)
		}
		parquetRows += pf.NumRows()
		pf.Close()
	}
	if parquetRows != 2500 {
		t.Fatalf("the Parquet target holds %d rows, want 2500", parquetRows)
	}
	if !strings.Contains(want[1], "[") && !strings.Contains(want[1], "t0") {
		t.Fatalf("the list column did not render as text: %q", want[1])
	}
}
