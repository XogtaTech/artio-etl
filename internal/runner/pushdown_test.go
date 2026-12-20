package runner

import (
	"context"
	"encoding/csv"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/sources"
)

// A block filter reaches the source, and the Iceberg scan can state only some
// shapes of it. What it cannot state — arithmetic, a CASE, a LIKE with a
// leading wildcard, a timestamp compared with text — must still be applied,
// by the engine, on the rows the scan returns; the run must neither fail nor
// return rows the filter excludes.
func TestABlockFilterTheIcebergScanCannotStateIsAppliedByTheEngine(t *testing.T) {
	ctx := context.Background()
	lake := t.TempDir()
	cats := sources.Catalogs{"lake": {Kind: "hadoop", Warehouse: lake, Access: "readwrite"}}
	cat, _, err := cats.OpenForWrite(ctx, "lake")
	if err != nil {
		t.Fatal(err)
	}
	if err := cat.CreateNamespace(ctx, icetable.Identifier{"p"}, nil); err != nil {
		t.Fatal(err)
	}
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 2, Name: "i", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 3, Name: "s", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 4, Name: "ts", Type: iceberg.PrimitiveTypes.TimestampTz},
	)
	as := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "i", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "s", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "ts", Type: arrow.FixedWidthTypes.Timestamp_us, Nullable: true},
	}, nil)

	// The same rows, kept in Go, are the expected answers.
	type row struct {
		id    int64
		i     int64
		iNull bool
		s     string
		sNull bool
		ts    time.Time
	}
	words := []string{"alpha", "beta", "gamma", "delta", "extra", "beta"}
	base := time.Date(2026, 4, 30, 12, 0, 0, 0, time.UTC)
	var rows []row
	b := array.NewRecordBuilder(memory.DefaultAllocator, as)
	for r := 0; r < 40; r++ {
		x := row{id: int64(r), i: int64((r*7)%30 - 10), iNull: r%7 == 3, s: words[r%len(words)], sNull: r%9 == 4,
			ts: base.Add(time.Duration(r) * 5 * time.Hour)}
		rows = append(rows, x)
		b.Field(0).(*array.Int64Builder).Append(x.id)
		if x.iNull {
			b.Field(1).(*array.Int64Builder).AppendNull()
		} else {
			b.Field(1).(*array.Int64Builder).Append(x.i)
		}
		if x.sNull {
			b.Field(2).(*array.StringBuilder).AppendNull()
		} else {
			b.Field(2).(*array.StringBuilder).Append(x.s)
		}
		b.Field(3).(*array.TimestampBuilder).Append(arrow.Timestamp(x.ts.UnixMicro()))
	}
	rec := b.NewRecord()
	b.Release()
	tbl, err := cat.CreateTable(ctx, icetable.Identifier{"p", "events"}, schema)
	if err != nil {
		t.Fatal(err)
	}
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

	cutoff := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)
	cases := []struct {
		name    string
		filters []string
		limit   int
		keep    func(x row) bool
	}{
		{"pushable only", []string{"i > 3 AND s != 'beta'"},
			0, func(x row) bool { return !x.iNull && x.i > 3 && !x.sNull && x.s != "beta" }},
		{"arithmetic", []string{"i + 1 < 5"},
			0, func(x row) bool { return !x.iNull && x.i+1 < 5 }},
		{"pushable and arithmetic", []string{"i > -5 AND i * 2 < 20 AND s IN ('alpha', 'beta')"},
			0, func(x row) bool {
				return !x.iNull && x.i > -5 && x.i*2 < 20 && !x.sNull && (x.s == "alpha" || x.s == "beta")
			}},
		{"timestamp against text", []string{"ts >= '2026-05-01' AND s != 'gamma'"},
			0, func(x row) bool { return !x.ts.Before(cutoff) && !x.sNull && x.s != "gamma" }},
		{"leading wildcard", []string{"s LIKE '%ta'"},
			0, func(x row) bool { return !x.sNull && (x.s == "beta" || x.s == "delta") }},
		{"case", []string{"CASE WHEN i > 5 THEN 1 ELSE 0 END = 1"},
			0, func(x row) bool { return !x.iNull && x.i > 5 }},
		{"function", []string{"upper(s) = 'ALPHA'"},
			0, func(x row) bool { return !x.sNull && x.s == "alpha" }},
		{"null is never equal", []string{"i = NULL OR s = 'extra'"},
			0, func(x row) bool { return !x.sNull && x.s == "extra" }},
		{"not in keeps no null", []string{"i NOT IN (1, 2, 3) AND i + 0 >= -10"},
			0, func(x row) bool { return !x.iNull && x.i != 1 && x.i != 2 && x.i != 3 }},
		{"two filters", []string{"i > 0", "s LIKE '%a'"},
			0, func(x row) bool {
				return !x.iNull && x.i > 0 && !x.sNull && (x.s == "alpha" || x.s == "beta" || x.s == "gamma" || x.s == "delta" || x.s == "extra") && x.s[len(x.s)-1] == 'a'
			}},
	}
	for ci, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			doc := &contract.Document{Version: "1.4", Pipeline: contract.Pipeline{
				Name: "pushdown_" + strconv.Itoa(ci),
				Blocks: []contract.Block{{
					Name:    "ev",
					Source:  contract.Source{Kind: "iceberg", Catalog: "lake", Table: "p.events"},
					Columns: []contract.Column{col("id", "bigint"), col("i", "bigint"), col("s", "string"), col("ts", "timestamp")},
					Filters: c.filters,
				}},
				Targets: []contract.Target{target("ev", "out.kept")},
			}}
			out := t.TempDir()
			res, err := Run(doc, Options{Catalogs: cats, Warehouse: out, Format: "csv"}) // nosemgrep: trailofbits.go.invalid-usage-of-modified-variable.invalid-usage-of-modified-variable -- test code
			if err != nil {
				t.Fatalf("run: %v (failure %+v)", err, res.Failure)
			}
			if res.Status != "succeeded" {
				t.Fatalf("status %s: %+v", res.Status, res.Failure)
			}
			var want []int64
			for _, x := range rows {
				if c.keep(x) {
					want = append(want, x.id)
				}
			}
			if len(want) == 0 {
				t.Fatal("the case keeps nothing, so it proves nothing")
			}
			got := keptIDs(t, res, out)
			if fmt.Sprint(got) != fmt.Sprint(want) {
				t.Errorf("filters %q kept ids %v, want %v", c.filters, got, want)
			}
		})
	}

	t.Run("a row limit counts the rows the filter keeps", func(t *testing.T) {
		limit := 3
		doc := &contract.Document{Version: "1.4", Pipeline: contract.Pipeline{
			Name: "pushdown_limit",
			Blocks: []contract.Block{{
				Name:    "ev",
				Source:  contract.Source{Kind: "iceberg", Catalog: "lake", Table: "p.events"},
				Columns: []contract.Column{col("id", "bigint"), col("i", "bigint"), col("s", "string"), col("ts", "timestamp")},
				Filters: []string{"i + 0 > 5"},
				Limit:   &limit,
			}},
			Targets: []contract.Target{target("ev", "out.kept")},
		}}
		out := t.TempDir()
		res, err := Run(doc, Options{Catalogs: cats, Warehouse: out, Format: "csv"})
		if err != nil {
			t.Fatal(err)
		}
		if got := keptIDs(t, res, out); len(got) != 3 {
			t.Errorf("limit 3 returned %v", got)
		}
	})
}

// keptIDs reads the id column back from what the target wrote.
func keptIDs(t *testing.T, res *Result, dir string) []int64 {
	t.Helper()
	var ids []int64
	for _, w := range res.Targets {
		for _, f := range w.Files {
			if !filepath.IsAbs(f) {
				f = filepath.Join(dir, f)
			}
			fh, err := os.Open(f)
			if err != nil {
				t.Fatal(err)
			}
			recs, err := csv.NewReader(fh).ReadAll()
			fh.Close()
			if err != nil {
				t.Fatal(err)
			}
			for _, r := range recs[1:] {
				id, err := strconv.ParseInt(r[0], 10, 64)
				if err != nil {
					t.Fatal(err)
				}
				ids = append(ids, id)
			}
		}
	}
	return ids
}
