package runner

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime/pprof"
	"strconv"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icecatalog "github.com/xogtatech/artio-ingest/third_party/iceberg-go/catalog"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/quality"
	"github.com/xogtatech/artio-etl/internal/sources"
)

// The gaps analysis: the daily shapes, end to end through Run, on this
// machine, with a profile each.
//
// Everything a pipeline does between a source and a target has an operator
// benchmark somewhere in this repository, and the operator benchmarks say the
// join and the aggregate are now ahead of DuckDB. A pipeline is not an
// operator. It reads a table through a catalog, projects and transforms,
// filters, windows, gates, joins, aggregates and writes, and the time it takes
// is the sum of those with the stages overlapping or not. This test runs five
// documents that between them cover the daily shapes over generated Iceberg
// tables in a hadoop catalog, which needs nothing but a directory, and prints
// what each cost. scripts/duckdb_gaps.py runs the same five over the same
// Parquet files, and the two together are the gap.
//
// It runs only when ARTIO_GAPS_ROWS is set, because at a useful size it takes
// a minute and a few gigabytes. ARTIO_GAPS_DIR keeps the warehouse and the
// profiles where the DuckDB half and pprof can find them; without it a temp
// directory is used and removed.
//
//	ARTIO_GAPS_ROWS=5000000 ARTIO_GAPS_DIR=/tmp/gaps go test ./internal/runner/ -run Gaps -v -count=1 -timeout 30m
func TestGapsThroughTheRunner(t *testing.T) {
	rowsEnv := os.Getenv("ARTIO_GAPS_ROWS")
	if rowsEnv == "" {
		t.Skip("set ARTIO_GAPS_ROWS to run the gaps analysis")
	}
	n, err := strconv.Atoi(rowsEnv)
	if err != nil || n < 1 {
		t.Fatalf("ARTIO_GAPS_ROWS=%q is not a row count", rowsEnv)
	}
	dir := os.Getenv("ARTIO_GAPS_DIR")
	if dir == "" {
		dir = t.TempDir()
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	writers, _ := strconv.Atoi(os.Getenv("ARTIO_GAPS_WRITERS"))

	lake := filepath.Join(dir, "lake")
	if err := os.MkdirAll(lake, 0o755); err != nil {
		t.Fatal(err)
	}
	cats := sources.Catalogs{"lake": {Kind: "hadoop", Warehouse: lake, Access: "readwrite"}}
	built := time.Now()
	writeGapsTables(t, cats, n)
	t.Logf("tables: %d events, %d customers, built in %v under %s", n, n/20, time.Since(built).Round(time.Millisecond), lake)

	type shape struct {
		name string
		doc  *contract.Document
	}
	shapes := []shape{
		{"copy", gapsCopy()},
		{"transforms", gapsTransforms()},
		{"window", gapsWindow()},
		{"quality", gapsQuality()},
		{"join_agg", gapsJoinAgg()},
	}
	tsv, err := os.Create(filepath.Join(dir, "gaps-go.tsv"))
	if err != nil {
		t.Fatal(err)
	}
	defer tsv.Close()
	fmt.Fprintln(tsv, "shape\trows_in\trows_out\tms\trows_per_s")
	for _, sh := range shapes {
		out := filepath.Join(dir, "out", sh.name)
		os.RemoveAll(out)
		prof, err := os.Create(filepath.Join(dir, sh.name+".prof"))
		if err != nil {
			t.Fatal(err)
		}
		opts := Options{
			Catalogs: cats, Warehouse: out, Format: "parquet", TargetWriters: writers,
		}
		if err := pprof.StartCPUProfile(prof); err != nil {
			t.Fatal(err)
		}
		started := time.Now()
		res, err := Run(sh.doc, opts)
		took := time.Since(started)
		pprof.StopCPUProfile()
		prof.Close()
		if err != nil {
			t.Fatalf("%s: %v", sh.name, err)
		}
		if testing.Verbose() {
			t.Logf("%s: status=%s failure=%+v skipped=%v nodes=%v targets=%d", sh.name, res.Status, res.Failure, res.Skipped, res.Nodes, len(res.Targets))
		}
		rowsOut := 0
		for _, w := range res.Targets {
			rowsOut += w.RowCount
		}
		for _, w := range res.DeadLetter {
			rowsOut += w.RowCount
		}
		line := fmt.Sprintf("%s\t%d\t%d\t%d\t%.0f", sh.name, n, rowsOut, took.Milliseconds(),
			float64(n)/took.Seconds())
		fmt.Fprintln(tsv, line)
		t.Logf("gap %-10s rows_in=%-9d rows_out=%-9d %8v  %s", sh.name, n, rowsOut,
			took.Round(time.Millisecond), filepath.Join(dir, sh.name+".prof"))
	}
}

// writeGapsTables creates bench.events (n rows) and bench.customers (n/20) in
// the lake catalog. Every twentieth email is null, every fortieth amount is
// null, updated_at advances with a stride so each customer has many events
// out of order, and regions cycle through eight values.
func writeGapsTables(t *testing.T, cats sources.Catalogs, n int) {
	t.Helper()
	ctx := context.Background()
	cat, _, err := cats.OpenForWrite(ctx, "lake")
	if err != nil {
		t.Fatalf("open catalog: %v", err)
	}
	if err := cat.CreateNamespace(ctx, icetable.Identifier{"bench"}, nil); err != nil {
		t.Fatalf("create namespace: %v", err)
	}
	regions := []string{"US", "EU", "APAC", "LATAM", "MEA", "UK", "CA", "ANZ"}
	customers := max(n/20, 1)

	eventsSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "event_id", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 2, Name: "cust_id", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 3, Name: "amount_cents", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 4, Name: "updated_at", Type: iceberg.PrimitiveTypes.TimestampTz},
		iceberg.NestedField{ID: 5, Name: "region", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 6, Name: "email", Type: iceberg.PrimitiveTypes.String},
	)
	eventsArrow := arrow.NewSchema([]arrow.Field{
		{Name: "event_id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "cust_id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "amount_cents", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "updated_at", Type: arrow.FixedWidthTypes.Timestamp_us, Nullable: true},
		{Name: "region", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "email", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()
	writeGapsTable(t, cat, "events", eventsSchema, eventsArrow, n, func(b *array.RecordBuilder, lo, hi int) {
		m := hi - lo
		ids := make([]int64, m)
		custs := make([]int64, m)
		amounts := make([]int64, m)
		amountValid := make([]bool, m)
		ts := make([]arrow.Timestamp, m)
		regs := make([]string, m)
		emails := make([]string, m)
		emailValid := make([]bool, m)
		for j := 0; j < m; j++ {
			i := lo + j
			ids[j] = int64(i)
			custs[j] = int64((i * 7919) % customers)
			amounts[j] = int64(i%100000) - 50000
			amountValid[j] = i%40 != 0
			ts[j] = arrow.Timestamp(base + int64((i*7919)%(365*86400))*1_000_000 + int64(i/(365*86400)))
			regs[j] = regions[i%len(regions)]
			emails[j] = "User" + strconv.Itoa(i) + "@Example.COM"
			emailValid[j] = i%20 != 0
		}
		b.Field(0).(*array.Int64Builder).AppendValues(ids, nil)
		b.Field(1).(*array.Int64Builder).AppendValues(custs, nil)
		b.Field(2).(*array.Int64Builder).AppendValues(amounts, amountValid)
		b.Field(3).(*array.TimestampBuilder).AppendValues(ts, nil)
		b.Field(4).(*array.StringBuilder).AppendValues(regs, nil)
		b.Field(5).(*array.StringBuilder).AppendValues(emails, emailValid)
	})

	custSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "cust_id", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 2, Name: "home_region", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 3, Name: "balance", Type: iceberg.PrimitiveTypes.Float64},
		iceberg.NestedField{ID: 4, Name: "segment", Type: iceberg.PrimitiveTypes.String},
	)
	custArrow := arrow.NewSchema([]arrow.Field{
		{Name: "cust_id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "home_region", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "balance", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
		{Name: "segment", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	segments := []string{"retail", "premier", "business", "private"}
	writeGapsTable(t, cat, "customers", custSchema, custArrow, customers, func(b *array.RecordBuilder, lo, hi int) {
		m := hi - lo
		ids := make([]int64, m)
		regs := make([]string, m)
		bal := make([]float64, m)
		segs := make([]string, m)
		for j := 0; j < m; j++ {
			i := lo + j
			ids[j] = int64(i)
			regs[j] = regions[(i/3)%len(regions)]
			bal[j] = float64(i%1_000_000)/100 - 2500
			segs[j] = segments[i%len(segments)]
		}
		b.Field(0).(*array.Int64Builder).AppendValues(ids, nil)
		b.Field(1).(*array.StringBuilder).AppendValues(regs, nil)
		b.Field(2).(*array.Float64Builder).AppendValues(bal, nil)
		b.Field(3).(*array.StringBuilder).AppendValues(segs, nil)
	})
}

// writeGapsTable creates one table and appends n rows to it in records of a
// million, filled by fill.
func writeGapsTable(
	t *testing.T, cat icecatalog.Catalog, name string, schema *iceberg.Schema, as *arrow.Schema, n int,
	fill func(b *array.RecordBuilder, lo, hi int),
) {
	t.Helper()
	ctx := context.Background()
	// ARTIO_GAPS_TARGET_BYTES lowers write.target-file-size-bytes so a small
	// lake rolls to several data files, as a 50M-row lake does at the default.
	var createOpts []icecatalog.CreateTableOpt
	if v := os.Getenv("ARTIO_GAPS_TARGET_BYTES"); v != "" {
		createOpts = append(createOpts, icecatalog.WithProperties(iceberg.Properties{"write.target-file-size-bytes": v}))
	}
	tbl, err := cat.CreateTable(ctx, icetable.Identifier{"bench", name}, schema, createOpts...)
	if err != nil {
		t.Fatalf("create %s: %v", name, err)
	}
	const chunk = 1 << 20
	var recs []arrow.Record
	for lo := 0; lo < n; lo += chunk {
		hi := min(lo+chunk, n)
		b := array.NewRecordBuilder(memory.DefaultAllocator, as)
		fill(b, lo, hi)
		recs = append(recs, b.NewRecord())
		b.Release()
	}
	rdr, err := array.NewRecordReader(as, recs)
	if err != nil {
		t.Fatal(err)
	}
	txn := tbl.NewTransaction()
	if err := txn.Append(ctx, rdr, nil); err != nil {
		t.Fatalf("append %s: %v", name, err)
	}
	rdr.Release()
	for _, r := range recs {
		r.Release()
	}
	if _, err := txn.Commit(ctx); err != nil {
		t.Fatalf("commit %s: %v", name, err)
	}
}

func gapsEvents(cols ...contract.Column) contract.Block {
	return contract.Block{
		Name:    "df_events",
		Source:  contract.Source{Kind: "iceberg", Catalog: "lake", Table: "bench.events"},
		Columns: cols,
	}
}

func col(name, typ string) contract.Column { return contract.Column{Name: name, Type: typ, Keep: true} }

var gapsEventColumns = []contract.Column{
	col("event_id", "bigint"), col("cust_id", "bigint"), col("amount_cents", "bigint"),
	col("updated_at", "timestamp"), col("region", "string"), col("email", "string"),
}

func gapsDoc(name string, blocks []contract.Block, joins []contract.Join, targets []contract.Target) *contract.Document {
	return &contract.Document{Version: "1.4", Pipeline: contract.Pipeline{
		Name: name, Blocks: blocks, Joins: joins, Targets: targets,
	}}
}

func target(block, table string) contract.Target {
	return contract.Target{Block: block, Table: table, Load: contract.Load{Mode: "overwrite"}}
}

// copy: read every column, write every column. The floor the others sit on.
func gapsCopy() *contract.Document {
	return gapsDoc("gaps_copy",
		[]contract.Block{gapsEvents(gapsEventColumns...)},
		nil, []contract.Target{target("df_events", "out.events_copy")})
}

// transforms: three scalar transforms in the projection.
func gapsTransforms() *contract.Document {
	cols := []contract.Column{
		col("event_id", "bigint"), col("cust_id", "bigint"),
		{Name: "amount_cents", Type: "bigint", Keep: true, Transform: &contract.Transform{Fn: "abs"}},
		col("updated_at", "timestamp"),
		{Name: "region", Type: "string", Keep: true, Transform: &contract.Transform{Fn: "upper"}},
		{Name: "email", Type: "string", Keep: true, Transform: &contract.Transform{Fn: "lower"}},
	}
	return gapsDoc("gaps_transforms",
		[]contract.Block{gapsEvents(cols...)},
		nil, []contract.Target{target("df_events", "out.events_transformed")})
}

// window: rank per customer by recency, keep the latest. The dedup pattern.
func gapsWindow() *contract.Document {
	cols := append(append([]contract.Column{}, gapsEventColumns...), contract.Column{
		Name: "updated_at", Type: "timestamp", Alias: "recency_rank", Keep: true,
		Transform: &contract.Transform{Fn: "rank", Window: &contract.Window{
			PartitionBy: []string{"cust_id"},
			OrderBy:     []contract.WindowOrder{{Column: "updated_at", Desc: true}},
		}},
	})
	return gapsDoc("gaps_window",
		[]contract.Block{gapsEvents(cols...)},
		[]contract.Join{{Name: "latest_only", Left: "df_events", Type: "passthrough", Filters: []string{"recency_rank = 1"}}},
		[]contract.Target{target("latest_only", "out.events_latest")})
}

// quality: a notNull gate on email quarantining the rows that fail it.
func gapsQuality() *contract.Document {
	b := gapsEvents(gapsEventColumns...)
	b.Quality = &quality.Spec{
		DeadLetter: quality.DeadLetter{Table: "quarantine.events_rejected"},
		OnFailure:  "quarantine",
		Columns:    []quality.ColumnRule{{Column: "email", Kind: "notNull"}},
	}
	return gapsDoc("gaps_quality",
		[]contract.Block{b},
		nil, []contract.Target{target("df_events", "out.events_clean")})
}

// join_agg: events joined to customers, rolled up by home region.
func gapsJoinAgg() *contract.Document {
	events := gapsEvents(col("cust_id", "bigint"), col("amount_cents", "bigint"))
	customers := contract.Block{
		Name:   "df_customers",
		Source: contract.Source{Kind: "iceberg", Catalog: "lake", Table: "bench.customers"},
		Columns: []contract.Column{
			col("cust_id", "bigint"), col("home_region", "string"), col("balance", "double"),
		},
	}
	return gapsDoc("gaps_join_agg",
		[]contract.Block{events, customers},
		[]contract.Join{{
			Name: "df_rollup", Left: "df_events", Right: "df_customers", Type: "inner",
			Using:   []string{"cust_id"},
			GroupBy: []string{"home_region"},
			Aggregates: []contract.Aggregate{
				{Column: "amount_cents", Fn: "sum", Alias: "total_cents"},
				{Column: "balance", Fn: "avg", Alias: "avg_balance"},
				{Column: "cust_id", Fn: "count", Alias: "events"},
			},
			Having: []string{"events > 0"},
		}},
		[]contract.Target{target("df_rollup", "out.rollup_by_region")})
}
