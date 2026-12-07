// Command explodebench measures a streaming explode end to end through the
// runner: an Iceberg table of ids and arrays is read, expanded a batch at a
// time, and written to Parquet, without the run holding either side.
//
//	explodebench build <lake> <rows>   write the table (separate process, so
//	                                   its memory is not the run's)
//	explodebench run <lake> <out> [fn] run the pipeline, report rows/s and peak RSS
package main

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"strconv"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"
	"golang.org/x/sys/unix"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/runner"
	"github.com/xogtatech/artio-etl/internal/sources"
)

func main() {
	if len(os.Args) < 4 {
		fmt.Fprintln(os.Stderr, "usage: explodebench build <lake> <rows> | run <lake> <out> [fn]")
		os.Exit(2)
	}
	lake := os.Args[2]
	cats := sources.Catalogs{"lake": {Kind: "hadoop", Warehouse: lake, Access: "readwrite"}}
	switch os.Args[1] {
	case "build":
		rows, _ := strconv.Atoi(os.Args[3])
		build(cats, rows)
	case "run":
		fn := "explode"
		if len(os.Args) > 4 {
			fn = os.Args[4]
		}
		run(cats, os.Args[3], fn)
	}
}

func build(cats sources.Catalogs, rows int) {
	ctx := context.Background()
	cat, _, err := cats.OpenForWrite(ctx, "lake")
	check(err)
	check(cat.CreateNamespace(ctx, icetable.Identifier{"p"}, nil))
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 3, Name: "vals", Type: &iceberg.ListType{ElementID: 4, Element: iceberg.PrimitiveTypes.Int64}},
	)
	as := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "vals", Type: arrow.ListOf(arrow.PrimitiveTypes.Int64), Nullable: true},
	}, nil)
	tbl, err := cat.CreateTable(ctx, icetable.Identifier{"p", "ev"}, schema)
	check(err)
	const chunk = 250_000
	for start := 0; start < rows; start += chunk {
		b := array.NewRecordBuilder(memory.DefaultAllocator, as)
		ids, names, lists := b.Field(0).(*array.Int64Builder), b.Field(1).(*array.StringBuilder), b.Field(2).(*array.ListBuilder)
		vb := lists.ValueBuilder().(*array.Int64Builder)
		for i := start; i < min(start+chunk, rows); i++ {
			ids.Append(int64(i))
			names.Append(fmt.Sprintf("name-%09d", i))
			switch i % 10 {
			case 0:
				lists.AppendNull()
			case 1:
				lists.Append(true)
			default:
				lists.Append(true)
				for j := 0; j < i%9; j++ { // 0..8 elements, 3.4 on average over the rest
					vb.Append(int64(i*10 + j))
				}
			}
		}
		rec := b.NewRecord()
		rdr, err := array.NewRecordReader(as, []arrow.Record{rec})
		check(err)
		txn := tbl.NewTransaction()
		check(txn.Append(ctx, rdr, nil))
		_, err = txn.Commit(ctx)
		check(err)
		rdr.Release()
		rec.Release()
		b.Release()
		tbl, err = cat.LoadTable(ctx, icetable.Identifier{"p", "ev"})
		check(err)
	}
}

func run(cats sources.Catalogs, out, fn string) {
	gen := &contract.Generator{Fn: fn, Column: "vals", As: []string{"v"}, DropInput: true}
	if fn == "posexplode" || fn == "posexplode_outer" {
		gen.As = []string{"pos", "v"}
	}
	doc := &contract.Document{Version: "1.7", Pipeline: contract.Pipeline{
		Name: "explodebench",
		Blocks: []contract.Block{{
			Name:   "ev",
			Source: contract.Source{Kind: "iceberg", Catalog: "lake", Table: "p.ev"},
			Columns: []contract.Column{
				{Name: "id", Type: "bigint", Keep: true},
				{Name: "name", Type: "string", Keep: true},
				{Name: "vals", Type: "array<bigint>", Keep: true},
			},
			Generator: gen,
		}},
		Targets: []contract.Target{{Block: "ev", Table: "out", Format: "parquet", Load: contract.Load{Mode: "overwrite"}}},
	}}
	if fn == "none" { // the baseline: the same read and write, nothing expanded
		doc.Pipeline.Blocks[0].Generator = nil
		doc.Pipeline.Blocks[0].Columns = doc.Pipeline.Blocks[0].Columns[:2]
	}
	if fn == "passlist" { // read and write the array untouched
		doc.Pipeline.Blocks[0].Generator = nil
	}
	start := time.Now()
	res, err := runner.Run(doc, runner.Options{Catalogs: cats, Warehouse: out, Format: "parquet"})
	check(err)
	el := time.Since(start)
	var ru unix.Rusage
	_ = unix.Getrusage(unix.RUSAGE_SELF, &ru)
	rowsOut := 0
	for _, w := range res.Targets {
		rowsOut += w.RowCount
	}
	fmt.Printf("%s: status=%s read-rows=%d output-rows=%d elapsed=%.2fs in-rows/s=%.0f out-rows/s=%.0f peakRSS=%dMB gomaxprocs=%d\n",
		fn, res.Status, res.RowsRead["ev"], rowsOut, el.Seconds(),
		float64(res.RowsRead["ev"])/el.Seconds(), float64(rowsOut)/el.Seconds(),
		ru.Maxrss/1024/1024, runtime.GOMAXPROCS(0))
}

func check(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
