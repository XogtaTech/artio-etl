package runner

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime/pprof"
	"runtime/trace"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/xogtatech/snook-etl/internal/contract"
	"github.com/xogtatech/snook-etl/internal/memory"
	"github.com/xogtatech/snook-etl/internal/sources"
)

// The Go engine's half of the fifth round's measurement
// (scripts/rivals5m_run.sh, docs/COMPARISON-20261104.md).
//
// The documents are the committed JSON files under bench/rivals5m/docs, read
// the way `snook-etl run` reads them (contract.Parse), not the Go builders the
// fourth round ran: the PySpark engine runs the same bytes. One process runs
// one shape; the first of R5M_REPS runs is the warm-up the report discards.
// Each rep starts from an empty `out` catalog; a shape with several documents
// (scd2: the initial load, then the change batch) runs them in order against
// the same target and times each.
//
//	R5M_NAME     shape name
//	R5M_DOCS     comma-separated document files, run in order
//	R5M_LAKE     warehouse of the input catalog "lake"
//	R5M_OUT      warehouse of the output catalog "out" (emptied before each rep)
//	R5M_CONN     a connections file (optional)
//	R5M_ENGINE   label written to the TSV (go4w, go4w-r4 ...)
//	R5M_TSV      file the result lines are appended to
//	R5M_REPS, R5M_WRITERS, R5M_READERS, R5M_CPUPROFILE (a directory)
//	R5M_TRACE    a directory; the last rep is recorded with runtime/trace (go tool trace)
//
// A line is: shape, engine, phase (the document's name), rep, rows_out, ms.
func TestRivals5mRun(t *testing.T) {
	name := os.Getenv("R5M_NAME")
	if name == "" {
		t.Skip("set R5M_NAME, R5M_DOCS, R5M_LAKE, R5M_OUT and R5M_TSV to run a fifth-round shape")
	}
	// The collector policy `snook-etl run` applies (internal/memory): the
	// soft limit, and the SNOOK_GOGC / SNOOK_MEMORY_LIMIT overrides. Without
	// this the harness measured the runtime's defaults and the overrides
	// changed nothing, which went unnoticed for a day.
	memory.ApplyGCPolicy(0)
	defer memory.StartPeakProfile(os.Getenv("SNOOK_MEMPROFILE"))()
	docs := strings.Split(os.Getenv("R5M_DOCS"), ",")
	reps, _ := strconv.Atoi(os.Getenv("R5M_REPS"))
	reps = max(reps, 1)
	writers, _ := strconv.Atoi(os.Getenv("R5M_WRITERS"))
	readers, _ := strconv.Atoi(os.Getenv("R5M_READERS"))
	engine := os.Getenv("R5M_ENGINE")
	out := os.Getenv("R5M_OUT")
	cats := sources.Catalogs{
		"lake": {Kind: "hadoop", Warehouse: os.Getenv("R5M_LAKE"), Access: "readwrite"},
		"out":  {Kind: "hadoop", Warehouse: out, Access: "readwrite"},
	}
	var conns *contract.Connections
	if p := os.Getenv("R5M_CONN"); p != "" {
		var err error
		if conns, err = contract.LoadConnections(p); err != nil {
			t.Fatal(err)
		}
	}
	parsed := make([]*contract.Document, len(docs))
	for i, p := range docs {
		d, err := contract.LoadDocument(p)
		if err != nil {
			t.Fatalf("%s: %v", p, err)
		}
		parsed[i] = d
	}
	tsv, err := os.OpenFile(os.Getenv("R5M_TSV"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer tsv.Close()
	if dir := os.Getenv("R5M_CPUPROFILE"); dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		f, err := os.Create(filepath.Join(dir, name+".prof"))
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		if err := pprof.StartCPUProfile(f); err != nil {
			t.Fatal(err)
		}
		defer pprof.StopCPUProfile()
	}
	for rep := 0; rep < reps; rep++ {
		os.RemoveAll(out)
		if err := os.MkdirAll(out, 0o755); err != nil {
			t.Fatal(err)
		}
		for i, doc := range parsed {
			if dir := os.Getenv("R5M_TRACE"); dir != "" && rep == reps-1 {
				if err := os.MkdirAll(dir, 0o755); err != nil {
					t.Fatal(err)
				}
				f, err := os.Create(filepath.Join(dir, name+".trace"))
				if err != nil {
					t.Fatal(err)
				}
				if err := trace.Start(f); err != nil {
					t.Fatal(err)
				}
				defer f.Close()
				defer trace.Stop()
			}
			started := time.Now()
			res, err := Run(doc, Options{
				Connections: conns, Catalogs: cats, Warehouse: filepath.Join(out, "_landed"), Format: "parquet",
				TargetWriters: writers, SourceReaders: readers,
				// Options.Ctx is documented as "nil means context.Background", but an
				// Iceberg-catalog target passes it on to iceberg-go, which panics on
				// a nil parent ("cannot create context from nil parent", from
				// table.newRollingDataWriter). `snook-etl run` always sets one.
				Ctx: context.Background(),
			})
			took := time.Since(started)
			if err != nil {
				t.Fatalf("%s: %v", docs[i], err)
			}
			if res.Status != "succeeded" {
				t.Fatalf("%s: status=%s failure=%+v", docs[i], res.Status, res.Failure)
			}
			rows := 0
			for _, w := range res.Targets {
				rows += w.RowCount
			}
			for _, w := range res.DeadLetter {
				rows += w.RowCount
			}
			phase := strings.TrimSuffix(filepath.Base(docs[i]), ".pipeline.json")
			fmt.Fprintf(tsv, "%s\t%s\t%s\t%d\t%d\t%d\n", name, engine, phase, rep, rows, took.Milliseconds())
			t.Logf("%s %s rep=%d rows_out=%d %v", name, phase, rep, rows, took.Round(time.Millisecond))
		}
	}
}
