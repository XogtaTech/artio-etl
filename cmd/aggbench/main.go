// Command aggbench measures what the Go engine costs on a grouped aggregate
// of a given size, end to end in one process, the way joinbench does for the
// join and for the same reason: the number a scheduler experiences is wall
// clock from process start.
//
// The shape is the one scripts/duckdb_aggbench.py and polars_aggbench.py run:
// n rows of (key, amount, price) with every twentieth amount null, keys drawn
// from a set of `groups` values, and
//
//	SELECT key, count(amount), sum(amount), avg(amount), min(amount),
//	       max(amount), sum(price)
//	GROUP BY key
//
// where price is an exact decimal(18,2). The output has `groups` rows (plus
// none for a null key: keys are never null here), and the engines must agree
// on sum(amount) or the row is not a comparison.
package main

import (
	"flag"
	"fmt"
	"os"
	"runtime"
	"runtime/pprof"
	"time"

	"golang.org/x/sys/unix"

	"github.com/xogtatech/snook-etl/internal/aggregate"
	"github.com/xogtatech/snook-etl/internal/frame"
	"github.com/xogtatech/snook-etl/internal/memory"
)

func peakRSS() int64 {
	var ru unix.Rusage
	if err := unix.Getrusage(unix.RUSAGE_SELF, &ru); err != nil {
		return 0
	}
	if runtime.GOOS == "linux" {
		return int64(ru.Maxrss) * 1024
	}
	return int64(ru.Maxrss)
}

func main() {
	processStart := time.Now()
	n := flag.Int("rows", 1_000_000, "rows")
	groups := flag.Int("groups", 1000, "distinct keys")
	workers := flag.Int("workers", 0, "goroutines; 0 = GOMAXPROCS, 1 = serial")
	cpuprofile := flag.String("cpuprofile", "", "write a CPU profile of the aggregate (not the build) here")
	rowpath := flag.Bool("rowpath", false, "force the row-at-a-time path, for a before/after comparison")
	flag.Parse()
	aggregate.SetVectorised(!*rowpath)
	if *groups < 1 {
		fmt.Fprintln(os.Stderr, "--groups must be at least 1")
		os.Exit(2)
	}

	build := time.Now()
	f := frame.NewSized([]frame.Field{
		{Name: "key", Kind: frame.KindInt},
		{Name: "amount", Kind: frame.KindInt},
		frame.DecimalField("price", 18, 2),
	}, *n)
	// Keys are scattered rather than sequential so consecutive rows do not
	// share a group, which is the case a per-row path finds easiest. Cells
	// go in by the bulk path, as a reader hands them over.
	buf := make([]int64, *n)
	for i := range buf {
		buf[i] = int64((i * 7919) % *groups)
	}
	f.Col(0).AppendFixed(buf, nil)
	for i := range buf {
		buf[i] = int64(i % 1000)
	}
	f.Col(1).AppendFixed(buf, func(i int) bool { return i%20 == 0 })
	for i := range buf {
		buf[i] = int64(i%10000) + 1
	}
	f.Col(2).AppendFixed(buf, nil)
	buf = nil
	buildTook := time.Since(build)

	if *cpuprofile != "" {
		pf, err := os.Create(*cpuprofile)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		if err := pprof.StartCPUProfile(pf); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
	specs := []aggregate.Spec{
		{Column: "amount", Fn: "count"},
		{Column: "amount", Fn: "sum"},
		{Column: "amount", Fn: "avg"},
		{Column: "amount", Fn: "min"},
		{Column: "amount", Fn: "max"},
		{Column: "price", Fn: "sum"},
	}
	aggStart := time.Now()
	out, err := aggregate.ApplyWith(f, []string{"key"}, specs, *workers)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	aggTook := time.Since(aggStart)
	if *cpuprofile != "" {
		pprof.StopCPUProfile()
	}

	// The check the rivals print too: the grand total of sum(amount) over the
	// groups, which every engine must agree on.
	var total float64
	sumCol := out.Col(out.Index("sum_amount"))
	for i := 0; i < out.NumRows(); i++ {
		if v := sumCol.At(i); !v.Null {
			total += v.F
		}
	}
	fmt.Printf("rows=%d groups=%d workers=%d out=%d check=%.0f build_ms=%d agg_ms=%d total_ms=%d input=%s peak=%s\n",
		*n, *groups, aggregate.Workers(*workers), out.NumRows(), total,
		buildTook.Milliseconds(), aggTook.Milliseconds(),
		time.Since(processStart).Milliseconds(),
		memory.FormatSize(f.Bytes()), memory.FormatSize(peakRSS()))
}
