// Command joinbench measures what the Go engine costs on a join of a given
// size, end to end in one process.
//
// The number that matters is wall clock from process start, not the time inside
// the operator. A run that computes in 40ms but waits four seconds for a JVM is
// a four-second run to whoever scheduled it, and comparing operator time alone
// is how a rewrite gets justified on a number nobody experiences.
package main

import (
	"flag"
	"fmt"
	"os"
	"runtime"
	"runtime/pprof"
	"strconv"
	"time"

	"golang.org/x/sys/unix"

	"github.com/xogtatech/snook-etl/internal/frame"
	"github.com/xogtatech/snook-etl/internal/joins"
	"github.com/xogtatech/snook-etl/internal/memory"
)

// peakRSS is the process high-water resident size in bytes. Linux reports
// ru_maxrss in kilobytes and macOS in bytes, a difference that silently makes
// one platform's numbers look a thousand times better than the other's.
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

// workerCountFor mirrors the join package's resolution so the benchmark reports
// the number actually used, not the flag.
func workerCountFor(requested int) int {
	if requested > 0 {
		return requested
	}
	return runtime.GOMAXPROCS(0)
}

// payload is the string cells the wide left side cycles through: a fixed set,
// so the generator is not measured allocating twenty million strings a column.
var payload = func() []string {
	out := make([]string, 1024)
	for i := range out {
		out[i] = "payload-" + strconv.Itoa(i)
	}
	return out
}()

func main() {
	processStart := time.Now()
	n := flag.Int("rows", 100000, "rows on the left side")
	ratio := flag.Int("ratio", 5, "left rows per right row")
	typ := flag.String("type", "inner", "join type")
	workers := flag.Int("workers", 0, "join goroutines; 0 = GOMAXPROCS, 1 = serial")
	cols := flag.Int("cols", 3, "columns on the left side: id, key, amount, then payload columns, every sixth a string")
	memoryCap := flag.String("memory", "", "a memory budget for the join, e.g. 512MiB; empty is unbounded")
	permit := flag.Bool("permit", false, "with -memory: finish over budget and report it, instead of refusing")
	cpuprofile := flag.String("cpuprofile", "", "write a CPU profile of the join (not the build) here")
	memprofile := flag.String("memprofile", "", "write an allocation profile after the join here")
	flag.Parse()

	if *ratio < 1 {
		fmt.Fprintln(os.Stderr, "--ratio must be at least 1")
		os.Exit(2)
	}
	right := *n / *ratio
	if right < 1 {
		right = 1
	}

	var budget memory.Budget
	if *memoryCap != "" {
		b, err := memory.ParseSize(*memoryCap)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		budget = memory.Budget{Allocated: b}
		if *permit {
			budget.Policy = memory.Permit
		}
	}

	build := time.Now()
	fields := []frame.Field{
		{Name: "id", Kind: frame.KindInt},
		{Name: "key", Kind: frame.KindInt},
		{Name: "amount", Kind: frame.KindInt},
	}
	// Payload columns widen the probe side, which is what a fact table does:
	// the join itself touches none of them, and every one of them has to be
	// carried into the output. Every sixth is a string so the width is not
	// made entirely of the cheapest cell.
	for c := 3; c < *cols; c++ {
		kind := frame.KindInt
		if c%6 == 5 {
			kind = frame.KindString
		}
		fields = append(fields, frame.Field{Name: "p" + strconv.Itoa(c), Kind: kind})
	}
	l := frame.NewSized(fields, *n)
	// Cells go into the columns in bulk, the way a reader that already holds
	// a column hands them over. The first version appended one cell at a
	// time, and at twenty million rows that generator cost more than the
	// join it was there to measure.
	// In chunks, so the staging buffers do not raise the peak the run is
	// measured by: a million cells at a time is eight megabytes.
	const chunk = 1 << 20
	buf := make([]int64, chunk)
	fillFixed := func(c int, at func(i int) int64, null func(i int) bool) {
		for lo := 0; lo < *n; lo += chunk {
			hi := min(lo+chunk, *n)
			for i := lo; i < hi; i++ {
				buf[i-lo] = at(i)
			}
			var isNull func(i int) bool
			if null != nil {
				isNull = func(i int) bool { return null(lo + i) }
			}
			l.Col(c).AppendFixed(buf[:hi-lo], isNull)
		}
	}
	fillFixed(0, func(i int) int64 { return int64(i) }, nil)
	// Every twentieth key is null, so the null-handling path is exercised
	// at scale rather than only in the fixtures.
	fillFixed(1, func(i int) int64 { return int64(i % right) }, func(i int) bool { return i%20 == 0 })
	fillFixed(2, func(i int) int64 { return int64(i * 7) }, nil)
	var sbuf []string
	for c := 3; c < *cols; c++ {
		if fields[c].Kind == frame.KindString {
			if sbuf == nil {
				sbuf = make([]string, chunk)
				for i := range sbuf {
					sbuf[i] = payload[i%len(payload)]
				}
			}
			for lo := 0; lo < *n; lo += chunk {
				l.Col(c).AppendText(sbuf[:min(chunk, *n-lo)], nil)
			}
			continue
		}
		c := c
		fillFixed(c, func(i int) int64 { return int64(i + c) }, nil)
	}

	r := frame.NewSized([]frame.Field{
		{Name: "key", Kind: frame.KindInt},
		{Name: "label", Kind: frame.KindString},
	}, right)
	labels := make([]string, chunk)
	for lo := 0; lo < right; lo += chunk {
		hi := min(lo+chunk, right)
		for i := lo; i < hi; i++ {
			buf[i-lo] = int64(i)
			labels[i-lo] = "label-" + strconv.Itoa(i)
		}
		r.Col(0).AppendFixed(buf[:hi-lo], nil)
		r.Col(1).AppendText(labels[:hi-lo], nil)
	}
	buildTook := time.Since(build)

	if *cpuprofile != "" {
		f, err := os.Create(*cpuprofile)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		if err := pprof.StartCPUProfile(f); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
	joinStart := time.Now()
	res, err := joins.Execute(l, r, joins.Spec{
		Type:      joins.Type(*typ),
		LeftKeys:  []string{"key"},
		RightKeys: []string{"key"},
		Workers:   *workers,
		Budget:    budget,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	joinTook := time.Since(joinStart)
	if *cpuprofile != "" {
		pprof.StopCPUProfile()
	}
	if *memprofile != "" {
		if f, err := os.Create(*memprofile); err == nil {
			_ = pprof.Lookup("allocs").WriteTo(f, 0)
			f.Close()
		}
	}

	fmt.Printf("rows_left=%d rows_right=%d cols=%d workers=%d out=%d spilled=%v partitions=%d held=%s over_budget=%v build_ms=%d join_ms=%d total_ms=%d inputs=%s output=%s peak=%s\n",
		*n, right, res.Frame.NumCols(), workerCountFor(*workers), res.Frame.NumRows(), res.Spilled, res.Partitions,
		memory.FormatSize(res.Held), res.OverBudget,
		buildTook.Milliseconds(), joinTook.Milliseconds(),
		time.Since(processStart).Milliseconds(),
		memory.FormatSize(l.Bytes()+r.Bytes()),
		memory.FormatSize(res.Frame.Bytes()),
		memory.FormatSize(peakRSS()))
}
