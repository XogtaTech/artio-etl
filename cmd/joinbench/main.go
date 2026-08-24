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
	"strconv"
	"time"

	"golang.org/x/sys/unix"

	"github.com/xogtatech/etl-engine-go/internal/frame"
	"github.com/xogtatech/etl-engine-go/internal/joins"
	"github.com/xogtatech/etl-engine-go/internal/memory"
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

func main() {
	processStart := time.Now()
	n := flag.Int("rows", 100000, "rows on the left side")
	ratio := flag.Int("ratio", 5, "left rows per right row")
	typ := flag.String("type", "inner", "join type")
	workers := flag.Int("workers", 0, "join goroutines; 0 = GOMAXPROCS, 1 = serial")
	flag.Parse()

	if *ratio < 1 {
		fmt.Fprintln(os.Stderr, "--ratio must be at least 1")
		os.Exit(2)
	}
	right := *n / *ratio
	if right < 1 {
		right = 1
	}

	build := time.Now()
	l := frame.NewSized([]frame.Field{
		{Name: "id", Kind: frame.KindInt},
		{Name: "key", Kind: frame.KindInt},
		{Name: "amount", Kind: frame.KindInt},
	}, *n)
	// Cells go straight into the columns. Building a []frame.Value per row and
	// handing it to Append would allocate 80 bytes a cell on the way in, which
	// at these sizes would make the generator, not the join, the thing being
	// measured.
	for i := 0; i < *n; i++ {
		// Every twentieth key is null, so the null-handling path is exercised
		// at scale rather than only in the fixtures.
		k := frame.Int(int64(i % right))
		if i%20 == 0 {
			k = frame.NullOf(frame.KindInt)
		}
		l.Col(0).Append(frame.Int(int64(i)))
		l.Col(1).Append(k)
		l.Col(2).Append(frame.Int(int64(i * 7)))
	}

	r := frame.NewSized([]frame.Field{
		{Name: "key", Kind: frame.KindInt},
		{Name: "label", Kind: frame.KindString},
	}, right)
	for i := 0; i < right; i++ {
		r.Col(0).Append(frame.Int(int64(i)))
		r.Col(1).Append(frame.Str("label-" + strconv.Itoa(i)))
	}
	buildTook := time.Since(build)

	joinStart := time.Now()
	res, err := joins.Execute(l, r, joins.Spec{
		Type:      joins.Type(*typ),
		LeftKeys:  []string{"key"},
		RightKeys: []string{"key"},
		Workers:   *workers,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	joinTook := time.Since(joinStart)

	fmt.Printf("rows_left=%d rows_right=%d workers=%d out=%d build_ms=%d join_ms=%d total_ms=%d inputs=%s output=%s peak=%s\n",
		*n, right, workerCountFor(*workers), res.Frame.NumRows(),
		buildTook.Milliseconds(), joinTook.Milliseconds(),
		time.Since(processStart).Milliseconds(),
		memory.FormatSize(l.Bytes()+r.Bytes()),
		memory.FormatSize(res.Frame.Bytes()),
		memory.FormatSize(peakRSS()))
}
