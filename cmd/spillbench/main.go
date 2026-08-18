// Command spillbench measures what the memory budget actually buys.
//
// It runs one join in one process and reports peak resident memory and elapsed
// time. Peak RSS is a high-water mark for the whole process, so the bounded and
// unbounded cases have to be separate runs — measuring both in one process
// would report the larger of the two twice. `scripts/spillbench.sh` drives it.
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

func sides(n int) (*frame.Frame, *frame.Frame) {
	right := n / 5

	l := frame.NewSized([]frame.Field{
		{Name: "id", Kind: frame.KindInt},
		{Name: "key", Kind: frame.KindInt},
	}, n)
	for i := 0; i < n; i++ {
		var k frame.Value
		switch {
		case i%20 == 0:
			k = frame.NullOf(frame.KindInt)
		case i%37 == 0:
			k = frame.Int(int64(right + i))
		default:
			k = frame.Int(int64(i % right))
		}
		l.Col(0).Append(frame.Int(int64(i)))
		l.Col(1).Append(k)
	}

	r := frame.NewSized([]frame.Field{
		{Name: "key", Kind: frame.KindInt},
		{Name: "label", Kind: frame.KindString},
	}, right)
	for i := 0; i < right; i++ {
		r.Col(0).Append(frame.Int(int64(i)))
		r.Col(1).Append(frame.Str("label-value-" + strconv.Itoa(i)))
	}
	return l, r
}

// peakRSS is the process high-water resident size in bytes. Linux reports
// ru_maxrss in kilobytes and macOS in bytes, which is a difference that silently
// makes one platform's numbers look a thousand times better than the other's.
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
	rows := flag.Int("rows", 2_000_000, "left-side row count; the right side is a fifth of it")
	budget := flag.String("memory", "", "memory budget, e.g. 64MiB; empty is unbounded")
	typ := flag.String("type", "inner", "join type")
	flag.Parse()

	b, err := memory.Resolve(*budget, "")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	left, right := sides(*rows)
	afterLoad := peakRSS()

	started := time.Now()
	res, err := joins.Execute(left, right, joins.Spec{
		Type:      joins.Type(*typ),
		LeftKeys:  []string{"key"},
		RightKeys: []string{"key"},
		Workers:   1,
		Budget:    b,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	elapsed := time.Since(started)

	fmt.Printf("%-10s rows=%-9d out=%-9d spilled=%-5v parts=%-4d inputs=%-9s peak=%-9s %v\n",
		*budget+"|"+*typ, *rows, res.Frame.NumRows(), res.Spilled, res.Partitions,
		memory.FormatSize(afterLoad), memory.FormatSize(peakRSS()), elapsed.Round(time.Millisecond))
}
