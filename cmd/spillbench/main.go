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

// sides builds the join inputs. text adds that many string columns to the left
// side, because the memory a run holds is shaped by bytes and the row count is
// only a proxy for it: a two-column join of integers and a thirty-column join
// carrying descriptions and codes reach the same resident size at row counts an
// order of magnitude apart.
func sides(n, text, rightText int) (*frame.Frame, *frame.Frame) {
	right := n / 5

	fields := []frame.Field{
		{Name: "id", Kind: frame.KindInt},
		{Name: "key", Kind: frame.KindInt},
	}
	for c := 0; c < text; c++ {
		fields = append(fields, frame.Field{
			Name: "t" + strconv.Itoa(c), Kind: frame.KindString,
		})
	}
	l := frame.NewSized(fields, n)

	// Distinct per row, so the strings are real bytes rather than one shared
	// backing array a benchmark would flatter itself with.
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
		for c := 0; c < text; c++ {
			l.Col(2 + c).Append(frame.Str(fmt.Sprintf("col%02d-value-%012d", c, i)))
		}
	}

	rFields := []frame.Field{
		{Name: "key", Kind: frame.KindInt},
		{Name: "label", Kind: frame.KindString},
	}
	for c := 0; c < rightText; c++ {
		rFields = append(rFields, frame.Field{
			Name: "r" + strconv.Itoa(c), Kind: frame.KindString,
		})
	}
	r := frame.NewSized(rFields, right)
	for i := 0; i < right; i++ {
		r.Col(0).Append(frame.Int(int64(i)))
		r.Col(1).Append(frame.Str("label-value-" + strconv.Itoa(i)))
		for c := 0; c < rightText; c++ {
			r.Col(2 + c).Append(frame.Str(fmt.Sprintf("rcol%02d-value-%012d", c, i)))
		}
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
	text := flag.Int("text", 0, "extra string columns on the left (probe) side")
	rightText := flag.Int("righttext", 0, "extra string columns on the right (build) side")
	flag.Parse()

	b, err := memory.Resolve(*budget, "")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	left, right := sides(*rows, *text, *rightText)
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

	fmt.Printf("%-12s rows=%-9d L/R_text=%2d/%-2d out=%-9d spilled=%-5v parts=%-4d "+
		"build_frame=%-9s over_budget=%-5v inputs=%-9s out_bytes=%-9s peak=%-9s %v\n",
		*budget+"|"+*typ, *rows, *text, *rightText, res.Frame.NumRows(), res.Spilled, res.Partitions,
		memory.FormatSize(memory.SizeOfFrame(right)), res.OverBudget,
		memory.FormatSize(afterLoad), memory.FormatSize(res.Frame.Bytes()),
		memory.FormatSize(peakRSS()), elapsed.Round(time.Millisecond))
}
