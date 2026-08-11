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
	"time"

	"github.com/xogtatech/etl-engine-go/internal/frame"
	"github.com/xogtatech/etl-engine-go/internal/joins"
)

func main() {
	processStart := time.Now()
	n := flag.Int("rows", 100000, "rows on the left side")
	ratio := flag.Int("ratio", 5, "left rows per right row")
	typ := flag.String("type", "inner", "join type")
	flag.Parse()

	right := *n / *ratio
	if right < 1 {
		right = 1
	}

	build := time.Now()
	l := frame.New([]frame.Field{
		{Name: "id", Kind: frame.KindInt},
		{Name: "key", Kind: frame.KindInt},
		{Name: "amount", Kind: frame.KindInt},
	})
	l.Rows = make([][]frame.Value, 0, *n)
	for i := 0; i < *n; i++ {
		// Every twentieth key is null, so the null-handling path is exercised
		// at scale rather than only in the fixtures.
		k := frame.Int(int64(i % right))
		if i%20 == 0 {
			k = frame.NullOf(frame.KindInt)
		}
		l.Rows = append(l.Rows, []frame.Value{frame.Int(int64(i)), k, frame.Int(int64(i * 7))})
	}

	r := frame.New([]frame.Field{
		{Name: "key", Kind: frame.KindInt},
		{Name: "label", Kind: frame.KindString},
	})
	r.Rows = make([][]frame.Value, 0, right)
	for i := 0; i < right; i++ {
		r.Rows = append(r.Rows, []frame.Value{frame.Int(int64(i)), frame.Str(fmt.Sprintf("label-%d", i))})
	}
	buildTook := time.Since(build)

	joinStart := time.Now()
	res, err := joins.Execute(l, r, joins.Spec{
		Type:      joins.Type(*typ),
		LeftKeys:  []string{"key"},
		RightKeys: []string{"key"},
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	joinTook := time.Since(joinStart)

	fmt.Printf("rows_left=%d rows_right=%d out=%d build_ms=%d join_ms=%d total_ms=%d\n",
		*n, right, res.Frame.NumRows(),
		buildTook.Milliseconds(), joinTook.Milliseconds(),
		time.Since(processStart).Milliseconds())
}
