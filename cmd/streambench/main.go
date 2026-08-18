// Command streambench measures what streaming the probe side and the output is
// worth, against holding both.
//
// It runs one join end to end — probe side in, join, file out — twice over, in
// separate processes because peak RSS is a per-process high-water mark. The
// materialised run builds the whole probe frame, joins it, and writes the whole
// result. The streaming run produces the probe side a batch at a time and hands
// each output batch straight to the writer, so neither the probe side nor the
// result is ever whole.
//
// The build side is materialised in both. A hash join has to see every build
// row before it can answer anything about the first probe row; `--memory` is
// what bounds that, and this measures the half of the problem the budget could
// never reach.
package main

import (
	"flag"
	"fmt"
	"os"
	"runtime"
	"time"

	"golang.org/x/sys/unix"

	"github.com/xogtatech/etl-engine-go/internal/frame"
	"github.com/xogtatech/etl-engine-go/internal/joins"
	"github.com/xogtatech/etl-engine-go/internal/memory"
	"github.com/xogtatech/etl-engine-go/internal/targets"
)

func probeFields(text int) []frame.Field {
	f := []frame.Field{
		{Name: "id", Kind: frame.KindInt},
		{Name: "key", Kind: frame.KindInt},
	}
	for c := 0; c < text; c++ {
		f = append(f, frame.Field{Name: fmt.Sprintf("t%02d", c), Kind: frame.KindString})
	}
	return f
}

// fillProbe writes rows [start, end) of the probe side into f.
//
// match is the percentage of probe rows whose key exists on the build side. It
// is the knob that says how much of a run is spent on rows that cannot produce
// output — the headroom any pruning scheme, range shards or runtime filters,
// would be trying to recover.
func fillProbe(f *frame.Frame, start, end, right, text, match int) {
	for i := start; i < end; i++ {
		var k frame.Value
		switch {
		case i%20 == 0:
			k = frame.NullOf(frame.KindInt)
		case int(uint64(i)*7919%100) >= match:
			// An orphan: a key above every key the build side holds.
			k = frame.Int(int64(right + i))
		default:
			k = frame.Int(int64(i % right))
		}
		f.Col(0).Append(frame.Int(int64(i)))
		f.Col(1).Append(k)
		for c := 0; c < text; c++ {
			f.Col(2 + c).Append(frame.Str(fmt.Sprintf("col%02d-value-%012d", c, i)))
		}
	}
}

// probeStream produces the probe side a batch at a time and never holds it.
// This is what a streaming source would do; nothing here is retained after the
// consumer is finished with a batch.
func probeStream(n, batch, right, text, match int) frame.Stream {
	fields := probeFields(text)
	return func(yield func(*frame.Frame, error) bool) {
		for start := 0; start < n; start += batch {
			end := start + batch
			if end > n {
				end = n
			}
			b := frame.NewSized(fields, end-start)
			fillProbe(b, start, end, right, text, match)
			if !yield(b, nil) {
				return
			}
		}
	}
}

// buildStream produces the build side a batch at a time and never holds it.
//
// Generating it rather than slicing a materialised frame is the whole point of
// the shard measurement: handing frame.Batches a finished frame would leave the
// build side fully resident and measure nothing, which is precisely the mistake
// the sharded join exists to avoid.
func buildStream(right, batch int) frame.Stream {
	fields := []frame.Field{
		{Name: "key", Kind: frame.KindInt},
		{Name: "label", Kind: frame.KindString},
	}
	return func(yield func(*frame.Frame, error) bool) {
		for start := 0; start < right; start += batch {
			end := start + batch
			if end > right {
				end = right
			}
			b := frame.NewSized(fields, end-start)
			for i := start; i < end; i++ {
				b.Col(0).Append(frame.Int(int64(i)))
				b.Col(1).Append(frame.Str(fmt.Sprintf("label-value-%d", i)))
			}
			if !yield(b, nil) {
				return
			}
		}
	}
}

func buildSide(right int) *frame.Frame {
	r := frame.NewSized([]frame.Field{
		{Name: "key", Kind: frame.KindInt},
		{Name: "label", Kind: frame.KindString},
	}, right)
	for i := 0; i < right; i++ {
		r.Col(0).Append(frame.Int(int64(i)))
		r.Col(1).Append(frame.Str(fmt.Sprintf("label-value-%d", i)))
	}
	return r
}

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

func main() {
	rows := flag.Int("rows", 20_000_000, "probe-side rows; the build side is a fifth of it")
	text := flag.Int("text", 0, "extra string columns on the probe side")
	batch := flag.Int("batch", 8192, "rows per streamed batch")
	mode := flag.String("mode", "stream", "materialise, stream, or shard")
	budget := flag.String("memory", "", "budget for shard mode, e.g. 64MiB")
	match := flag.Int("match", 100, "percent of probe rows whose key exists on the build side")
	ratio := flag.Int("ratio", 5, "probe rows per build row; 1 makes the build side as large as the probe")
	format := flag.String("format", "csv", "output format")
	out := flag.String("out", "", "warehouse directory (required)")
	flag.Parse()

	if *out == "" {
		fmt.Fprintln(os.Stderr, "streambench: -out is required; it writes real files")
		os.Exit(1)
	}
	right := *rows / *ratio
	if right < 1 {
		right = 1
	}

	spec := joins.Spec{
		Type: joins.Inner, LeftKeys: []string{"key"}, RightKeys: []string{"key"}, Workers: 1,
	}
	opts := targets.Options{Warehouse: *out, Format: *format}

	started := time.Now()
	var written *targets.Written
	var err error

	switch *mode {
	case "stream":
		s := joins.ExecuteStream(probeStream(*rows, *batch, right, *text, *match), buildSide(right), spec)
		// The output schema is the probe's columns plus the build's, less the
		// key, which USING semantics emits once.
		fields := append(probeFields(*text), frame.Field{Name: "label", Kind: frame.KindString})
		written, err = targets.WriteStream(s, fields, "bench.joined", "overwrite", opts)
	case "shard":
		// Both sides arrive as streams and are co-partitioned by key, so
		// neither is ever whole. The build side here is a fifth of the probe
		// side, which is the shape a fact-to-dimension join has.
		b, berr := memory.Resolve(*budget, "")
		if berr != nil {
			fmt.Fprintln(os.Stderr, berr)
			os.Exit(1)
		}
		var stats joins.Stats
		s := joins.ExecuteSharded(
			probeStream(*rows, *batch, right, *text, *match),
			buildStream(right, *batch), spec, b, &stats)
		fields := append(probeFields(*text), frame.Field{Name: "label", Kind: frame.KindString})
		written, err = targets.WriteStream(s, fields, "bench.joined", "overwrite", opts)
		if err == nil {
			defer fmt.Printf("             sharded=%v shards=%d build_rows=%d\n",
				stats.Sharded, stats.Partitions, stats.BuildRows)
		}
	case "materialise":
		probe := frame.NewSized(probeFields(*text), *rows)
		fillProbe(probe, 0, *rows, right, *text, *match)
		var res *joins.Result
		res, err = joins.Execute(probe, buildSide(right), spec)
		if err == nil {
			written, err = targets.Write(res.Frame, "bench.joined", "overwrite", opts)
		}
	default:
		fmt.Fprintf(os.Stderr, "streambench: unknown mode %q\n", *mode)
		os.Exit(1)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	fmt.Printf("%-12s rows=%-9d build=%-9d text=%-3d match=%-4d out=%-9d bytes=%-9s peak=%-9s %v\n",
		*mode, *rows, right, *text, *match, written.RowCount,
		memory.FormatSize(written.Bytes), memory.FormatSize(peakRSS()),
		time.Since(started).Round(time.Millisecond))
}
