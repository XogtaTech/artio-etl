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
	"runtime/pprof"
	"strconv"
	"time"

	"golang.org/x/sys/unix"

	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/joins"
	"github.com/xogtatech/artio-etl/internal/memory"
	"github.com/xogtatech/artio-etl/internal/targets"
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
	n := end - start
	buf := make([]int64, n)
	for i := range buf {
		buf[i] = int64(start + i)
	}
	f.Col(0).AppendFixed(buf, nil)
	for i := range buf {
		row := start + i
		switch {
		case int(uint64(row)*7919%100) >= match: // #nosec G115 -- row is a non-negative probe row of a benchmark sized in millions, and the %100 result is below 100
			// An orphan: a key above every key the build side holds.
			buf[i] = int64(right + row)
		default:
			buf[i] = int64(row % right)
		}
	}
	// Every twentieth key is null, as before the generator went bulk.
	f.Col(1).AppendFixed(buf, func(i int) bool { return (start+i)%20 == 0 })
	if text > 0 {
		sbuf := make([]string, n)
		for c := 0; c < text; c++ {
			for i := range sbuf {
				sbuf[i] = fmt.Sprintf("col%02d-value-%012d", c, start+i)
			}
			f.Col(2+c).AppendText(sbuf, nil)
		}
	}
}

// sliceStream streams a materialised frame as zero-copy slices of batch rows.
func sliceStream(f *frame.Frame, batch int) frame.Stream {
	return func(yield func(*frame.Frame, error) bool) {
		for lo := 0; lo < f.NumRows(); lo += batch {
			if !yield(f.Slice(lo, min(lo+batch, f.NumRows())), nil) {
				return
			}
		}
	}
}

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
			fillBuild(b, start, end)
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
	fillBuild(r, 0, right)
	return r
}

// fillBuild writes build rows [start, end) into f, in bulk.
func fillBuild(f *frame.Frame, start, end int) {
	n := end - start
	keys := make([]int64, n)
	labels := make([]string, n)
	for i := range keys {
		keys[i] = int64(start + i)
		labels[i] = "label-value-" + strconv.Itoa(start+i)
	}
	f.Col(0).AppendFixed(keys, nil)
	f.Col(1).AppendText(labels, nil)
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
	workers := flag.Int("workers", 1, "join goroutines; 1 is the serial streaming join")
	writers := flag.Int("writers", 1, "part files written at once; above 1 uses WriteStreamParallel")
	source := flag.String("source", "generated", "generated: the probe side is made a batch at a time on the feeder; materialised: built first, then streamed as zero-copy slices, the way an engine scans a table it already holds")
	cpuprofile := flag.String("cpuprofile", "", "write a CPU profile of the whole run here")
	flag.Parse()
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
		defer pprof.StopCPUProfile()
	}

	if *out == "" {
		fmt.Fprintln(os.Stderr, "streambench: -out is required; it writes real files")
		os.Exit(1)
	}
	right := *rows / *ratio
	if right < 1 {
		right = 1
	}

	spec := joins.Spec{
		Type: joins.Inner, LeftKeys: []string{"key"}, RightKeys: []string{"key"}, Workers: *workers,
	}
	opts := targets.Options{Warehouse: *out, Format: *format}

	// Materialised inputs are built before the clock starts, as DuckDB's
	// tables are built before its COPY is timed; the generated source is
	// produced inside the run, on the feeder goroutine.
	var probe *frame.Frame
	build := buildSide(right)
	prep := time.Now()
	if *source == "materialised" {
		probe = frame.NewSized(probeFields(*text), *rows)
		fillProbe(probe, 0, *rows, right, *text, *match)
	}
	prepTook := time.Since(prep)

	started := time.Now()
	var written *targets.Written
	var err error

	switch *mode {
	case "stream":
		var in frame.Stream
		if probe != nil {
			in = sliceStream(probe, *batch)
		} else {
			in = probeStream(*rows, *batch, right, *text, *match)
		}
		s := joins.ExecuteStream(in, build, spec)
		// The output schema is the probe's columns plus the build's, less the
		// key, which USING semantics emits once.
		fields := append(probeFields(*text), frame.Field{Name: "label", Kind: frame.KindString})
		written, err = targets.WriteStreamParallel(s, fields, "bench.joined", "overwrite", opts, *writers)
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
		res, err = joins.Execute(probe, build, spec)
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

	fmt.Printf("%-12s rows=%-9d build=%-9d text=%-3d match=%-4d out=%-9d files=%-2d bytes=%-9s peak=%-9s prep=%v run=%v\n",
		*mode, *rows, right, *text, *match, written.RowCount, len(written.Files),
		memory.FormatSize(written.Bytes), memory.FormatSize(peakRSS()),
		prepTook.Round(time.Millisecond), time.Since(started).Round(time.Millisecond))
}
