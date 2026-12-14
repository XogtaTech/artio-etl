package aggregate

import (
	"math"
	"runtime"
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// streamBytes feeds rows rows over the given number of groups through a
// streaming aggregator and returns the bytes allocated from construction to
// the end of Finish (the input frame is built before the count starts).
func streamBytes(t *testing.T, rows, groups, batch int, specs []Spec) (bytes uint64, outRows int) {
	t.Helper()
	fields := []frame.Field{{Name: "k", Kind: frame.KindInt}, {Name: "v", Kind: frame.KindInt}, {Name: "f", Kind: frame.KindFloat}}
	f := frame.NewSized(fields, rows)
	ks, vs, fs := make([]int64, rows), make([]int64, rows), make([]int64, rows)
	for i := range ks {
		ks[i] = int64(i % groups)
		vs[i] = int64(i)
		fs[i] = int64(math.Float64bits(float64(i%9973) + 0.5))
	}
	f.Col(0).AppendFixed(ks, nil)
	f.Col(1).AppendFixed(vs, nil)
	f.Col(2).AppendFixed(fs, nil)
	batches := cut(f, []int{batch})
	runtime.GC()
	var a, b runtime.MemStats
	runtime.ReadMemStats(&a)
	out, err := streamApply(t, batches, fields, []string{"k"}, specs, 4, false)
	if err != nil {
		t.Fatal(err)
	}
	runtime.ReadMemStats(&b)
	return b.TotalAlloc - a.TotalAlloc, out.NumRows()
}

// What the aggregator allocates must follow the groups and the values it has
// to hold, not the number of shards times a fixed slot size, and not the number
// of times a growing buffer was copied.
func TestStreamingAllocationsScaleWithGroups(t *testing.T) {
	if frame.OwnerCheck {
		t.Skip("an ownership-check build poisons pooled buffers instead of reusing them, so it allocates them afresh")
	}
	const rows = 600_000
	fused := []Spec{{Column: "v", Fn: "sum", Alias: "s"}, {Column: "v", Fn: "count", Alias: "c"}, {Column: "v", Fn: "max", Alias: "m"}}
	small, n1 := streamBytes(t, rows, 1_000, 50_000, fused)
	large, n2 := streamBytes(t, rows, 500_000, 50_000, fused)
	if n1 != 1_000 || n2 != 500_000 {
		t.Fatalf("groups: %d and %d", n1, n2)
	}
	t.Logf("fused aggregates over %d rows: 1,000 groups %.1f MB, 500,000 groups %.1f MB", rows, float64(small)/1e6, float64(large)/1e6)
	// 1,000 groups need well under a megabyte of state; the rest is the
	// per-morsel scratch before the pools are warm (hashes, partition map,
	// permutation and, since the keys are coded to local ids in Prepare, the
	// ids: about 14 bytes a row for the first few of the 12 batches), the
	// shards' and horizontal partitions' tables and the output. Measured at
	// 2.8 MB before the local ids and 5.8 MB with them (7.7 MB before the
	// scratch was pooled and resolve's id vector kept per shard); the bound is
	// 8 MB. Sixteen shards of large fixed slots would be many times more.
	if small > 8<<20 {
		t.Errorf("1,000 groups allocated %.1f MB, want under 8 MB", float64(small)/1e6)
	}
	if large < 4*small {
		t.Errorf("500,000 groups allocated %.1f MB, not much more than the small case's %.1f MB: the cost is not following the groups", float64(large)/1e6, float64(small)/1e6)
	}
}

// A gathering aggregate holds one (group, value) pair per non-null row, 12
// bytes, until Finish copies the values into group order (8 more). The buffers
// grow in chunks that are never copied, so the total stays near 20 bytes a row
// plus the chunk slack; a single slice grown by append allocated about four
// times the held size on the way.
func TestStreamingGatherAllocatesNearItsData(t *testing.T) {
	const rows = 600_000
	specs := []Spec{{Column: "f", Fn: "median", Alias: "med"}}
	got, _ := streamBytes(t, rows, 1_000, 50_000, specs)
	per := float64(got) / rows
	t.Logf("median over %d rows: %.1f bytes a row", rows, per)
	if per > 40 {
		t.Errorf("median allocated %.1f bytes a row, want at most 40 (held 12 + sorted copy 8 + scratch)", per)
	}
}

func benchStreaming(b *testing.B, rows, groups int, specs []Spec) {
	fields := []frame.Field{{Name: "k", Kind: frame.KindInt}, {Name: "v", Kind: frame.KindInt}, {Name: "f", Kind: frame.KindFloat}}
	f := frame.NewSized(fields, rows)
	ks, vs, fs := make([]int64, rows), make([]int64, rows), make([]int64, rows)
	for i := range ks {
		ks[i] = int64((i * 7919) % groups)
		vs[i] = int64(i)
		fs[i] = int64(math.Float64bits(float64(i%9973) + 0.5))
	}
	f.Col(0).AppendFixed(ks, nil)
	f.Col(1).AppendFixed(vs, nil)
	f.Col(2).AppendFixed(fs, nil)
	batches := cut(f, []int{65536})
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sa, err := NewStreamingAggregator(fields, []string{"k"}, specs, 4)
		if err != nil {
			b.Fatal(err)
		}
		for _, bt := range batches {
			if err := sa.Feed(bt); err != nil {
				b.Fatal(err)
			}
		}
		if _, err := sa.Finish(); err != nil {
			b.Fatal(err)
		}
	}
}

var benchFused = []Spec{{Column: "v", Fn: "sum", Alias: "s"}, {Column: "v", Fn: "count", Alias: "c"}, {Column: "v", Fn: "max", Alias: "m"}}
var benchGather = []Spec{{Column: "f", Fn: "median", Alias: "med"}, {Column: "v", Fn: "count", Distinct: true, Alias: "d"}}

func BenchmarkStreamingFusedLowCard(b *testing.B) { benchStreaming(b, 2_000_000, 1_000, benchFused) }
func BenchmarkStreamingFusedHighCard(b *testing.B) {
	benchStreaming(b, 2_000_000, 1_000_000, benchFused)
}
func BenchmarkStreamingGatherLowCard(b *testing.B) { benchStreaming(b, 2_000_000, 1_000, benchGather) }
func BenchmarkStreamingGatherHighCard(b *testing.B) {
	benchStreaming(b, 2_000_000, 1_000_000, benchGather)
}
