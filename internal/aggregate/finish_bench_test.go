package aggregate

import (
	"testing"
	"time"
)

// BenchmarkStreamingFinish times only the finish phase of the streaming
// aggregator on the aggregate_wide shape: the rows are fed with the timer
// stopped, and the clock runs from Close to the last partition's finished
// accumulators (Finish, which then merges and emits). Run with -cpu=12:
//
//	AGG_ROWS=2000000 go test ./internal/aggregate/ -run xxx -bench StreamingFinish -cpu=12 -benchtime 10x
func BenchmarkStreamingFinish(b *testing.B) {
	n := benchRows()
	if n == 1_000_000 {
		n = 2_000_000
	}
	f := benchWideFrame(n)
	specs := wideSpecs()
	keys := []string{"region", "day"}
	batches := cut(f, []int{65536})
	var total time.Duration
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		sa, err := NewStreamingAggregator(f.Fields, keys, specs, 0)
		if err != nil {
			b.Fatal(err)
		}
		for _, bt := range batches {
			if err := sa.Feed(bt); err != nil {
				b.Fatal(err)
			}
		}
		sa.Close()
		b.StartTimer()
		t0 := time.Now()
		sa.finishShards()
		total += time.Since(t0)
	}
	b.ReportMetric(float64(total.Milliseconds())/float64(b.N), "finish-ms")
}
