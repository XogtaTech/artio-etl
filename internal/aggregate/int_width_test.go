package aggregate

import (
	"math"
	"strings"
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// A composite key whose integer column holds both MinInt64 and MaxInt64 spans
// 2^64-1 values. The range code's radix (width + 2) used to wrap to 1, so
// MaxInt64 coded as 0, the null code, and the groups merged.
func TestCompositeKeyFullInt64RangeKeepsGroupsApart(t *testing.T) {
	for _, vals := range [][]int64{
		{math.MinInt64, math.MaxInt64, math.MinInt64, 0},
		{math.MinInt64, math.MaxInt64 - 1, math.MinInt64, 0},
	} {
		f := frame.New([]frame.Field{
			{Name: "ka", Kind: frame.KindInt},
			{Name: "kb", Kind: frame.KindInt},
		})
		for _, v := range vals {
			f.Col(0).Append(frame.Int(v))
			f.Col(1).Append(frame.Int(1))
		}
		f.Col(0).AppendNull()
		f.Col(1).Append(frame.Int(1))
		specs := []Spec{{Column: "ka", Fn: "count", Alias: "n"}}
		var want *frame.Frame
		withRowPath(t, func() {
			var err error
			if want, err = Apply(f, []string{"ka", "kb"}, specs); err != nil {
				t.Fatal(err)
			}
		})
		if want.NumRows() != 4 {
			t.Fatalf("row path: %d groups, want 4", want.NumRows())
		}
		got, err := ApplyWith(f, []string{"ka", "kb"}, specs, 1)
		if err != nil {
			t.Fatal(err)
		}
		sameFrames(t, got, want, "full int64 range")
	}
}

// The streaming path deals rows to shards by a uint16 shard number, so a
// worker count that makes more than 1<<16 shards is refused instead of
// silently folding shards together.
func TestStreamingRefusesMoreShardsThanUint16(t *testing.T) {
	in := []frame.Field{{Name: "k", Kind: frame.KindInt}, {Name: "v", Kind: frame.KindInt}}
	specs := []Spec{{Column: "v", Fn: "sum"}}
	_, err := NewStreamingAggregator(in, []string{"k"}, specs, 1<<16/shardsPerWorker+1)
	if err == nil || !strings.Contains(err.Error(), "shards") {
		t.Fatalf("err = %v, want a refusal naming the shard limit", err)
	}
}
