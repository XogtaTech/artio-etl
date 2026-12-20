package aggregate

import (
	"fmt"
	"math"
	"math/rand" // nosemgrep: go.lang.security.audit.crypto.math_random.math-random-used -- test code
	"runtime"
	"slices"
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// A group's answer must not depend on how many partitions or workers there
// are, nor on how large the group is. The aggregates whose state cannot be
// merged (median, percentile_approx, min_by/max_by on tied orderings) are
// computed whole, in row order, by the one partition that owns the group; this
// test holds that against references built here from the rows alone, at group
// sizes on both sides of the sketch's 50,000-value head and of the point (about
// 5,000 rows at accuracy 10,000) where percentile_approx stops being exact.
func TestWholeGroupAggregatesIgnoreGroupSizeAndParallelism(t *testing.T) {
	sizes := []int{1, 2, 3, 4999, 5000, 5001, 16999, 17000, 49999, 50000, 50001, 50002, 120001}
	r := rand.New(rand.NewSource(7))
	var keys []int
	for k, sz := range sizes {
		for j := 0; j < sz; j++ {
			keys = append(keys, k)
		}
	}
	r.Shuffle(len(keys), func(i, j int) { keys[i], keys[j] = keys[j], keys[i] })
	n := len(keys)

	f := frame.NewSized([]frame.Field{
		{Name: "k", Kind: frame.KindInt}, {Name: "price", Kind: frame.KindFloat},
		{Name: "cust", Kind: frame.KindInt}, {Name: "ts", Kind: frame.KindInt},
	}, n)
	price := make([]float64, n)
	ts := make([]int64, n)
	for i, k := range keys {
		price[i] = float64((i*37+k)%9973) / 8
		ts[i] = int64(i % 5000) // every ordering value repeats, so min_by/max_by tie
		f.Col(0).Append(frame.Int(int64(k)))
		f.Col(1).Append(frame.Float(price[i]))
		f.Col(2).Append(frame.Int(int64(i)))
		f.Col(3).Append(frame.Int(ts[i]))
	}

	// The references, from the rows alone.
	type want struct {
		median, p50 float64
		first, last int64 // min_by(cust, ts) and max_by(cust, ts): the later row on a tie
	}
	wants := make([]want, len(sizes))
	vals := make([][]float64, len(sizes))
	sk := make([]*quantileSummaries, len(sizes))
	minTs := make([]int64, len(sizes))
	maxTs := make([]int64, len(sizes))
	for k := range sizes {
		sk[k] = newQuantileSummaries(1.0 / 10000)
		minTs[k], maxTs[k] = math.MaxInt64, math.MinInt64
	}
	for i, k := range keys {
		vals[k] = append(vals[k], price[i])
		sk[k].insert(price[i])
		if ts[i] <= minTs[k] {
			minTs[k], wants[k].first = ts[i], int64(i)
		}
		if ts[i] >= maxTs[k] {
			maxTs[k], wants[k].last = ts[i], int64(i)
		}
	}
	for k := range sizes {
		v := slices.Clone(vals[k])
		slices.Sort(v)
		if m := len(v) / 2; len(v)%2 == 0 {
			wants[k].median = (v[m-1] + v[m]) / 2
		} else {
			wants[k].median = v[m]
		}
		sk[k].compress()
		wants[k].p50, _ = sk[k].query(0.5)
	}

	specs := aliased([]Spec{
		{Column: "price", Fn: "median"},
		{Column: "price", Fn: "percentile_approx", Args: []Arg{lit(0.5)}},
		{Column: "cust", Fn: "min_by", Args: []Arg{colArg("ts")}},
		{Column: "cust", Fn: "max_by", Args: []Arg{colArg("ts")}},
	})
	check := func(what string, out *frame.Frame) {
		t.Helper()
		if out.NumRows() != len(sizes) {
			t.Fatalf("%s: %d groups, want %d", what, out.NumRows(), len(sizes))
		}
		kc := out.NumCols() - len(specs) - 1
		for row := 0; row < out.NumRows(); row++ {
			k := int(out.At(row, kc).I)
			w := wants[k]
			got := func(c int) frame.Value { return out.At(row, kc+1+c) }
			if g := got(0).F; math.Float64bits(g) != math.Float64bits(w.median) {
				t.Fatalf("%s: size %d: median %v, want %v", what, sizes[k], g, w.median)
			}
			if g := got(1).F; math.Float64bits(g) != math.Float64bits(w.p50) {
				t.Fatalf("%s: size %d: percentile_approx %v, want %v", what, sizes[k], g, w.p50)
			}
			if g := got(2).I; g != w.first {
				t.Fatalf("%s: size %d: min_by %d, want %d", what, sizes[k], g, w.first)
			}
			if g := got(3).I; g != w.last {
				t.Fatalf("%s: size %d: max_by %d, want %d", what, sizes[k], g, w.last)
			}
		}
	}

	prev := runtime.GOMAXPROCS(0)
	defer runtime.GOMAXPROCS(prev)
	for _, procs := range []int{1, 4, 12, 48} {
		runtime.GOMAXPROCS(procs)
		for _, workers := range []int{1, 3, 8, 0} {
			for _, cutSizes := range [][]int{{1 << 20}, {4093, 7, 65}} {
				what := fmt.Sprintf("GOMAXPROCS=%d workers=%d cuts=%v", procs, workers, cutSizes[:1])
				sa, err := NewStreamingAggregator(f.Fields, []string{"k"}, specs, workers)
				if err != nil {
					t.Fatal(err)
				}
				for _, b := range cut(f, cutSizes) {
					if err := sa.Feed(b); err != nil {
						t.Fatal(err)
					}
				}
				out, err := sa.Finish()
				sa.Close()
				if err != nil {
					t.Fatal(err)
				}
				check("streaming "+what, out)
				// The same groups through the in-memory vector path.
				out, err = ApplyWith(f, []string{"k"}, specs, workers)
				if err != nil {
					t.Fatal(err)
				}
				check("apply "+what, out)
			}
		}
	}
}
