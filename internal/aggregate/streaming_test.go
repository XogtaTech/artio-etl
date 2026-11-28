package aggregate

import (
	"fmt"
	"sync"
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// cut returns f as batches of the given sizes, repeating the last, so the
// boundaries fall where a morsel's would not: inside a group, inside a 64-row
// null word, on a single row.
func cut(f *frame.Frame, sizes []int) []*frame.Frame {
	var out []*frame.Frame
	lo, i := 0, 0
	for lo < f.NumRows() {
		sz := sizes[min(i, len(sizes)-1)]
		hi := min(lo+sz, f.NumRows())
		out = append(out, f.Slice(lo, hi))
		lo, i = hi, i+1
	}
	return out
}

func streamApply(t *testing.T, batches []*frame.Frame, fields []frame.Field, keys []string, specs []Spec,
	workers int, parallelPrepare bool) (*frame.Frame, error) {
	t.Helper()
	sa, err := NewStreamingAggregator(fields, keys, specs, workers)
	if err != nil {
		t.Fatal(err)
	}
	defer sa.Close()
	if !parallelPrepare {
		for _, b := range batches {
			if err := sa.Feed(b); err != nil {
				return nil, err
			}
		}
		return sa.Finish()
	}
	routed := make([]*Routed, len(batches))
	var wg sync.WaitGroup
	for i, b := range batches {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, err := sa.Prepare(b)
			if err != nil {
				t.Error(err)
			}
			routed[i] = r
		}()
	}
	wg.Wait()
	for _, r := range routed {
		if err := sa.FeedPrepared(r); err != nil {
			return nil, err
		}
	}
	return sa.Finish()
}

// The streaming aggregate is the frame path's answer to the bit: every
// accumulator the vector path takes, on keys of every kind and composite ones,
// at one, three and twelve workers, however the input is cut into batches.
func TestStreamingMatchesRowPathAtAwkwardCuts(t *testing.T) {
	cuts := [][]int{{1 << 20}, {1, 63, 64, 65, 1000, 7}, {977}, {5000, 3}}
	for _, n := range []int{300, 20_000} {
		f := extInput(n, 60, int64(n))
		keySets := [][]string{{"ki"}, {"kd"}, {"ks"}, {"kb"}, {"ks", "kd"}, {"ki", "kb", "ks"}, {"kw", "kd", "ks", "kb"}}
		for name, batch := range extBatches() {
			specs := aliased(batch)
			for _, keys := range keySets {
				if !StreamingEligible(f.Fields, keys, specs) {
					t.Fatalf("%s %v should stream", name, keys)
				}
				var want *frame.Frame
				var wantErr error
				withRowPath(t, func() { want, wantErr = Apply(f, keys, specs) })
				for ci, c := range cuts {
					for _, workers := range []int{1, 3, 12} {
						what := fmt.Sprintf("%s n=%d keys=%v cuts=%v workers=%d", name, n, keys, c, workers)
						got, err := streamApply(t, cut(f, c), f.Fields, keys, specs, workers, ci%2 == 1)
						if (err == nil) != (wantErr == nil) || (err != nil && err.Error() != wantErr.Error()) {
							t.Fatalf("%s: error %v, row path %v", what, err, wantErr)
						}
						if err == nil {
							sameFrames(t, got, want, what)
						}
					}
				}
			}
		}
	}
}

// The fused accumulators of vector_test.go's input, including the float sums
// whose bits depend on the order rows are added in.
func TestStreamingFusedAggregatesMatchRowPath(t *testing.T) {
	f := vectorInput(30_000, 40, 11)
	for _, key := range []string{"ki", "kt", "kb", "ks"} {
		var specs []Spec
		for _, fn := range []string{"count", "sum", "avg", "min", "max", "try_sum", "try_avg"} {
			for _, col := range []string{"vi", "vf", "vd"} {
				specs = append(specs, Spec{Column: col, Fn: fn})
			}
		}
		specs = append(specs, Spec{Column: "vs", Fn: "count"}, Spec{Column: key, Fn: "count"},
			Spec{Column: "vb", Fn: "count_if"}, Spec{Column: "vb", Fn: "count"})
		var want *frame.Frame
		withRowPath(t, func() {
			var err error
			if want, err = Apply(f, []string{key}, specs); err != nil {
				t.Fatal(err)
			}
		})
		for _, workers := range []int{1, 3, 12} {
			got, err := streamApply(t, cut(f, []int{4096, 17, 1}), f.Fields, []string{key}, specs, workers, workers == 3)
			if err != nil {
				t.Fatal(err)
			}
			sameFrames(t, got, want, fmt.Sprintf("key=%s workers=%d", key, workers))
		}
	}
}

func TestStreamingEmptyInputAndRefusals(t *testing.T) {
	f := extInput(10, 3, 1)
	specs := []Spec{{Column: "vi", Fn: "sum"}}
	got, err := streamApply(t, nil, f.Fields, []string{"ks"}, specs, 3, false)
	if err != nil {
		t.Fatal(err)
	}
	if got.NumRows() != 0 || got.NumCols() != 2 {
		t.Errorf("empty input gave %dx%d", got.NumRows(), got.NumCols())
	}
	// No keys, a float key, a mode: the frame path's.
	if StreamingEligible(f.Fields, nil, specs) {
		t.Error("a global aggregate has no streaming form")
	}
	if StreamingEligible(f.Fields, []string{"vf"}, specs) {
		t.Error("a float key has no streaming form")
	}
	if StreamingEligible(f.Fields, []string{"ki"}, []Spec{{Column: "vi", Fn: "mode"}}) {
		t.Error("mode has no streaming form")
	}
}

// A distinct count over a run long enough to be bucketed (and, past the
// parallel threshold, spread over goroutines) is the set's answer, NaNs and
// signed zeros included.
func TestBucketedDistinctCountMatchesASet(t *testing.T) {
	for _, n := range []int{bigRun, bigRun + 7, parallelRun + 3} {
		vals := make([]int64, n)
		strs := make([]string, n)
		for i := range vals {
			v := int64((i * 7919) % (n/3 + 1))
			vals[i] = v
			strs[i] = fmt.Sprintf("s%d", v%1000)
		}
		// Floats: every NaN pattern is one value; 0 and -0 are two.
		fl := make([]int64, n)
		for i := range fl {
			switch i % 5 {
			case 0:
				fl[i] = 0x7ff8000000000001 + int64(i%3)
			case 1:
				fl[i] = int64(-1) << 63 // -0
			case 2:
				fl[i] = 0
			default:
				fl[i] = frame.PackFloat(float64(i % 97))
			}
		}
		var set fixedSet
		want := len(firstSeenFixed(&set, false, vals, nil, 0))
		if got := countDistinctFixed(vals, false); got != want {
			t.Errorf("n=%d ints: %d, want %d", n, got, want)
		}
		wantF := len(firstSeenFixed(&set, true, fl, nil, 0))
		if got := countDistinctFixed(fl, true); got != wantF {
			t.Errorf("n=%d floats: %d, want %d", n, got, wantF)
		}
		var ts textSet
		wantS := len(firstSeenText(&ts, strs, nil, 0))
		if got := countDistinctText(strs); got != wantS {
			t.Errorf("n=%d strings: %d, want %d", n, got, wantS)
		}
	}
}

// Few groups and long runs: the shape where one group is a shard's whole
// finish, through the frame path and the stream, against the row path.
func TestStreamingFewLargeGroupsMatchRowPath(t *testing.T) {
	f := extInput(400_000, 3, 99)
	specs := aliased([]Spec{
		{Column: "vi", Fn: "count", Distinct: true}, {Column: "vf", Fn: "count", Distinct: true},
		{Column: "vs", Fn: "count", Distinct: true}, {Column: "vi", Fn: "approx_count_distinct"},
		{Column: "vf", Fn: "sum"}, {Column: "vi", Fn: "count"},
	})
	for _, key := range []string{"ki", "ks"} {
		var want *frame.Frame
		withRowPath(t, func() {
			var err error
			if want, err = Apply(f, []string{key}, specs); err != nil {
				t.Fatal(err)
			}
		})
		got, err := ApplyWith(f, []string{key}, specs, 12)
		if err != nil {
			t.Fatal(err)
		}
		sameFrames(t, got, want, "frame path key="+key)
		for _, workers := range []int{1, 3, 12} {
			got, err := streamApply(t, cut(f, []int{16384, 5, 40000}), f.Fields, []string{key}, specs, workers, false)
			if err != nil {
				t.Fatal(err)
			}
			sameFrames(t, got, want, fmt.Sprintf("stream key=%s workers=%d", key, workers))
		}
	}
}

// A batch's string keys are coded to local ids in Prepare when the batch has
// few distinct keys, and left to the shard when it has more than localMax:
// the two paths must agree with the row path, on their own and mixed across
// the batches of one run, with nulls and a composite key.
func TestLocalKeyCodingAgreesWithTheRowPath(t *testing.T) {
	const n = 60_000
	fields := []frame.Field{{Name: "ks", Kind: frame.KindString}, {Name: "ki", Kind: frame.KindInt}, {Name: "v", Kind: frame.KindInt}}
	f := frame.NewSized(fields, n)
	ks := make([]string, n)
	ki := make([]int64, n)
	v := make([]int64, n)
	nullK := make([]bool, n)
	for i := range ks {
		switch {
		case i < 20_000:
			ks[i] = fmt.Sprintf("k%d", i%7) // few keys: coded
		case i < 40_000:
			ks[i] = fmt.Sprintf("k%d", i) // every row its own key: left to the shard
		default:
			ks[i] = fmt.Sprintf("k%d", i%5000) // more than localMax, fewer than the rows
		}
		nullK[i] = i%97 == 0
		ki[i] = int64(i % 3)
		v[i] = int64(i)
	}
	f.Col(0).AppendText(ks, func(i int) bool { return nullK[i] })
	f.Col(1).AppendFixed(ki, func(int) bool { return false })
	f.Col(2).AppendFixed(v, func(int) bool { return false })
	specs := []Spec{{Fn: "count", Column: "v", Alias: "n"}, {Fn: "sum", Column: "v", Alias: "s"}, {Fn: "count", Column: "v", Distinct: true, Alias: "d"}}
	for _, keys := range [][]string{{"ks"}, {"ks", "ki"}} {
		var want *frame.Frame
		withRowPath(t, func() {
			var err error
			if want, err = Apply(f, keys, specs); err != nil {
				t.Fatal(err)
			}
		})
		for _, c := range [][]int{{20_000}, {4096}, {1000, 7000, 20_000}} {
			for _, workers := range []int{1, 5} {
				got, err := streamApply(t, cut(f, c), fields, keys, specs, workers, true)
				if err != nil {
					t.Fatal(err)
				}
				sameFrames(t, got, want, fmt.Sprintf("keys=%v cuts=%v workers=%d", keys, c, workers))
			}
		}
	}
}

// A morsel whose keys are few is dealt out by row range to every goroutine
// and the partial tables merged into the shards at the end; the answer is the
// row path's to the bit, and the same as keeping every row on its key's
// shard, for the fused accumulators, the binned float sum and the dealt
// distinct count, with nulls, a composite key, and morsels that mix the two
// routings.
func TestHorizontalRoutingMatchesTheRowPathToTheBit(t *testing.T) {
	const n = 90_000
	fields := []frame.Field{{Name: "ks", Kind: frame.KindString}, {Name: "ki", Kind: frame.KindInt},
		{Name: "v", Kind: frame.KindInt}, {Name: "f", Kind: frame.KindFloat}}
	f := frame.NewSized(fields, n)
	ks := make([]string, n)
	ki := make([]int64, n)
	v := make([]int64, n)
	fl := make([]int64, n)
	nullK := make([]bool, n)
	nullF := make([]bool, n)
	for i := range ks {
		switch {
		case i < 30_000:
			ks[i] = fmt.Sprintf("k%d", i%11)
		case i < 50_000:
			ks[i] = fmt.Sprintf("k%d", i) // many keys: these morsels stay on the shards
		default:
			ks[i] = fmt.Sprintf("k%d", i%7)
		}
		nullK[i] = i%89 == 0
		ki[i] = int64(i % 3)
		v[i] = int64(i%1000) - 500
		fl[i] = frame.PackFloat(float64(i%997)/7 - 70)
		nullF[i] = i%13 == 0
	}
	f.Col(0).AppendText(ks, func(i int) bool { return nullK[i] })
	f.Col(1).AppendFixed(ki, func(int) bool { return false })
	f.Col(2).AppendFixed(v, func(int) bool { return false })
	f.Col(3).AppendFixed(fl, func(i int) bool { return nullF[i] })
	specs := []Spec{{Fn: "count", Column: "v", Alias: "n"}, {Fn: "sum", Column: "v", Alias: "s"},
		{Fn: "min", Column: "v", Alias: "lo"}, {Fn: "max", Column: "f", Alias: "hi"},
		{Fn: "sum", Column: "f", Alias: "fs"}, {Fn: "avg", Column: "f", Alias: "fa"},
		{Fn: "count", Column: "v", Distinct: true, Alias: "d"}}
	for _, keys := range [][]string{{"ks"}, {"ki"}, {"ks", "ki"}} {
		var want *frame.Frame
		withRowPath(t, func() {
			var err error
			if want, err = Apply(f, keys, specs); err != nil {
				t.Fatal(err)
			}
		})
		for _, c := range [][]int{{30_000}, {4096}, {1000, 7000, 20_000}} {
			for _, workers := range []int{2, 5, 12} {
				before := wideBatches.Load()
				got, err := streamApply(t, cut(f, c), fields, keys, specs, workers, true)
				if err != nil {
					t.Fatal(err)
				}
				if len(keys) == 1 && wideBatches.Load() == before {
					t.Fatalf("keys=%v cuts=%v workers=%d: no morsel went wide", keys, c, workers)
				}
				sameFrames(t, got, want, fmt.Sprintf("wide keys=%v cuts=%v workers=%d", keys, c, workers))
				horizontalWhen = "never"
				sharded, err := streamApply(t, cut(f, c), fields, keys, specs, workers, true)
				horizontalWhen = ""
				if err != nil {
					t.Fatal(err)
				}
				sameFrames(t, sharded, want, fmt.Sprintf("sharded keys=%v cuts=%v workers=%d", keys, c, workers))
			}
		}
	}
}
