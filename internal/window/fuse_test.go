package window

import (
	"math/rand" // nosemgrep: go.lang.security.audit.crypto.math_random.math-random-used -- test code
	"sync"
	"testing"

	"github.com/xogtatech/artio-etl/internal/transforms"

	"github.com/xogtatech/artio-etl/internal/frame"
)

func litArgs(vs ...any) []transforms.Arg {
	out := make([]transforms.Arg, len(vs))
	for i, v := range vs {
		out[i] = transforms.Arg{Kind: transforms.ArgLiteral, Value: v}
	}
	return out
}

// fuseCalls is every ranking and navigation function over one OVER clause,
// with ntile at several k, lag/lead with offsets and a literal or column
// default, nth_value at several k, and the ignoreNulls variants.
func fuseCalls(w Spec, v, d int) []Call {
	mk := func(fn string, owner int, args ...transforms.Arg) Call {
		return Call{Call: transforms.Call{Fn: fn, Args: args}, Window: w, OwnerIdx: owner}
	}
	col := transforms.Arg{Kind: transforms.ArgColumn, Value: "d"}
	calls := []Call{
		mk("row_number", v), mk("rank", v), mk("dense_rank", v),
		mk("percent_rank", v), mk("cume_dist", v),
		mk("ntile", v, litArgs(1)...), mk("ntile", v, litArgs(3)...), mk("ntile", v, litArgs(7)...),
		mk("lag", v), mk("lag", v, litArgs(2, 99)...), mk("lag", v, litArgs(0)...),
		mk("lag", v, append(litArgs(3), col)...),
		mk("lead", v), mk("lead", v, litArgs(2, 77)...), mk("lead", v, append(litArgs(1), col)...),
		mk("first_value", v), mk("first_value", v, litArgs(true)...),
		mk("last_value", v), mk("last_value", v, litArgs(true)...),
		mk("nth_value", v, litArgs(1)...), mk("nth_value", v, litArgs(2)...),
		mk("nth_value", v, litArgs(3, true)...), mk("nth_value", v, litArgs(50)...),
	}
	for i := range calls {
		calls[i].Field = frame.Field{Kind: transforms.WindowResultKind(calls[i].Call.Fn, frame.KindInt)}
	}
	return calls
}

func TestComputeWindowColumnsMatchesPerColumn(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	const n = 5000
	fields := []frame.Field{
		{Name: "g", Kind: frame.KindInt}, {Name: "o", Kind: frame.KindInt},
		{Name: "v", Kind: frame.KindInt}, {Name: "d", Kind: frame.KindInt},
	}
	f := frame.NewSized(fields, n)
	for i := 0; i < n; i++ {
		f.Col(0).Append(frame.Int(int64(rng.Intn(300))))
		if rng.Intn(8) == 0 {
			f.Col(1).AppendNull()
		} else {
			f.Col(1).Append(frame.Int(int64(rng.Intn(40)))) // many ties
		}
		if rng.Intn(4) == 0 {
			f.Col(2).AppendNull()
		} else {
			f.Col(2).Append(frame.Int(int64(rng.Intn(1000))))
		}
		if rng.Intn(5) == 0 {
			f.Col(3).AppendNull()
		} else {
			f.Col(3).Append(frame.Int(int64(-i)))
		}
	}
	index := map[string]int{"g": 0, "o": 1, "v": 2, "d": 3}
	asc := Spec{PartitionBy: []string{"g"}, OrderBy: []Order{{Column: "o"}}}
	desc := Spec{PartitionBy: []string{"g"}, OrderBy: []Order{{Column: "o", Desc: true}}}
	// Two OVER clauses and an aggregate in one call exercise the grouping.
	calls := append(fuseCalls(asc, 2, 3), fuseCalls(desc, 2, 3)...)
	calls = append(calls, Call{
		Call: transforms.Call{Fn: "sum"}, Window: asc, OwnerIdx: 2, Field: frame.Field{Kind: frame.KindInt}})

	fused, err := ComputeColumns(calls, f, index)
	if err != nil {
		t.Fatal(err)
	}
	for k, wc := range calls {
		want, err := ComputeColumn(wc.Call, wc.Window, wc.OwnerIdx, f, index, wc.Field)
		if err != nil {
			t.Fatal(err)
		}
		if fused[k].Len() != want.Len() {
			t.Fatalf("call %d %s: %d cells, want %d", k, wc.Call.Fn, fused[k].Len(), want.Len())
		}
		for r := 0; r < n; r++ {
			a, b := fused[k].At(r), want.At(r)
			if a.Null != b.Null || (!a.Null && a.String() != b.String()) {
				t.Fatalf("call %d %s%v row %d: fused %v, per-column %v", k, wc.Call.Fn, wc.Call.Args, r, a, b)
			}
		}
	}
}

// benchWindowFrame is the window_wide shape: 250K int64 keys over 5M rows
// (partitions of about 20), an int64 order with duplicates, an int64 value.
func benchWindowFrame() (*frame.Frame, map[string]int) {
	const n = 5_000_000
	rng := rand.New(rand.NewSource(1))
	g, o, v := make([]int64, n), make([]int64, n), make([]int64, n)
	for i := range g {
		g[i] = int64(rng.Intn(250_000))
		o[i] = int64(rng.Intn(1_000_000))
		v[i] = int64(i)
	}
	mk := func(x []int64) *frame.Column {
		c, _ := frame.ColumnFromData(frame.ColumnData{Kind: frame.KindInt, N: n, Fixed: x})
		return c
	}
	fields := []frame.Field{
		{Name: "g", Kind: frame.KindInt}, {Name: "o", Kind: frame.KindInt}, {Name: "v", Kind: frame.KindInt}}
	return frame.NewFromColumns(fields, []*frame.Column{mk(g), mk(o), mk(v)}),
		map[string]int{"g": 0, "o": 1, "v": 2}
}

func benchWindowCalls() []Call {
	w := Spec{PartitionBy: []string{"g"}, OrderBy: []Order{{Column: "o"}}}
	var calls []Call
	for _, fn := range []string{"row_number", "rank", "dense_rank", "percent_rank", "cume_dist"} {
		calls = append(calls, Call{Call: transforms.Call{Fn: fn}, Window: w, OwnerIdx: 2})
	}
	calls = append(calls, Call{Call: transforms.Call{Fn: "ntile", Args: litArgs(4)}, Window: w, OwnerIdx: 2})
	for _, fn := range []string{"lag", "lead", "first_value", "last_value", "nth_value"} {
		c := Call{Call: transforms.Call{Fn: fn}, Window: w, OwnerIdx: 2}
		if fn == "nth_value" {
			c.Call.Args = litArgs(2)
		}
		calls = append(calls, c)
	}
	for i := range calls {
		calls[i].Field = frame.Field{Kind: transforms.WindowResultKind(calls[i].Call.Fn, frame.KindInt)}
	}
	return calls
}

// BenchmarkWindowWide measures the 11 ranking and navigation columns of
// window_wide: per-column is the runner's old shape (one goroutine per column
// over the shared plan), fused is ComputeColumns.
func BenchmarkWindowWide(b *testing.B) {
	f, index := benchWindowFrame()
	calls := benchWindowCalls()
	b.Run("per-column", func(b *testing.B) {
		for it := 0; it < b.N; it++ {
			clearPlanCache()
			var wg sync.WaitGroup
			for _, wc := range calls {
				wg.Add(1)
				go func() {
					defer wg.Done()
					if _, err := ComputeColumn(wc.Call, wc.Window, wc.OwnerIdx, f, index, wc.Field); err != nil {
						b.Error(err)
					}
				}()
			}
			wg.Wait()
		}
	})
	b.Run("fused", func(b *testing.B) {
		for it := 0; it < b.N; it++ {
			clearPlanCache()
			if _, err := ComputeColumns(calls, f, index); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func clearPlanCache() {
	planMu.Lock()
	planCache = nil
	planMu.Unlock()
}
