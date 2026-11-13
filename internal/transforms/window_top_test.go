package transforms

import (
	"fmt"
	"math"
	"math/rand"
	"testing"

	"github.com/xogtatech/snook-etl/internal/frame"
)

// topFrame has what the bounded form must get right: partition keys that
// are null, order keys that are null or tied, a float order key with a NaN
// and a negative zero, and a text key.
func topFrame(n, groups int) (*frame.Frame, map[string]int) {
	rng := rand.New(rand.NewSource(23))
	fields := []frame.Field{
		{Name: "g", Kind: frame.KindInt}, {Name: "o", Kind: frame.KindInt},
		{Name: "f", Kind: frame.KindFloat}, {Name: "s", Kind: frame.KindString},
		{Name: "v", Kind: frame.KindInt},
	}
	f := frame.NewSized(fields, n)
	for i := 0; i < n; i++ {
		if rng.Intn(50) == 0 {
			f.Col(0).AppendNull()
		} else {
			f.Col(0).Append(frame.Int(int64(rng.Intn(groups))))
		}
		if rng.Intn(8) == 0 {
			f.Col(1).AppendNull()
		} else {
			f.Col(1).Append(frame.Int(int64(rng.Intn(12)))) // many ties
		}
		switch rng.Intn(12) {
		case 0:
			f.Col(2).AppendNull()
		case 1:
			f.Col(2).Append(frame.Float(math.NaN()))
		case 2:
			f.Col(2).Append(frame.Float(math.Copysign(0, -1)))
		default:
			f.Col(2).Append(frame.Float(float64(rng.Intn(9)) - 4))
		}
		f.Col(3).Append(frame.Str(string(rune('a' + rng.Intn(7)))))
		f.Col(4).Append(frame.Int(int64(rng.Intn(5))))
	}
	return f, map[string]int{"g": 0, "o": 1, "f": 2, "s": 3, "v": 4}
}

// The bounded form keeps exactly the rows the full plan numbers 1..k, with
// those numbers, whatever the keys and whichever partition path runs.
func TestComputeWindowTopMatchesFull(t *testing.T) {
	windows := map[string]Window{
		"int key":       {PartitionBy: []string{"g"}, OrderBy: []WindowOrder{{Column: "o"}}},
		"int key desc":  {PartitionBy: []string{"g"}, OrderBy: []WindowOrder{{Column: "o", Desc: true}}},
		"float order":   {PartitionBy: []string{"g"}, OrderBy: []WindowOrder{{Column: "f"}}},
		"float desc":    {PartitionBy: []string{"g"}, OrderBy: []WindowOrder{{Column: "f", Desc: true}}},
		"float key":     {PartitionBy: []string{"f"}, OrderBy: []WindowOrder{{Column: "o"}}},
		"text key":      {PartitionBy: []string{"s"}, OrderBy: []WindowOrder{{Column: "o", Desc: true}}},
		"two keys":      {PartitionBy: []string{"g", "s"}, OrderBy: []WindowOrder{{Column: "o"}}},
		"two orders":    {PartitionBy: []string{"g"}, OrderBy: []WindowOrder{{Column: "o", Desc: true}, {Column: "f"}}},
		"text order":    {PartitionBy: []string{"g"}, OrderBy: []WindowOrder{{Column: "s"}}},
		"one partition": {OrderBy: []WindowOrder{{Column: "o", Desc: true}}},
		"one, two cols": {OrderBy: []WindowOrder{{Column: "s"}, {Column: "f", Desc: true}}},
	}
	defer func() { fastPartition = true }()
	for _, size := range []struct{ n, groups int }{{700, 40}, {5000, 300}, {70000, 9000}, {70000, 3}} {
		f, index := topFrame(size.n, size.groups)
		for name, w := range windows {
			for _, fast := range []bool{true, false} {
				fastPartition = fast
				calls := []WindowCall{
					{Call: Call{Fn: "row_number"}, Window: w, OwnerIdx: 4, Field: frame.Field{Kind: frame.KindInt}},
					{Call: Call{Fn: "row_number"}, Window: w, OwnerIdx: 4, Field: frame.Field{Kind: frame.KindString}},
				}
				want, err := ComputeWindowColumns(calls, f, index)
				if err != nil {
					t.Fatal(err)
				}
				for _, k := range []int{1, 2, 3, 7, windowTopMax} {
					at := fmt.Sprintf("%s, %d rows, fast %v, k %d", name, size.n, fast, k)
					wt, ok, err := ComputeWindowTop(calls, f, index, k)
					if err != nil || !ok {
						t.Fatalf("%s: ok %v, err %v", at, ok, err)
					}
					next := 0 // the next row not yet accounted for
					for lo := 0; lo < size.n; lo += 999 {
						hi := min(lo+999, size.n)
						rows, cols := wt.Select(lo, hi)
						if len(cols) != len(calls) {
							t.Fatalf("%s: %d columns, want %d", at, len(cols), len(calls))
						}
						for i, r := range rows {
							for ; next < int(r); next++ {
								if n := want[0].At(next).I; n <= int64(k) {
									t.Fatalf("%s: row %d is number %d and was dropped", at, next, n)
								}
							}
							next++
							if int(r) < lo || int(r) >= hi {
								t.Fatalf("%s: row %d is outside %d..%d", at, r, lo, hi)
							}
							for c := range calls {
								a, b := cols[c].At(i), want[c].At(int(r))
								if cols[c].Len() != len(rows) || a.Kind != b.Kind || a.String() != b.String() {
									t.Fatalf("%s: row %d call %d is %v, the full plan says %v", at, r, c, a, b)
								}
							}
							if n := want[0].At(int(r)).I; n > int64(k) {
								t.Fatalf("%s: row %d is number %d and was kept", at, r, n)
							}
						}
						for ; next < hi; next++ {
							if n := want[0].At(next).I; n <= int64(k) {
								t.Fatalf("%s: row %d is number %d and was dropped", at, next, n)
							}
						}
					}
				}
			}
		}
	}
}

// What the bounded form cannot answer is left to the full plan: a function
// that is not row_number, two OVER clauses, a bound it does not take, an
// empty frame. A call the full plan rejects is rejected here too.
func TestComputeWindowTopDeclines(t *testing.T) {
	f, index := topFrame(500, 20)
	w := Window{PartitionBy: []string{"g"}, OrderBy: []WindowOrder{{Column: "o"}}}
	other := Window{PartitionBy: []string{"g"}, OrderBy: []WindowOrder{{Column: "o", Desc: true}}}
	call := func(fn string, w Window) WindowCall {
		return WindowCall{Call: Call{Fn: fn}, Window: w, OwnerIdx: 4, Field: frame.Field{Kind: frame.KindInt}}
	}
	declined := func(name string, calls []WindowCall, in *frame.Frame, k int) {
		t.Helper()
		if wt, ok, err := ComputeWindowTop(calls, in, index, k); err != nil || ok || wt != nil {
			t.Errorf("%s: ok %v, err %v", name, ok, err)
		}
	}
	declined("rank", []WindowCall{call("rank", w)}, f, 3)
	declined("row_number and sum", []WindowCall{call("row_number", w), call("sum", w)}, f, 3)
	declined("two clauses", []WindowCall{call("row_number", w), call("row_number", other)}, f, 3)
	declined("k 0", []WindowCall{call("row_number", w)}, f, 0)
	declined("k past the bound", []WindowCall{call("row_number", w)}, f, windowTopMax+1)
	declined("no calls", nil, f, 3)
	declined("empty frame", []WindowCall{call("row_number", w)}, frame.New(f.Fields), 3)

	missing := Window{PartitionBy: []string{"nope"}, OrderBy: []WindowOrder{{Column: "o"}}}
	if _, ok, err := ComputeWindowTop([]WindowCall{call("row_number", missing)}, f, index, 3); err == nil || ok {
		t.Errorf("unknown partition column: ok %v, err %v", ok, err)
	}
}
