package window

import (
	"math/rand" // nosemgrep: go.lang.security.audit.crypto.math_random.math-random-used -- test code
	"sync"
	"testing"

	"github.com/xogtatech/artio-etl/internal/transforms"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// orderedFrame is a frame with an id column naming each row's input position,
// so a row handed out in the plan's order can be matched to its answers in
// the input-ordered form.
func orderedFrame(n, groups int) (*frame.Frame, map[string]int) {
	rng := rand.New(rand.NewSource(11))
	fields := []frame.Field{
		{Name: "g", Kind: frame.KindInt}, {Name: "o", Kind: frame.KindInt},
		{Name: "v", Kind: frame.KindInt}, {Name: "d", Kind: frame.KindInt},
		{Name: "id", Kind: frame.KindInt}, {Name: "s", Kind: frame.KindString},
	}
	f := frame.NewSized(fields, n)
	for i := 0; i < n; i++ {
		f.Col(0).Append(frame.Int(int64(rng.Intn(groups))))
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
		f.Col(4).Append(frame.Int(int64(i)))
		f.Col(5).Append(frame.Str(string(rune('a' + i%26))))
	}
	return f, map[string]int{"g": 0, "o": 1, "v": 2, "d": 3, "id": 4, "s": 5}
}

// The ordered form answers every row what the input-ordered form answers it,
// hands every row out exactly once with its own cells, and keeps a partition
// whole and in its window's order.
func TestComputeWindowOrderedMatchesInputOrdered(t *testing.T) {
	const n = 5000
	f, index := orderedFrame(n, 300)
	w := Spec{PartitionBy: []string{"g"}, OrderBy: []Order{{Column: "o"}}}
	calls := append(fuseCalls(w, 2, 3),
		Call{Call: transforms.Call{Fn: "sum"}, Window: w, OwnerIdx: 2, Field: frame.Field{Kind: frame.KindInt}},
		Call{Call: transforms.Call{Fn: "count"}, Window: w, OwnerIdx: 2, Field: frame.Field{Kind: frame.KindInt}})
	want, err := ComputeColumns(calls, f, index)
	if err != nil {
		t.Fatal(err)
	}
	for _, pieceRows := range []int{1, 64, 1000, n * 2} {
		wo, ok, err := ComputeOrdered(calls, f, index, pieceRows, 1<<20)
		if err != nil || !ok {
			t.Fatalf("pieceRows %d: ok %v, err %v", pieceRows, ok, err)
		}
		type piece struct {
			rows *frame.Frame
			cols []*frame.Column
		}
		got := make([]piece, wo.Pieces())
		var wg sync.WaitGroup
		for c := range got {
			wg.Add(1)
			go func(c int) {
				defer wg.Done()
				rows, cols, err := wo.Get(c)
				if err != nil {
					t.Error(err)
					return
				}
				got[c] = piece{rows, cols}
			}(c)
		}
		wg.Wait()
		if t.Failed() {
			return
		}
		seen := make([]bool, n)
		closed := map[int64]bool{} // partitions whose rows have all been seen
		var cur int64 = -1
		var prev frame.Value
		for c, p := range got {
			for r := 0; r < p.rows.NumRows(); r++ {
				id := int(p.rows.Col(4).At(r).I)
				if seen[id] {
					t.Fatalf("pieceRows %d: row %d handed out twice", pieceRows, id)
				}
				seen[id] = true
				for i := 0; i < f.NumCols(); i++ {
					a, b := p.rows.Col(i).At(r), f.Col(i).At(id)
					if a.Null != b.Null || (!a.Null && a.String() != b.String()) {
						t.Fatalf("pieceRows %d piece %d: row %d column %d is %v, want %v", pieceRows, c, id, i, a, b)
					}
				}
				g, o := p.rows.Col(0).At(r).I, p.rows.Col(1).At(r)
				if g != cur {
					if closed[g] {
						t.Fatalf("pieceRows %d: partition %d is not contiguous", pieceRows, g)
					}
					closed[cur], cur = true, g
				} else if windowCompare(prev, o) > 0 {
					t.Fatalf("pieceRows %d: partition %d is out of its window's order", pieceRows, g)
				}
				prev = o
				for k := range calls {
					a, b := p.cols[k].At(r), want[k].At(id)
					if a.Null != b.Null || (!a.Null && a.String() != b.String()) {
						t.Fatalf("pieceRows %d: call %d %s%v row %d: ordered %v, input-ordered %v",
							pieceRows, k, calls[k].Call.Fn, calls[k].Call.Args, id, a, b)
					}
				}
			}
		}
		for id, ok := range seen {
			if !ok {
				t.Fatalf("pieceRows %d: row %d never handed out", pieceRows, id)
			}
		}
	}
}

// Two OVER clauses have no one order to emit in, a partition past the bound
// is not evaluated on one core, and an empty frame has no plan: each keeps
// the input-ordered form.
func TestComputeWindowOrderedDeclines(t *testing.T) {
	f, index := orderedFrame(2000, 10)
	asc := Spec{PartitionBy: []string{"g"}, OrderBy: []Order{{Column: "o"}}}
	desc := Spec{PartitionBy: []string{"g"}, OrderBy: []Order{{Column: "o", Desc: true}}}
	rn := func(w Spec) Call {
		return Call{Call: transforms.Call{Fn: "row_number"}, Window: w, OwnerIdx: 2, Field: frame.Field{Kind: frame.KindInt}}
	}
	if _, ok, err := ComputeOrdered([]Call{rn(asc), rn(desc)}, f, index, 100, 1<<20); ok || err != nil {
		t.Fatalf("two clauses: ok %v, err %v", ok, err)
	}
	if _, ok, err := ComputeOrdered([]Call{rn(asc)}, f, index, 100, 50); ok || err != nil {
		t.Fatalf("a partition past the bound: ok %v, err %v", ok, err)
	}
	if _, ok, err := ComputeOrdered([]Call{rn(asc)}, f, index, 100, 1<<20); !ok || err != nil {
		t.Fatalf("one clause: ok %v, err %v", ok, err)
	}
	empty := frame.New(f.Fields)
	if _, ok, err := ComputeOrdered([]Call{rn(asc)}, empty, index, 100, 1<<20); ok || err != nil {
		t.Fatalf("empty frame: ok %v, err %v", ok, err)
	}
	bad := rn(Spec{PartitionBy: []string{"nope"}, OrderBy: []Order{{Column: "o"}}})
	if _, _, err := ComputeOrdered([]Call{bad}, f, index, 100, 1<<20); err == nil {
		t.Fatal("an unknown partition column is an error")
	}
}

// The plan's order is taken when the answers are more to put back than the
// rows are to move, and not otherwise: a ranking is four bytes, a navigation
// function its index and the value it fetches, an aggregate eight.
func TestOrderedMovesLess(t *testing.T) {
	f, _ := orderedFrame(2000, 50) // five bigint columns and a one-letter string: 57 bytes a row
	w := Spec{PartitionBy: []string{"g"}, OrderBy: []Order{{Column: "o"}}}
	mk := func(fn string, owner int) Call {
		return Call{Call: transforms.Call{Fn: fn}, Window: w, OwnerIdx: owner}
	}
	repeat := func(c Call, n int) []Call {
		out := make([]Call, n)
		for i := range out {
			out[i] = c
		}
		return out
	}
	for _, tc := range []struct {
		name  string
		calls []Call
		want  bool
	}{
		{"one ranking", repeat(mk("row_number", 2), 1), false},
		{"fourteen rankings, 56 bytes", repeat(mk("rank", 2), 14), false},
		{"fifteen rankings, 60 bytes", repeat(mk("rank", 2), 15), true},
		{"seven fractional rankings, 56 bytes", repeat(mk("cume_dist", 2), 7), false},
		{"eight aggregates, 64 bytes", repeat(mk("sum", 2), 8), true},
		{"four lags of a bigint, 48 bytes", repeat(mk("lag", 2), 4), false},
		{"five lags of a bigint, 60 bytes", repeat(mk("lag", 2), 5), true},
		{"three lags of a string, 63 bytes", repeat(mk("first_value", 5), 3), true},
	} {
		if got := OrderedMovesLess(tc.calls, f); got != tc.want {
			t.Errorf("%s: ordered %v, want %v", tc.name, got, tc.want)
		}
	}
	narrow := frame.NewFromColumns(f.Fields[:2], []*frame.Column{f.Col(0), f.Col(1)})
	if !OrderedMovesLess(append(repeat(mk("row_number", 1), 2), mk("lag", 1)), narrow) {
		t.Error("twenty bytes of answers over sixteen bytes of row: the plan's order moves less")
	}
}
