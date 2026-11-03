package transforms

import (
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/xogtatech/snook-etl/internal/frame"
)

// The packed partitioning and the stored-value ordering are a faster way to
// the rendered path's answer: same partitions, same order within them, nulls
// in the same places, for every window function, over int, timestamp and
// bool keys with int, float and timestamp order columns.
func TestPackedWindowMatchesRenderedWindow(t *testing.T) {
	r := rand.New(rand.NewSource(3))
	const n = 4000
	f := frame.NewSized([]frame.Field{
		{Name: "ki", Kind: frame.KindInt},
		{Name: "kt", Kind: frame.KindTimestamp},
		{Name: "kb", Kind: frame.KindBool},
		{Name: "oi", Kind: frame.KindInt},
		{Name: "of", Kind: frame.KindFloat},
		{Name: "ot", Kind: frame.KindTimestamp},
		{Name: "v", Kind: frame.KindInt},
	}, n)
	base := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	for i := 0; i < n; i++ {
		g := r.Intn(40)
		app := func(c int, v frame.Value, nullOdds int) {
			if nullOdds > 0 && r.Intn(nullOdds) == 0 {
				f.Col(c).AppendNull()
			} else {
				f.Col(c).Append(v)
			}
		}
		app(0, frame.Int(int64(g-10)), 30)
		app(1, frame.Time(base.Add(time.Duration(g)*time.Hour)), 30)
		app(2, frame.Bool(g%2 == 0), 30)
		app(3, frame.Int(int64(r.Intn(50))), 15) // ties, so peers and stability matter
		app(4, frame.Float(float64(r.Intn(30))/4), 15)
		app(5, frame.Time(base.Add(time.Duration(r.Intn(100))*time.Minute)), 15)
		app(6, frame.Int(int64(i)), 0)
	}
	index := map[string]int{}
	for i, fl := range f.Fields {
		index[fl.Name] = i
	}
	fns := []string{"row_number", "rank", "dense_rank", "percent_rank", "cume_dist", "first_value", "last_value", "lag", "lead"}
	for _, key := range []string{"ki", "kt", "kb"} {
		for _, orders := range [][]WindowOrder{
			{{Column: "oi", Desc: true}},
			{{Column: "of"}},
			{{Column: "ot", Desc: true}, {Column: "oi"}},
		} {
			for _, fn := range fns {
				call := Call{Fn: fn}
				w := Window{PartitionBy: []string{key}, OrderBy: orders}
				packedWindows = true
				got, err := ComputeWindow(call, w, index["v"], f, index)
				if err != nil {
					t.Fatalf("%s over %s: %v", fn, key, err)
				}
				packedWindows = false
				want, err := ComputeWindow(call, w, index["v"], f, index)
				packedWindows = true
				if err != nil {
					t.Fatalf("%s over %s (rendered): %v", fn, key, err)
				}
				for i := range want {
					a, b := got[i], want[i]
					if a.Null != b.Null || (!a.Null && a.String() != b.String()) {
						t.Fatalf("%s partition %s order %v: row %d is %s (null=%v), rendered path gives %s (null=%v)",
							fn, key, fmt.Sprint(orders), i, a, a.Null, b, b.Null)
					}
				}
			}
		}
	}
}
