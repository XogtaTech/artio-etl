package transforms

import (
	"fmt"
	"math"
	"math/rand"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/xogtatech/snook-etl/internal/frame"
)

// refWindow is a deliberately naive window evaluator: group by rendered key,
// sort each group with a comparator over frame.Value, and answer every
// function from its definition with Spark's default frame (RANGE BETWEEN
// UNBOUNDED PRECEDING AND CURRENT ROW when ordered, the whole partition when
// not). The vectorised plan must agree with it cell for cell.
func refWindow(call Call, w Window, owner int, in *frame.Frame, index map[string]int) []frame.Value {
	n := in.NumRows()
	groups := map[string][]int{}
	var keys []string
	for r := 0; r < n; r++ {
		var b strings.Builder
		for _, name := range w.PartitionBy {
			v := in.Col(index[name]).At(r)
			k, ok := v.Key()
			if !ok {
				k = "\x00null"
			}
			frame.WriteKeyPart(&b, k)
		}
		k := b.String()
		if _, seen := groups[k]; !seen {
			keys = append(keys, k)
		}
		groups[k] = append(groups[k], r)
	}
	cmp := func(a, b int) int {
		for _, o := range w.OrderBy {
			c := windowCompare(in.Col(index[o.Column]).At(a), in.Col(index[o.Column]).At(b))
			if o.Desc {
				c = -c
			}
			if c != 0 {
				return c
			}
		}
		return 0
	}
	peers := func(a, b int) bool {
		for _, o := range w.OrderBy {
			if windowCompare(in.Col(index[o.Column]).At(a), in.Col(index[o.Column]).At(b)) != 0 {
				return false
			}
		}
		return true
	}
	out := make([]frame.Value, n)
	ownerCol := in.Col(owner)
	kind := ownerCol.Kind()
	argInt := func(i, def int) int {
		if len(call.Args) > i {
			switch v := call.Args[i].Value.(type) {
			case int:
				return v
			case float64:
				return int(v)
			}
		}
		return def
	}
	for _, key := range keys {
		rows := groups[key]
		sort.SliceStable(rows, func(a, b int) bool { return cmp(rows[a], rows[b]) < 0 })
		m := len(rows)
		for i, r := range rows {
			// frame end: last peer of i (ordered), or the partition end.
			fe := m - 1
			if len(w.OrderBy) > 0 {
				for fe = i; fe+1 < m && peers(rows[fe+1], r); fe++ {
				}
			}
			ps := i
			for ps > 0 && peers(rows[ps-1], r) {
				ps--
			}
			switch call.Fn {
			case "row_number":
				out[r] = frame.Int(int64(i + 1))
			case "rank":
				out[r] = frame.Int(int64(ps + 1))
			case "dense_rank":
				d := 1
				for j := 1; j <= ps; j++ {
					if !peers(rows[j-1], rows[j]) {
						d++
					}
				}
				out[r] = frame.Int(int64(d))
			case "percent_rank":
				if m == 1 {
					out[r] = frame.Float(0)
				} else {
					out[r] = frame.Float(float64(ps) / float64(m-1))
				}
			case "cume_dist":
				out[r] = frame.Float(float64(fe+1) / float64(m))
			case "ntile":
				out[r] = frame.Int(int64(i*argInt(0, 1)/m + 1))
			case "lag", "lead":
				j := i - argInt(0, 1)
				if call.Fn == "lead" {
					j = i + argInt(0, 1)
				}
				switch {
				case j >= 0 && j < m:
					out[r] = ownerCol.At(rows[j])
				case len(call.Args) >= 2 && call.Args[1].Kind == ArgLiteral && call.Args[1].Value != nil:
					out[r] = resolved{raw: call.Args[1].Value, lit: true}.asValue()
				default:
					out[r] = frame.NullOf(kind)
				}
			case "first_value", "last_value", "nth_value":
				ignore := false
				k := 1
				if call.Fn == "nth_value" {
					k = argInt(0, 1)
					ignore = len(call.Args) > 1
				} else {
					ignore = len(call.Args) > 0
				}
				var visible []frame.Value
				for j := 0; j <= fe; j++ {
					v := ownerCol.At(rows[j])
					if ignore && v.Null {
						continue
					}
					visible = append(visible, v)
				}
				res := frame.NullOf(kind)
				switch {
				case call.Fn == "last_value" && len(visible) > 0:
					res = visible[len(visible)-1]
				case call.Fn != "last_value" && len(visible) >= k:
					res = visible[k-1]
				}
				out[r] = res
			default: // aggregates over the frame
				var cnt int64
				var sf float64
				var si int64
				var best frame.Value
				have := false
				for j := 0; j <= fe; j++ {
					v := ownerCol.At(rows[j])
					if v.Null {
						continue
					}
					cnt++
					if f, ok := v.AsFloat(); ok {
						sf += f
						si += int64(f)
					}
					if !have || (call.Fn == "min" && compareValues(v, best) < 0) ||
						(call.Fn == "max" && compareValues(v, best) > 0) {
						best, have = v, true
					}
				}
				switch call.Fn {
				case "count":
					out[r] = frame.Int(cnt)
				case "sum":
					switch {
					case cnt == 0:
						out[r] = frame.NullOf(WindowResultKind("sum", kind))
					case kind == frame.KindInt:
						out[r] = frame.Int(si)
					default:
						out[r] = frame.Float(sf)
					}
				case "avg":
					if cnt == 0 {
						out[r] = frame.NullOf(frame.KindFloat)
					} else {
						out[r] = frame.Float(sf / float64(cnt))
					}
				default:
					if !have {
						out[r] = frame.NullOf(kind)
					} else {
						out[r] = best
					}
				}
			}
		}
	}
	return out
}

func randomWindowFrame(n int, seed int64) (*frame.Frame, map[string]int) {
	r := rand.New(rand.NewSource(seed))
	f := frame.NewSized([]frame.Field{
		{Name: "ki", Kind: frame.KindInt},
		{Name: "kt", Kind: frame.KindTimestamp},
		{Name: "kb", Kind: frame.KindBool},
		{Name: "ks", Kind: frame.KindString},
		{Name: "oi", Kind: frame.KindInt},
		{Name: "of", Kind: frame.KindFloat},
		{Name: "ot", Kind: frame.KindTimestamp},
		{Name: "os", Kind: frame.KindString},
		{Name: "v", Kind: frame.KindInt},
		{Name: "vf", Kind: frame.KindFloat},
		{Name: "vs", Kind: frame.KindString},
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
		app(3, frame.Str(fmt.Sprintf("k%d", g%17)), 30)
		app(4, frame.Int(int64(r.Intn(50)-25)), 15) // ties, so peers and stability matter
		app(5, frame.Float(float64(r.Intn(30))/4-3), 15)
		app(6, frame.Time(base.Add(time.Duration(r.Intn(100))*time.Minute)), 15)
		app(7, frame.Str(fmt.Sprintf("s%02d", r.Intn(30))), 15)
		app(8, frame.Int(int64(i)), 9)
		app(9, frame.Float(float64(r.Intn(1000))/8), 9)
		app(10, frame.Str(fmt.Sprintf("v%03d", r.Intn(500))), 9)
	}
	index := map[string]int{}
	for i, fl := range f.Fields {
		index[fl.Name] = i
	}
	return f, index
}

func sameValues(t *testing.T, label string, got, want []frame.Value) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: %d rows, want %d", label, len(got), len(want))
	}
	for i := range want {
		a, b := got[i], want[i]
		if a.Null != b.Null {
			t.Fatalf("%s: row %d null=%v (%s), reference null=%v (%s)", label, i, a.Null, a, b.Null, b)
		}
		if a.Null {
			continue
		}
		if fa, ok := a.AsFloat(); ok && a.Kind == frame.KindFloat {
			fb, _ := b.AsFloat()
			if math.Abs(fa-fb) > 1e-9*math.Max(1, math.Abs(fb)) {
				t.Fatalf("%s: row %d is %v, reference %v", label, i, fa, fb)
			}
			continue
		}
		if a.String() != b.String() {
			t.Fatalf("%s: row %d is %s, reference %s", label, i, a, b)
		}
	}
}

// The vectorised plan (hash-partitioned, key-sorted, evaluated in parallel
// chunks) is a faster way to the naive evaluator's answer: same partitions,
// same order within them, nulls in the same places, every function, across
// int, timestamp, bool and string partition keys and int, float, timestamp and
// string order columns, ascending and descending, one column and several.
func TestVectorisedWindowMatchesReference(t *testing.T) {
	arg := func(v any) Arg { return Arg{Kind: ArgLiteral, Value: v} }
	type fc struct {
		call  Call
		owner string
	}
	all := []fc{
		{Call{Fn: "row_number"}, "v"}, {Call{Fn: "rank"}, "v"}, {Call{Fn: "dense_rank"}, "v"},
		{Call{Fn: "percent_rank"}, "v"}, {Call{Fn: "cume_dist"}, "v"},
		{Call{Fn: "ntile", Args: []Arg{arg(4)}}, "v"},
		{Call{Fn: "lag"}, "v"}, {Call{Fn: "lead"}, "vs"},
		{Call{Fn: "lag", Args: []Arg{arg(3), arg(7)}}, "v"},
		{Call{Fn: "lead", Args: []Arg{arg(2), arg("zz")}}, "vs"},
		{Call{Fn: "first_value"}, "v"}, {Call{Fn: "last_value"}, "v"}, {Call{Fn: "last_value"}, "vs"},
		{Call{Fn: "nth_value", Args: []Arg{arg(2)}}, "vf"},
		{Call{Fn: "first_value", Args: []Arg{arg(true)}}, "v"},
		{Call{Fn: "last_value", Args: []Arg{arg(true)}}, "v"},
		{Call{Fn: "nth_value", Args: []Arg{arg(3), arg(true)}}, "v"},
		{Call{Fn: "sum"}, "v"}, {Call{Fn: "sum"}, "vf"}, {Call{Fn: "avg"}, "v"}, {Call{Fn: "count"}, "v"},
		{Call{Fn: "count"}, "vs"}, {Call{Fn: "min"}, "vs"}, {Call{Fn: "max"}, "vf"}, {Call{Fn: "min"}, "v"},
	}
	cheap := []fc{ // no per-row frame scan in the reference
		{Call{Fn: "row_number"}, "v"}, {Call{Fn: "rank"}, "v"}, {Call{Fn: "lag"}, "v"},
		{Call{Fn: "ntile", Args: []Arg{arg(3)}}, "v"}, {Call{Fn: "percent_rank"}, "v"},
	}
	run := func(f *frame.Frame, index map[string]int, parts []string, orders []WindowOrder, fns []fc) {
		w := Window{PartitionBy: parts, OrderBy: orders}
		for _, c := range fns {
			if orders == nil && !windowAggregate(c.call.Fn) {
				continue
			}
			label := fmt.Sprintf("n=%d %s(%s) part=%v order=%v", f.NumRows(), c.call.Fn, c.owner, parts, orders)
			got, err := ComputeWindow(c.call, w, index[c.owner], f, index)
			if err != nil {
				t.Fatalf("%s: %v", label, err)
			}
			sameValues(t, label, got, refWindow(c.call, w, index[c.owner], f, index))
		}
	}
	orderSets := [][]WindowOrder{
		{{Column: "oi", Desc: true}},
		{{Column: "of"}},
		{{Column: "ot", Desc: true}, {Column: "oi"}},
		{{Column: "os"}},
		{{Column: "os", Desc: true}, {Column: "of", Desc: true}},
		nil, // unordered: only the aggregates apply
	}
	f, index := randomWindowFrame(1500, 1)
	for _, parts := range [][]string{{"ki"}, {"kt"}, {"kb"}, {"ks"}, {"ki", "ks"}, nil} {
		for _, orders := range orderSets {
			run(f, index, parts, orders, all)
		}
	}
	if testing.Short() {
		return
	}
	// Large enough for the radix sort (groups of 2048+), the multi-range
	// scatter (32768+ rows) and the parallel chunks.
	f, index = randomWindowFrame(40000, 2)
	for _, orders := range []([]WindowOrder){orderSets[0], orderSets[2], orderSets[3]} {
		run(f, index, []string{"ks"}, orders, []fc{all[0], all[11], all[17]})
		run(f, index, nil, orders, cheap[:3])
	}
}
