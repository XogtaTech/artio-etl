package aggregate

import (
	"fmt"
	"math"
	"math/rand" // nosemgrep: go.lang.security.audit.crypto.math_random.math-random-used -- test code
	"reflect"
	"runtime"
	"strconv"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// extInput is vectorInput's sibling for the extended aggregates: keys of every
// kind (a date among them), value columns of every kind, ties, NaN and signed
// zero among the floats, groups whose every value is null, and a good share of
// single-row groups when groups is close to n.
func extInput(n, groups int, seed int64) *frame.Frame {
	r := rand.New(rand.NewSource(seed))
	f := frame.NewSized([]frame.Field{
		{Name: "ki", Kind: frame.KindInt},
		{Name: "kd", Kind: frame.KindDate},
		{Name: "ks", Kind: frame.KindString},
		{Name: "kb", Kind: frame.KindBool},
		{Name: "kw", Kind: frame.KindInt}, // a wide-range key, to force dense coding
		{Name: "vi", Kind: frame.KindInt},
		{Name: "vf", Kind: frame.KindFloat},
		{Name: "vz", Kind: frame.KindFloat}, // ties, NaN, signed zero
		frame.DecimalField("vd", 18, 2),
		{Name: "vs", Kind: frame.KindString},
		{Name: "vb", Kind: frame.KindBool},
		{Name: "vt", Kind: frame.KindTimestamp},
		{Name: "vo", Kind: frame.KindInt}, // an ordering column with many ties
	}, n)
	day := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	zs := []float64{0, math.Copysign(0, -1), math.NaN(), 1.5, 2.5, -3, math.Inf(1)}
	for i := 0; i < n; i++ {
		g := r.Intn(groups)
		col := 0
		put := func(v frame.Value) { f.Col(col).Append(v); col++ }
		null := func(k frame.Kind) { f.Col(col).Append(frame.NullOf(k)); col++ }
		if r.Intn(40) == 0 {
			null(frame.KindInt)
		} else {
			put(frame.Int(int64(g - groups/3)))
		}
		if r.Intn(40) == 0 {
			null(frame.KindDate)
		} else {
			put(frame.Date(day.AddDate(0, 0, g%400)))
		}
		if r.Intn(50) == 0 {
			null(frame.KindString)
		} else {
			put(frame.Str("k" + strconv.Itoa(g%97)))
		}
		if r.Intn(30) == 0 {
			null(frame.KindBool)
		} else {
			put(frame.Bool(g%3 == 0))
		}
		if r.Intn(30) == 0 {
			null(frame.KindInt)
		} else {
			put(frame.Int(int64(g%11) * 1_000_000_007_000_000))
		}
		allNull := g%groups == 7
		maybe := func(k frame.Kind, make func() frame.Value) {
			if allNull || r.Intn(7) == 0 {
				null(k)
			} else {
				put(make())
			}
		}
		maybe(frame.KindInt, func() frame.Value { return frame.Int(int64(r.Intn(200_000) - 100_000)) })
		maybe(frame.KindFloat, func() frame.Value {
			return frame.Float((r.Float64() - 0.5) * math.Pow(10, float64(r.Intn(8))))
		})
		maybe(frame.KindFloat, func() frame.Value { return frame.Float(zs[r.Intn(len(zs))]) })
		maybe(frame.KindDecimal, func() frame.Value { return frame.Decimal(int64(r.Intn(50_000)-25_000), 2) })
		maybe(frame.KindString, func() frame.Value { return frame.Str("v" + strconv.Itoa(r.Intn(60))) })
		maybe(frame.KindBool, func() frame.Value { return frame.Bool(r.Intn(3) != 0) })
		maybe(frame.KindTimestamp, func() frame.Value {
			return frame.Time(day.Add(time.Duration(r.Intn(1000)) * time.Microsecond * 7))
		})
		if r.Intn(8) == 0 {
			null(frame.KindInt)
		} else {
			put(frame.Int(int64(r.Intn(5))))
		}
	}
	return f
}

// extBatches are groups of aggregates, each of which the vector path takes
// whole; the test checks that, so a batch cannot quietly become a row-path
// comparison with itself.
func extBatches() map[string][]Spec {
	by := func(c string) []Arg { return []Arg{colArg(c)} }
	return map[string][]Spec{
		"moments": {
			{Column: "vi", Fn: "stddev"}, {Column: "vi", Fn: "stddev_samp"}, {Column: "vi", Fn: "stddev_pop"},
			{Column: "vi", Fn: "variance"}, {Column: "vi", Fn: "var_samp"}, {Column: "vi", Fn: "var_pop"},
			{Column: "vf", Fn: "stddev_samp"}, {Column: "vf", Fn: "var_pop"}, {Column: "vf", Fn: "skewness"},
			{Column: "vf", Fn: "kurtosis"}, {Column: "vi", Fn: "skewness"}, {Column: "vz", Fn: "variance"},
			{Column: "vf", Fn: "sum"}, {Column: "vf", Fn: "avg"}, {Column: "vi", Fn: "count"},
		},
		"cov": {
			{Column: "vf", Fn: "covar_pop", Args: by("vi")}, {Column: "vi", Fn: "covar_samp", Args: by("vf")},
			{Column: "vf", Fn: "corr", Args: by("vi")}, {Column: "vf", Fn: "covar_pop", Args: by("vz")},
			{Column: "vi", Fn: "covar_samp", Args: by("vo")},
		},
		"bool": {
			{Column: "vb", Fn: "bool_and"}, {Column: "vb", Fn: "bool_or"}, {Column: "vb", Fn: "every"},
			{Column: "vb", Fn: "any"}, {Column: "vb", Fn: "count_if"}, {Column: "vb", Fn: "count"},
		},
		"first": {
			{Column: "vi", Fn: "any_value"}, {Column: "vf", Fn: "any_value", Args: []Arg{lit(true)}},
			{Column: "vs", Fn: "any_value"}, {Column: "vs", Fn: "first", Args: []Arg{lit(true)}},
			{Column: "vs", Fn: "last"}, {Column: "vd", Fn: "last", Args: []Arg{lit(true)}},
			{Column: "vb", Fn: "first"}, {Column: "vt", Fn: "any_value", Args: []Arg{lit(true)}},
			{Column: "vz", Fn: "first"}, {Column: "vi", Fn: "last"},
		},
		"by": {
			{Column: "vi", Fn: "max_by", Args: by("vo")}, {Column: "vi", Fn: "min_by", Args: by("vo")},
			{Column: "vs", Fn: "max_by", Args: by("vz")}, {Column: "vs", Fn: "min_by", Args: by("vz")},
			{Column: "vd", Fn: "max_by", Args: by("vt")}, {Column: "vf", Fn: "min_by", Args: by("vt")},
			{Column: "vt", Fn: "max_by", Args: by("vf")}, {Column: "vb", Fn: "min_by", Args: by("vi")},
			{Column: "vz", Fn: "max_by", Args: by("vz")}, {Column: "vi", Fn: "max_by", Args: by("kd")},
		},
		"distinct": {
			{Column: "vi", Fn: "count", Distinct: true}, {Column: "vf", Fn: "count", Distinct: true},
			{Column: "vz", Fn: "count", Distinct: true}, {Column: "vs", Fn: "count", Distinct: true},
			{Column: "vb", Fn: "count", Distinct: true}, {Column: "vd", Fn: "count", Distinct: true},
			{Column: "vt", Fn: "count", Distinct: true}, {Column: "vi", Fn: "sum", Distinct: true},
			{Column: "vi", Fn: "avg", Distinct: true}, {Column: "vf", Fn: "sum", Distinct: true},
			{Column: "vf", Fn: "avg", Distinct: true}, {Column: "vi", Fn: "try_sum", Distinct: true},
			{Column: "vi", Fn: "count"}, {Column: "vf", Fn: "sum"},
		},
		"approx": {
			{Column: "vi", Fn: "approx_count_distinct"}, {Column: "vs", Fn: "approx_count_distinct"},
			{Column: "vt", Fn: "approx_count_distinct"}, {Column: "vz", Fn: "approx_count_distinct"},
			{Column: "vd", Fn: "approx_count_distinct"}, {Column: "vi", Fn: "count", Distinct: true},
		},
		"sketch": {
			{Column: "vf", Fn: "median"}, {Column: "vz", Fn: "median"},
			{Column: "vf", Fn: "percentile_approx", Args: []Arg{lit(0.5)}},
			{Column: "vi", Fn: "percentile_approx", Args: []Arg{lit(0.9), lit(100)}},
			{Column: "vf", Fn: "approx_percentile", Args: []Arg{lit(0.01), lit(50)}},
			{Column: "vz", Fn: "percentile_approx", Args: []Arg{lit(1.0)}},
		},
		"collect": {
			{Column: "vi", Fn: "collect_list"}, {Column: "vi", Fn: "collect_set"},
			{Column: "vf", Fn: "collect_set"}, {Column: "vz", Fn: "collect_list"},
			{Column: "vs", Fn: "collect_set"}, {Column: "vs", Fn: "array_agg"},
			{Column: "vb", Fn: "collect_set"}, {Column: "vd", Fn: "collect_list"},
			{Column: "vt", Fn: "collect_set"}, {Column: "vt", Fn: "collect_list"},
		},
		"extremes": {
			{Column: "vs", Fn: "min"}, {Column: "vs", Fn: "max"},
			{Column: "vt", Fn: "min"}, {Column: "vt", Fn: "max"},
			{Column: "kd", Fn: "min"}, {Column: "kd", Fn: "max"},
			{Column: "ks", Fn: "max"}, {Column: "vi", Fn: "min"}, {Column: "vi", Fn: "count"},
		},
		"listagg": {
			{Column: "vs", Fn: "listagg", Args: []Arg{lit(",")}}, {Column: "vs", Fn: "string_agg"},
			{Column: "vi", Fn: "listagg", Args: []Arg{lit("; ")}}, {Column: "vb", Fn: "listagg", Args: []Arg{lit("|")}},
			{Column: "vs", Fn: "listagg", Args: []Arg{lit("")}},
		},
	}
}

func aliased(specs []Spec) []Spec {
	out := append([]Spec(nil), specs...)
	for i := range out {
		out[i].Alias = fmt.Sprintf("c%d", i)
	}
	return out
}

func vectorTakes(t *testing.T, f *frame.Frame, keys []string, specs []Spec) bool {
	t.Helper()
	specs = canonicalSpecs(specs)
	_, keyIdx, specIdx, err := resolve(f.Fields, keys, specs)
	if err != nil {
		t.Fatal(err)
	}
	return vectorisable(f, keyIdx, specIdx, specs)
}

// Every aggregate vector_ext.go answers gives the row path's answer to the
// bit, at one, three and twelve workers, on keys of every kind and composite
// ones, with nulls, all-null groups and (at the high group count) mostly
// single-row groups.
func TestExtendedAggregatesMatchRowPath(t *testing.T) {
	keySets := [][]string{
		{"ki"}, {"kd"}, {"ks"}, {"kb"}, {"ks", "kd"}, {"ki", "kb", "ks"}, {"kw", "ki"}, {"kw", "kd", "ks", "kb"},
	}
	// Every key set at small sizes; at the sizes that engage the workers, the
	// kinds that differ: an int, a string with a date, and four columns.
	bigKeys := [][]string{{"ki"}, {"kw", "kd", "ks", "kb"}}
	cases := []struct{ n, groups int }{{300, 20}, {vectorThreshold * 2, 60}, {vectorThreshold * 2, 30_000}}
	for _, c := range cases {
		f := extInput(c.n, c.groups, int64(c.n+c.groups))
		for name, batch := range extBatches() {
			specs := aliased(batch)
			for _, keys := range func() [][]string {
				if c.n > 1000 {
					return bigKeys
				}
				return keySets
			}() {
				if !vectorTakes(t, f, keys, specs) {
					t.Fatalf("batch %s with keys %v did not take the vector path", name, keys)
				}
				var want *frame.Frame
				var wantErr error
				withRowPath(t, func() { want, wantErr = Apply(f, keys, specs) })
				for _, workers := range []int{1, 3, 12} {
					got, err := ApplyWith(f, keys, specs, workers)
					what := fmt.Sprintf("%s n=%d groups=%d keys=%v workers=%d", name, c.n, c.groups, keys, workers)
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

// About a million groups, nearly all of one row: the per-group state is
// geometric slices, not objects, and the answers still match.
func TestExtendedAggregatesAtAMillionGroups(t *testing.T) {
	if testing.Short() {
		t.Skip("a million groups on the row path takes seconds")
	}
	f := extInput(1_200_000, 1_000_000, 5)
	specs := aliased([]Spec{
		{Column: "vf", Fn: "stddev_samp"}, {Column: "vf", Fn: "var_pop"}, {Column: "vf", Fn: "kurtosis"},
		{Column: "vb", Fn: "bool_and"}, {Column: "vs", Fn: "any_value"}, {Column: "vs", Fn: "max_by", Args: []Arg{colArg("vf")}},
		{Column: "vi", Fn: "count", Distinct: true}, {Column: "vi", Fn: "approx_count_distinct"},
		{Column: "vf", Fn: "median"}, {Column: "vf", Fn: "percentile_approx", Args: []Arg{lit(0.5)}},
		{Column: "vi", Fn: "collect_set"}, {Column: "vs", Fn: "listagg", Args: []Arg{lit(",")}},
		{Column: "vf", Fn: "covar_samp", Args: []Arg{colArg("vf")}}, {Column: "vf", Fn: "sum"},
	})
	keys := []string{"ki", "ks"}
	if !vectorTakes(t, f, keys, specs) {
		t.Fatal("not vectorised")
	}
	// All fourteen together on the vector path, at each worker count; the
	// answers at three and twelve workers are bit-identical to one worker's.
	var got *frame.Frame
	for _, workers := range []int{1, 3, 12} {
		g, err := ApplyWith(f, keys, specs, workers)
		if err != nil {
			t.Fatal(err)
		}
		if got == nil {
			got = g
			continue
		}
		sameFrames(t, g, got, fmt.Sprintf("million groups, workers=%d against workers=1", workers))
	}
	if got.NumRows() < 500_000 {
		t.Fatalf("only %d groups", got.NumRows())
	}
	// The row path is the reference, computed one aggregate at a time: all
	// fourteen at once hold about 7 GB on the row path, which a 6 GB test
	// machine cannot give it, and each aggregate's answer does not depend on
	// the others beside it.
	for i, s := range specs {
		var want *frame.Frame
		withRowPath(t, func() {
			var err error
			if want, err = Apply(f, keys, []Spec{s}); err != nil {
				t.Fatal(err)
			}
		})
		cols := append(make([]int, 0, len(keys)+1), 0, 1, len(keys)+i)
		sameColumns(t, got, want, cols, fmt.Sprintf("million groups, %s", s.Fn))
		want = nil
		runtime.GC()
	}
}

// sameColumns is sameFrames for want's columns against the columns of got
// that cols names, in order.
func sameColumns(t *testing.T, got, want *frame.Frame, cols []int, what string) {
	t.Helper()
	if got.NumRows() != want.NumRows() || len(cols) != want.NumCols() {
		t.Fatalf("%s: %d rows and %d columns, want %dx%d", what, got.NumRows(), len(cols), want.NumRows(), want.NumCols())
	}
	for c, gc := range cols {
		if !reflect.DeepEqual(got.Fields[gc], want.Fields[c]) {
			t.Fatalf("%s: field %d is %+v, want %+v", what, gc, got.Fields[gc], want.Fields[c])
		}
	}
	for r := 0; r < want.NumRows(); r++ {
		for c, gc := range cols {
			a, b := got.At(r, gc), want.At(r, c)
			if a.Null != b.Null || a.Kind != b.Kind || (!a.Null && a.String() != b.String()) {
				t.Fatalf("%s: row %d col %d (%s) is %s (null=%v), want %s (null=%v)",
					what, r, c, want.Fields[c].Name, a, a.Null, b, b.Null)
			}
		}
	}
}

// A percentile_approx group past the sketch's head size folds and compresses
// as the row path's one-at-a-time insert does.
func TestSketchOverTheHeadSizeMatchesRowPath(t *testing.T) {
	f := frame.NewSized([]frame.Field{{Name: "g", Kind: frame.KindInt}, {Name: "v", Kind: frame.KindFloat}}, 400_000)
	r := rand.New(rand.NewSource(3))
	for i := 0; i < 400_000; i++ {
		f.Col(0).Append(frame.Int(int64(i % 3)))
		f.Col(1).Append(frame.Float(r.NormFloat64() * 100))
	}
	specs := []Spec{
		{Column: "v", Fn: "percentile_approx", Args: []Arg{lit(0.5), lit(100)}, Alias: "a"},
		{Column: "v", Fn: "percentile_approx", Args: []Arg{lit(0.99)}, Alias: "b"},
		{Column: "v", Fn: "median", Alias: "c"},
	}
	var want *frame.Frame
	withRowPath(t, func() { want, _ = Apply(f, []string{"g"}, specs) })
	for _, w := range []int{1, 12} {
		got, err := ApplyWith(f, []string{"g"}, specs, w)
		if err != nil {
			t.Fatal(err)
		}
		sameFrames(t, got, want, fmt.Sprintf("sketch workers=%d", w))
	}
}

// A sum of integers that overflows, and a corr over a column with no spread,
// fail on the vector path as they do on the row path.
func TestExtendedAggregatesRefuseLikeTheRowPath(t *testing.T) {
	f := frame.New([]frame.Field{
		{Name: "g", Kind: frame.KindInt}, {Name: "x", Kind: frame.KindInt}, {Name: "y", Kind: frame.KindFloat},
	})
	for _, x := range []int64{math.MaxInt64, math.MaxInt64 - 1, 5} {
		f.Col(0).Append(frame.Int(1))
		f.Col(1).Append(frame.Int(x))
		f.Col(2).Append(frame.Float(2))
	}
	for _, specs := range [][]Spec{
		{{Column: "x", Fn: "sum", Distinct: true}},
		{{Column: "x", Fn: "corr", Args: []Arg{colArg("y")}}},
	} {
		if !vectorTakes(t, f, []string{"g"}, specs) {
			t.Fatalf("%v not vectorised", specs[0].Fn)
		}
		var wantErr error
		withRowPath(t, func() { _, wantErr = Apply(f, []string{"g"}, specs) })
		_, err := Apply(f, []string{"g"}, specs)
		if wantErr == nil || err == nil || err.Error() != wantErr.Error() {
			t.Errorf("%s: vector error %v, row error %v", specs[0].Fn, err, wantErr)
		}
	}
	try := []Spec{{Column: "x", Fn: "try_sum", Distinct: true}}
	got, err := Apply(f, []string{"g"}, try)
	if err != nil || !got.At(0, 1).Null {
		t.Errorf("try_sum(DISTINCT) past int64 = %v, %v, want NULL", got.At(0, 1), err)
	}
}
