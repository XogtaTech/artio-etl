package aggregate

import (
	"fmt"
	"math"
	"math/rand" // nosemgrep: go.lang.security.audit.crypto.math_random.math-random-used -- test code
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// vectorInput is a frame with every key kind and column kind the vector path
// accepts, with nulls in the keys and the values, groups whose every value is
// null, a key of zero, negative numbers, and values spread so a sum of floats
// has rounding to get wrong.
func vectorInput(n, groups int, seed int64) *frame.Frame {
	r := rand.New(rand.NewSource(seed))
	f := frame.NewSized([]frame.Field{
		{Name: "ki", Kind: frame.KindInt},
		{Name: "kt", Kind: frame.KindTimestamp},
		{Name: "kb", Kind: frame.KindBool},
		{Name: "vi", Kind: frame.KindInt},
		{Name: "vf", Kind: frame.KindFloat},
		frame.DecimalField("vd", 18, 2),
		{Name: "vs", Kind: frame.KindString},
		{Name: "ks", Kind: frame.KindString}, // a string key: region-shaped, with nulls
		{Name: "vb", Kind: frame.KindBool},   // count_if's input, with nulls
	}, n)
	base := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	for i := 0; i < n; i++ {
		g := r.Intn(groups) - groups/3 // negative keys too, and zero
		if r.Intn(50) == 0 {
			f.Col(0).AppendNull()
		} else {
			f.Col(0).Append(frame.Int(int64(g)))
		}
		f.Col(1).Append(frame.Time(base.Add(time.Duration(g) * time.Hour)))
		f.Col(2).Append(frame.Bool(g%2 == 0))
		// Group 7 is all-null in every value column.
		allNull := g == 7
		if allNull || r.Intn(9) == 0 {
			f.Col(3).AppendNull()
		} else {
			f.Col(3).Append(frame.Int(int64(r.Intn(2_000_000) - 1_000_000)))
		}
		if allNull || r.Intn(9) == 0 {
			f.Col(4).AppendNull()
		} else {
			f.Col(4).Append(frame.Float((r.Float64() - 0.5) * math.Pow(10, float64(r.Intn(12)))))
		}
		if allNull || r.Intn(9) == 0 {
			f.Col(5).AppendNull()
		} else {
			f.Col(5).Append(frame.Decimal(int64(r.Intn(20_000_000)-10_000_000), 2))
		}
		if r.Intn(4) == 0 {
			f.Col(6).AppendNull()
		} else {
			f.Col(6).Append(frame.Str("s"))
		}
		if r.Intn(60) == 0 {
			f.Col(7).AppendNull()
		} else {
			f.Col(7).Append(frame.Str("region-" + strconv.Itoa(g)))
		}
		if allNull || r.Intn(5) == 0 {
			f.Col(8).AppendNull()
		} else {
			f.Col(8).Append(frame.Bool(r.Intn(3) == 0))
		}
	}
	return f
}

func sameFrames(t *testing.T, got, want *frame.Frame, what string) {
	t.Helper()
	if got.NumRows() != want.NumRows() || got.NumCols() != want.NumCols() {
		t.Fatalf("%s: %dx%d, want %dx%d", what, got.NumRows(), got.NumCols(), want.NumRows(), want.NumCols())
	}
	for c := range want.Fields {
		if !reflect.DeepEqual(got.Fields[c], want.Fields[c]) {
			t.Fatalf("%s: field %d is %+v, want %+v", what, c, got.Fields[c], want.Fields[c])
		}
	}
	for r := 0; r < want.NumRows(); r++ {
		for c := 0; c < want.NumCols(); c++ {
			a, b := got.At(r, c), want.At(r, c)
			if a.Null != b.Null || a.Kind != b.Kind || (!a.Null && a.String() != b.String()) {
				t.Fatalf("%s: row %d col %d (%s) is %s (null=%v), want %s (null=%v)",
					what, r, c, want.Fields[c].Name, a, a.Null, b, b.Null)
			}
		}
	}
}

func withRowPath(t *testing.T, fn func()) {
	t.Helper()
	vectorised = false
	defer func() { vectorised = true }()
	fn()
}

// The vector path is a faster way to get the row path's answer, including the
// order of the groups, the typed nulls of empty groups, and the exact decimal
// totals. Every key kind, every column kind, every function it accepts, at one
// worker and at many — and the many-worker answer is bit-identical, because no
// group is ever split between workers.
func TestVectorPathMatchesRowPathExactly(t *testing.T) {
	for _, n := range []int{300, vectorThreshold * 2} {
		f := vectorInput(n, 40, int64(n))
		for _, key := range []string{"ki", "kt", "kb", "ks"} {
			var specs []Spec
			for _, fn := range []string{"count", "sum", "avg", "min", "max"} {
				for _, col := range []string{"vi", "vf", "vd"} {
					specs = append(specs, Spec{Column: col, Fn: fn})
				}
			}
			for _, fn := range []string{"try_sum", "try_avg"} {
				for _, col := range []string{"vi", "vf", "vd"} {
					specs = append(specs, Spec{Column: col, Fn: fn})
				}
			}
			specs = append(specs, Spec{Column: "vs", Fn: "count"}, Spec{Column: key, Fn: "count"},
				Spec{Column: "vb", Fn: "count_if"}, Spec{Column: "vb", Fn: "count"})

			var want *frame.Frame
			withRowPath(t, func() {
				var err error
				want, err = Apply(f, []string{key}, specs)
				if err != nil {
					t.Fatal(err)
				}
			})
			for _, workers := range []int{1, 3, 12} {
				got, err := ApplyWith(f, []string{key}, specs, workers)
				if err != nil {
					t.Fatal(err)
				}
				sameFrames(t, got, want, fmt.Sprintf("n=%d key=%s workers=%d", n, key, workers))
			}
		}
	}
}

// What stays on the row path, and why: a widened column has no uniform
// storage, a multi-column count has nowhere to put its tuple, and the
// aggregates vector_ext.go does not take (mode, the bit aggregates, min and max
// of text, DISTINCT over anything but count, sum and avg). A string key is
// dictionary-encoded, and a composite key is folded into one int64.
func TestWhatTakesTheVectorPath(t *testing.T) {
	f := vectorInput(100, 5, 1)
	ok := func(keys []string, specs ...Spec) bool {
		_, keyIdx, specIdx, err := resolve(f.Fields, keys, specs)
		if err != nil {
			t.Fatal(err)
		}
		return vectorisable(f, keyIdx, specIdx, specs)
	}
	if !ok([]string{"ki"}, Spec{Column: "vi", Fn: "sum"}) {
		t.Error("an int key with sum(int) should take the vector path")
	}
	if !ok([]string{"kb"}, Spec{Column: "vs", Fn: "count"}) {
		t.Error("count over a string column needs only the null bitmap")
	}
	if !ok([]string{"vs"}, Spec{Column: "vi", Fn: "sum"}) {
		t.Error("a string key should take the vector path, dictionary-encoded")
	}
	if !ok([]string{"ki", "kb"}, Spec{Column: "vi", Fn: "sum"}) {
		t.Error("a composite key should take the vector path, folded into one int64")
	}
	if !ok([]string{"ki", "vs", "kt"}, Spec{Column: "vi", Fn: "sum"}) {
		t.Error("a composite key with a string should take the vector path")
	}
	if ok([]string{"vf"}, Spec{Column: "vi", Fn: "sum"}) {
		t.Error("a float key took the vector path")
	}
	if !ok([]string{"ki"}, Spec{Column: "vb", Fn: "count_if"}, Spec{Column: "vi", Fn: "try_sum"},
		Spec{Column: "vd", Fn: "try_avg"}) {
		t.Error("count_if over a boolean and try_sum / try_avg should take the vector path")
	}
	// A flag or an argument nothing on the vector path can honour must send
	// the spec to the row path, never be dropped on the vector one.
	for _, sp := range []Spec{
		{Column: "vi", Fn: "count", Args: []Arg{{Kind: ArgColumn, Value: "vf"}}},
		{Column: "vi", Fn: "count", Args: []Arg{{Kind: ArgColumn, Value: "vf"}}, Distinct: true},
		{Column: "vi", Fn: "stddev", Distinct: true},
		{Column: "vi", Fn: "collect_set", Distinct: true},
		{Column: "vi", Fn: "mode"},
		{Column: "vi", Fn: "bit_and"},
		{Column: "vi", Fn: "median"}, // an int median answers a float in an int column
		{Column: "vd", Fn: "stddev"},
		{Column: "vd", Fn: "sum", Distinct: true},
		{Column: "vs", Fn: "stddev"},
		{Column: "vi", Fn: "max_by", Args: []Arg{{Kind: ArgColumn, Value: "vs"}}},
		{Column: "vi", Fn: "corr", Args: []Arg{{Kind: ArgColumn, Value: "vb"}}},
		{Column: "vi", Fn: "sum", WithinGroup: []string{"vi"}},
	} {
		specs := []Spec{sp}
		_, keyIdx, specIdx, err := resolve(f.Fields, []string{"ki"}, specs)
		if err != nil {
			continue // refused before any path is chosen
		}
		if vectorisable(f, keyIdx, specIdx, specs) {
			t.Errorf("%s (distinct=%v, args=%d) took the vector path", sp.Fn, sp.Distinct, len(sp.Args))
		}
	}
	// And what vector_ext.go takes.
	for _, sp := range []Spec{
		{Column: "vi", Fn: "sum", Distinct: true}, {Column: "vi", Fn: "count", Distinct: true},
		{Column: "vi", Fn: "max_by", Args: []Arg{{Kind: ArgColumn, Value: "vf"}}},
		{Column: "vi", Fn: "any_value"}, {Column: "vs", Fn: "listagg"}, {Column: "vi", Fn: "stddev"},
		{Column: "vf", Fn: "median"}, {Column: "vf", Fn: "corr", Args: []Arg{{Kind: ArgColumn, Value: "vi"}}},
		{Column: "vb", Fn: "bool_and"}, {Column: "vs", Fn: "approx_count_distinct"},
	} {
		if !ok([]string{"ki"}, sp) {
			t.Errorf("%s did not take the vector path", sp.Fn)
		}
	}
	if vectorSpec(Spec{Column: "vi", Fn: "sum", WithinGroup: []string{"vi"}}, f.Col(3)) {
		t.Error("a spec with WITHIN GROUP took the vector path")
	}
	if !ok([]string{"ki"}, Spec{Column: "vs", Fn: "min"}) {
		t.Error("min over a string column did not take the vector path")
	}
	// A widened column: an int column handed a string.
	w := frame.New([]frame.Field{{Name: "k", Kind: frame.KindInt}, {Name: "v", Kind: frame.KindInt}})
	w.Col(0).Append(frame.Int(1))
	w.Col(1).Append(frame.Str("x"))
	_, keyIdx, specIdx, _ := resolve(w.Fields, []string{"k"}, []Spec{{Column: "v", Fn: "sum"}})
	if vectorisable(w, keyIdx, specIdx, []Spec{{Column: "v", Fn: "sum"}}) {
		t.Error("a widened value column took the vector path")
	}
}

// The group table grows past its initial size and keeps every key, including
// zero and negatives, mapped to the id it was first given.
func TestGroupTableGrowsAndKeepsIds(t *testing.T) {
	tb := newGroupTable()
	const n = 100_000
	for i := 0; i < n; i++ {
		k := int64(i*31 - 49_600) // key 0 is id 1600
		g, created := tb.id(k, int32(i))
		if !created || g != int32(i) {
			t.Fatalf("key %d: id %d created=%v, want %d created", k, g, created, i)
		}
	}
	for i := 0; i < n; i++ {
		k := int64(i*31 - 49_600) // key 0 is id 1600
		g, created := tb.id(k, -1)
		if created || g != int32(i) {
			t.Fatalf("key %d on second sight: id %d created=%v, want %d", k, g, created, i)
		}
	}
	if g, created := tb.id(0, -1); created || g != 1600 {
		t.Errorf("the zero key is confused with an empty slot: id %d created=%v, want 1600", g, created)
	}
}

// A sum past int64 does not wrap and does not carry on approximately: plain
// sum raises ARITHMETIC_OVERFLOW, as Spark does in ANSI mode, on both paths,
// and try_sum answers NULL. avg of an integer column is a double in Spark and
// never overflows, so it continues approximately. A decimal total past int64
// carries on exactly in 128 bits, as Spark's decimal(28,0) sum of a
// decimal(18,0) column does.
func TestVectorSumPastInt64Overflows(t *testing.T) {
	f := frame.New([]frame.Field{
		{Name: "k", Kind: frame.KindInt},
		{Name: "vi", Kind: frame.KindInt},
		frame.DecimalField("vd", 18, 0),
	})
	for i := 0; i < 20; i++ {
		f.Col(0).Append(frame.Int(1))
		f.Col(1).Append(frame.Int(math.MaxInt64 / 2))
		f.Col(2).Append(frame.Decimal(999_999_999_999_999_999, 0))
	}
	for _, fn := range []string{"sum"} {
		for _, col := range []string{"vi"} {
			specs := []Spec{{Column: col, Fn: fn}}
			withRowPath(t, func() {
				if _, err := Apply(f, []string{"k"}, specs); err == nil ||
					!strings.HasPrefix(err.Error(), "ARITHMETIC_OVERFLOW") {
					t.Errorf("row path %s(%s): err = %v, want ARITHMETIC_OVERFLOW", fn, col, err)
				}
			})
			if _, err := Apply(f, []string{"k"}, specs); err == nil ||
				!strings.HasPrefix(err.Error(), "ARITHMETIC_OVERFLOW") {
				t.Errorf("vector path %s(%s): err = %v, want ARITHMETIC_OVERFLOW", fn, col, err)
			}
		}
	}
	specs := []Spec{
		{Column: "vi", Fn: "try_sum"}, {Column: "vi", Fn: "avg"}, {Column: "vi", Fn: "try_avg"},
		{Column: "vd", Fn: "try_sum"}, {Column: "vd", Fn: "try_avg"},
	}
	var want *frame.Frame
	withRowPath(t, func() {
		var err error
		if want, err = Apply(f, []string{"k"}, specs); err != nil {
			t.Fatal(err)
		}
	})
	got, err := Apply(f, []string{"k"}, specs)
	if err != nil {
		t.Fatal(err)
	}
	sameFrames(t, got, want, "try_sum past int64")
	if !got.At(0, 1).Null {
		t.Errorf("try_sum past int64 is %v, want null", got.At(0, 1))
	}
	if v := got.At(0, 2); v.Null || v.F < 4e18 {
		t.Errorf("avg of an int column past int64 is %v, want about 4.6e18", v)
	}
	if got.At(0, 4).String() != "19999999999999999980" || got.At(0, 5).String() != "999999999999999999.0000" {
		t.Errorf("decimal try_sum/try_avg past int64 are %v, %v, want 19999999999999999980, 999999999999999999.0000",
			got.At(0, 4), got.At(0, 5))
	}
	plain := []Spec{{Column: "vd", Fn: "sum"}, {Column: "vd", Fn: "avg"}}
	var wantPlain *frame.Frame
	withRowPath(t, func() {
		var err error
		if wantPlain, err = Apply(f, []string{"k"}, plain); err != nil {
			t.Fatal(err)
		}
	})
	gotPlain, err := Apply(f, []string{"k"}, plain)
	if err != nil {
		t.Fatal(err)
	}
	sameFrames(t, gotPlain, wantPlain, "decimal sum past int64")
	if gotPlain.At(0, 1).String() != "19999999999999999980" {
		t.Errorf("sum(vd) = %v", gotPlain.At(0, 1))
	}
}

// min and max of a decimal column compare by value. They used to compare the
// rendered text, which put 9.50 after 10.00.
func TestDecimalMinMaxCompareByValue(t *testing.T) {
	f := frame.New([]frame.Field{
		{Name: "k", Kind: frame.KindString},
		frame.DecimalField("v", 18, 2),
	})
	for _, c := range []int64{1000, 950, -5, 12345} {
		f.Col(0).Append(frame.Str("a"))
		f.Col(1).Append(frame.Decimal(c, 2))
	}
	out, err := Apply(f, []string{"k"}, []Spec{{Column: "v", Fn: "min"}, {Column: "v", Fn: "max"}})
	if err != nil {
		t.Fatal(err)
	}
	if got := out.At(0, 1).String(); !strings.HasPrefix(got, "-0.05") {
		t.Errorf("min is %s, want -0.05", got)
	}
	if got := out.At(0, 2).String(); got != "123.45" {
		t.Errorf("max is %s, want 123.45", got)
	}
}

// The per-worker division merges partial answers, so it is the one that could
// differ from the row path: the merge of int and decimal sums, of min and max,
// and of the NaN rule for floats. No float sum here, so this input takes that
// division at many workers, with NaNs scattered so that some fall on the
// first row of a worker's range and on a group's first sighting.
func TestMergedDivisionMatchesRowPathIncludingNaN(t *testing.T) {
	const n = vectorThreshold * 3
	r := rand.New(rand.NewSource(99))
	f := frame.NewSized([]frame.Field{
		{Name: "k", Kind: frame.KindInt},
		{Name: "vi", Kind: frame.KindInt},
		{Name: "vf", Kind: frame.KindFloat},
		frame.DecimalField("vd", 18, 3),
	}, n)
	for i := 0; i < n; i++ {
		k := int64(r.Intn(12))
		if i > n/2 && r.Intn(500) == 0 {
			k = 999 // a group whose first sighting is in a late morsel
		}
		if i%97 == 0 {
			f.Col(0).AppendNull()
		} else {
			f.Col(0).Append(frame.Int(k))
		}
		if r.Intn(10) == 0 {
			f.Col(1).AppendNull()
		} else {
			f.Col(1).Append(frame.Int(int64(r.Intn(1000) - 500)))
		}
		switch {
		case i%7 == 0:
			f.Col(2).AppendNull()
		case r.Intn(40) == 0 || i == 0 || i == n/3 || i == 2*n/3:
			f.Col(2).Append(frame.Float(math.NaN()))
		default:
			f.Col(2).Append(frame.Float(r.NormFloat64() * 1000))
		}
		if r.Intn(10) == 0 {
			f.Col(3).AppendNull()
		} else {
			f.Col(3).Append(frame.Decimal(int64(r.Intn(1_000_000)-500_000), 3))
		}
	}
	specs := []Spec{
		{Column: "vi", Fn: "count"}, {Column: "vi", Fn: "sum"}, {Column: "vi", Fn: "avg"},
		{Column: "vi", Fn: "min"}, {Column: "vi", Fn: "max"},
		{Column: "vf", Fn: "min"}, {Column: "vf", Fn: "max"}, {Column: "vf", Fn: "count"},
		{Column: "vd", Fn: "sum"}, {Column: "vd", Fn: "avg"}, {Column: "vd", Fn: "min"}, {Column: "vd", Fn: "max"},
	}
	_, keyIdx, _, _ := resolve(f.Fields, []string{"k"}, specs)
	if !fewGroups(f.Col(keyIdx[0]).Data(), n) {
		t.Fatal("this input should take the merged division")
	}

	var want *frame.Frame
	withRowPath(t, func() {
		var err error
		if want, err = Apply(f, []string{"k"}, specs); err != nil {
			t.Fatal(err)
		}
	})
	for _, workers := range []int{1, 2, 3, 7, 12} {
		got, err := ApplyWith(f, []string{"k"}, specs, workers)
		if err != nil {
			t.Fatal(err)
		}
		sameFrames(t, got, want, fmt.Sprintf("merged, workers=%d", workers))
	}
}

// Which division runs is decided from the data: a float sum no longer forces
// the partitioned one, since the binned sum holds the same bits however the
// rows are divided (binned.go).
func TestDivisionIsChosenFromCardinality(t *testing.T) {
	few := frame.NewSized([]frame.Field{{Name: "k", Kind: frame.KindInt}}, cardinalitySample)
	many := frame.NewSized([]frame.Field{{Name: "k", Kind: frame.KindInt}}, cardinalitySample)
	for i := 0; i < cardinalitySample; i++ {
		few.Col(0).Append(frame.Int(int64(i % 500)))
		many.Col(0).Append(frame.Int(int64(i)))
	}
	if !fewGroups(few.Col(0).Data(), cardinalitySample) {
		t.Error("500 keys in 65k rows is few groups")
	}
	if fewGroups(many.Col(0).Data(), cardinalitySample) {
		t.Error("65k distinct keys in 65k rows is many groups")
	}
}
