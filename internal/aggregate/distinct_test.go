package aggregate

import (
	"fmt"
	"math"
	"os"
	"strings"
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// The newer aggregates, DISTINCT, and their refusals. Every expectation here
// that is about Spark's behaviour was measured against Spark 4.2 in ANSI mode
// by scripts/spark_agg_eval.py (the cases are in scripts/gen_agg_cases.py);
// these tests keep the answers from drifting between sweeps.
//
// Verification record, 2026-11-03: 61 cases through cmd/aggconform and live
// Spark 4.2.0 (local[1], ANSI on, UTC). 48 agree: 25 result cases (the 6 older
// ones, plus DISTINCT counts/sums/moments/collectors/multi-column count,
// empty and all-null input, max_by/min_by ties and nulls, any_value/first/last
// null handling, count_if, listagg delimiter edges, the aliases, try_sum and
// try_avg at the int64 edges, exact sums past 2^53, corr/covar) and 23 queries
// Spark rejects that this engine rejects too. 13 are queries Spark accepts and
// this engine refuses by choice, each with its typed error (DISTINCT on min,
// max, first, last, any_value, max_by, min_by; WITHIN GROUP; max_by's array
// form; a non-string listagg delimiter; a literal max_by ordering; sum of
// numeric text). 0 mismatches. Six of the 23 rejections differ in error class
// from Spark's (listed in docs/PARITY.md section 8).

// Every aggregate the engine accepts has a case in the Spark sweep, so a name
// cannot be added to Supported without being measured.
func TestEverySupportedAggregateHasASparkOracleCase(t *testing.T) {
	raw, err := os.ReadFile("../../scripts/gen_agg_cases.py")
	if err != nil {
		t.Fatal(err)
	}
	src := string(raw)
	for fn := range Supported {
		if !strings.Contains(src, `"`+fn+`"`) {
			t.Errorf("%s is Supported but scripts/gen_agg_cases.py has no case for it", fn)
		}
	}
}

func lit(v any) Arg       { return Arg{Kind: ArgLiteral, Value: v} }
func colArg(n string) Arg { return Arg{Kind: ArgColumn, Value: n} }

func twoColumnFrame() *frame.Frame {
	f := frame.New([]frame.Field{
		{Name: "g", Kind: frame.KindString},
		{Name: "x", Kind: frame.KindInt},
		{Name: "y", Kind: frame.KindInt},
		{Name: "s", Kind: frame.KindString},
		{Name: "b", Kind: frame.KindBool},
		{Name: "d", Kind: frame.KindFloat},
	})
	n := func(k frame.Kind) frame.Value { return frame.NullOf(k) }
	i, s, b, d := frame.Int, frame.Str, frame.Bool, frame.Float
	return mustSet(f, [][]frame.Value{
		{s("a"), i(1), i(10), s("p"), b(true), d(1.5)},
		{s("a"), i(1), i(10), s("p"), b(true), d(1.5)},
		{s("a"), i(2), i(20), s("q"), b(false), d(2.5)},
		{s("a"), i(2), n(frame.KindInt), s("q"), n(frame.KindBool), d(2.5)},
		{s("a"), n(frame.KindInt), i(30), n(frame.KindString), b(true), n(frame.KindFloat)},
		{s("b"), n(frame.KindInt), n(frame.KindInt), n(frame.KindString), n(frame.KindBool), n(frame.KindFloat)},
	})
}

func rowFor(t *testing.T, out *frame.Frame, group string) []frame.Value {
	t.Helper()
	for _, r := range out.Rows() {
		if r[0].S == group {
			return r
		}
	}
	t.Fatalf("no group %q", group)
	return nil
}

func TestDistinctFollowsSparkOnDuplicatesAndNulls(t *testing.T) {
	f := twoColumnFrame()
	out, err := Apply(f, []string{"g"}, []Spec{
		{Column: "x", Fn: "count", Distinct: true, Alias: "cd"},
		{Column: "x", Fn: "count", Alias: "c"},
		{Column: "x", Fn: "sum", Distinct: true, Alias: "sd"},
		{Column: "x", Fn: "avg", Distinct: true, Alias: "ad"},
		{Column: "x", Fn: "collect_list", Distinct: true, Alias: "ld"},
		{Column: "x", Fn: "count", Args: []Arg{colArg("y")}, Distinct: true, Alias: "c2"},
		{Column: "x", Fn: "count", Args: []Arg{colArg("y")}, Alias: "c2plain"},
		{Column: "b", Fn: "count_if", Distinct: true, Alias: "cif"},
	})
	if err != nil {
		t.Fatal(err)
	}
	a := rowFor(t, out, "a")
	want := []string{"2", "4", "3", "1.5", "[1,2]", "2", "3", "1"}
	for i, w := range want {
		if got := a[1+i].String(); got != w {
			t.Errorf("group a, %s = %s, want %s", out.Fields[1+i].Name, got, w)
		}
	}
	// A group of nothing but nulls: counts are zero, the rest are NULL, and
	// the distinct collector is an empty list rather than NULL.
	b := rowFor(t, out, "b")
	for i, w := range []string{"0", "0", "", "", "[]", "0", "0", "0"} {
		if got := b[1+i].String(); got != w || (w == "" && !b[1+i].Null) {
			t.Errorf("group b, %s = %q null=%v, want %q", out.Fields[1+i].Name, got, b[1+i].Null, w)
		}
	}
}

func TestDistinctIsRefusedWhereTheAnswerDependsOnWhichDuplicate(t *testing.T) {
	f := twoColumnFrame()
	for _, c := range []struct {
		fn   string
		args []Arg
	}{
		{"min", nil}, {"max", nil}, {"first", nil}, {"last", nil}, {"any_value", nil}, {"mode", nil},
		{"max_by", []Arg{colArg("y")}}, {"min_by", []Arg{colArg("y")}},
	} {
		_, err := Apply(f, []string{"g"}, []Spec{{Column: "x", Fn: c.fn, Args: c.args, Distinct: true}})
		if err == nil || !strings.HasPrefix(err.Error(), "DISTINCT_UNSUPPORTED") {
			t.Errorf("%s(DISTINCT): %v, want DISTINCT_UNSUPPORTED", c.fn, err)
		}
	}
}

func TestWithinGroupIsATypedRefusal(t *testing.T) {
	f := twoColumnFrame()
	_, err := Apply(f, []string{"g"}, []Spec{
		{Column: "s", Fn: "listagg", Args: []Arg{lit(",")}, WithinGroup: []string{"s"}}})
	if err == nil || !strings.HasPrefix(err.Error(), "WITHIN_GROUP_UNSUPPORTED") ||
		!strings.Contains(err.Error(), "cannot express") {
		t.Errorf("listagg WITHIN GROUP: %v, want WITHIN_GROUP_UNSUPPORTED naming the limitation", err)
	}
}

func TestBadArgumentShapesAreRefused(t *testing.T) {
	f := twoColumnFrame()
	for _, c := range []struct {
		name string
		spec Spec
		want string
	}{
		{"listagg column delimiter", Spec{Column: "s", Fn: "listagg", Args: []Arg{colArg("g")}}, "NON_FOLDABLE_INPUT"},
		{"listagg numeric delimiter", Spec{Column: "s", Fn: "listagg", Args: []Arg{lit(5.0)}}, "DATATYPE_MISMATCH"},
		{"listagg two delimiters", Spec{Column: "s", Fn: "listagg", Args: []Arg{lit(","), lit(";")}}, "WRONG_NUM_ARGS"},
		{"listagg of floats", Spec{Column: "d", Fn: "listagg"}, "DATATYPE_MISMATCH"},
		{"max_by without ordering", Spec{Column: "x", Fn: "max_by"}, "WRONG_NUM_ARGS"},
		{"max_by array form", Spec{Column: "x", Fn: "max_by", Args: []Arg{colArg("y"), lit(2.0)}}, "WRONG_NUM_ARGS"},
		{"min_by literal ordering", Spec{Column: "x", Fn: "min_by", Args: []Arg{lit(3.0)}}, "INVALID_ARGUMENT"},
		{"min_by unknown column", Spec{Column: "x", Fn: "min_by", Args: []Arg{colArg("nope")}}, "COLUMN_NOT_FOUND"},
		{"any_value column flag", Spec{Column: "x", Fn: "any_value", Args: []Arg{colArg("b")}}, "INVALID_ARGUMENT"},
		{"any_value numeric flag", Spec{Column: "x", Fn: "any_value", Args: []Arg{lit(1.0)}}, "INVALID_ARGUMENT"},
		{"first two flags", Spec{Column: "x", Fn: "first", Args: []Arg{lit(true), lit(true)}}, "WRONG_NUM_ARGS"},
		{"corr one column", Spec{Column: "d", Fn: "corr"}, "WRONG_NUM_ARGS"},
		{"corr over text", Spec{Column: "s", Fn: "corr", Args: []Arg{colArg("d")}}, "DATATYPE_MISMATCH"},
		{"count_if of integers", Spec{Column: "x", Fn: "count_if"}, "DATATYPE_MISMATCH"},
		{"count_if with argument", Spec{Column: "b", Fn: "count_if", Args: []Arg{colArg("b")}}, "WRONG_NUM_ARGS"},
		{"count literal argument", Spec{Column: "x", Fn: "count", Args: []Arg{lit(1.0)}}, "INVALID_ARGUMENT"},
		{"try_sum of booleans", Spec{Column: "b", Fn: "try_sum"}, "DATATYPE_MISMATCH"},
		{"try_avg of text", Spec{Column: "s", Fn: "try_avg"}, "DATATYPE_MISMATCH"},
		{"sum of text", Spec{Column: "s", Fn: "sum"}, "DATATYPE_MISMATCH"},
		{"try_sum with argument", Spec{Column: "x", Fn: "try_sum", Args: []Arg{colArg("y")}}, "WRONG_NUM_ARGS"},
		{"approx_percentile no percentage", Spec{Column: "d", Fn: "approx_percentile"}, "WRONG_NUM_ARGS"},
	} {
		_, err := Apply(f, []string{"g"}, []Spec{c.spec})
		if err == nil || !strings.HasPrefix(err.Error(), c.want) {
			t.Errorf("%s: %v, want %s", c.name, err, c.want)
		}
	}
}

// max_by and min_by keep the later row on a tie (measured on Spark 4.2), skip
// a null ordering value, and return a null value when its row wins.
func TestMaxByMinByTiesAndNulls(t *testing.T) {
	f := frame.New([]frame.Field{
		{Name: "g", Kind: frame.KindString},
		{Name: "v", Kind: frame.KindInt},
		{Name: "o", Kind: frame.KindInt},
	})
	i, s := frame.Int, frame.Str
	nul := frame.NullOf(frame.KindInt)
	mustSet(f, [][]frame.Value{
		{s("a"), i(1), i(5)}, {s("a"), i(2), i(5)}, {s("a"), i(3), i(5)},
		{s("a"), i(4), i(1)}, {s("a"), i(5), i(1)},
		{s("b"), i(9), nul},
		{s("c"), nul, i(7)}, {s("c"), i(8), i(7)},
		{s("d"), nul, i(9)}, {s("d"), i(6), i(3)},
	})
	out, err := Apply(f, []string{"g"}, []Spec{
		{Column: "v", Fn: "max_by", Args: []Arg{colArg("o")}, Alias: "mx"},
		{Column: "v", Fn: "min_by", Args: []Arg{colArg("o")}, Alias: "mn"},
	})
	if err != nil {
		t.Fatal(err)
	}
	for g, want := range map[string][2]string{
		"a": {"3", "5"}, "b": {"", ""}, "c": {"8", "8"}, "d": {"", "6"},
	} {
		r := rowFor(t, out, g)
		if r[1].String() != want[0] || r[2].String() != want[1] {
			t.Errorf("group %s: max_by=%q min_by=%q, want %q %q", g, r[1].String(), r[2].String(), want[0], want[1])
		}
	}
	if !rowFor(t, out, "b")[1].Null || !rowFor(t, out, "d")[1].Null {
		t.Error("a null value, or no usable ordering, should answer NULL")
	}
}

func TestListaggSkipsNullsAndKeepsEmptyStrings(t *testing.T) {
	f := frame.New([]frame.Field{
		{Name: "g", Kind: frame.KindString}, {Name: "s", Kind: frame.KindString},
	})
	s := frame.Str
	nul := frame.NullOf(frame.KindString)
	mustSet(f, [][]frame.Value{
		{s("a"), s("x")}, {s("a"), nul}, {s("a"), s("y")},
		{s("b"), nul},
		{s("c"), s("")},
		{s("d"), s("")}, {s("d"), s("")},
		{s("e"), s("a,b")}, {s("e"), s("c")},
	})
	out, err := Apply(f, []string{"g"}, []Spec{
		{Column: "s", Fn: "listagg", Alias: "plain"},
		{Column: "s", Fn: "listagg", Args: []Arg{lit(", ")}, Alias: "comma"},
		{Column: "s", Fn: "string_agg", Args: []Arg{lit(nil)}, Alias: "nildelim"},
	})
	if err != nil {
		t.Fatal(err)
	}
	for g, want := range map[string][3]string{
		"a": {"xy", "x, y", "xy"}, "c": {"", "", ""}, "d": {"", ", ", ""}, "e": {"a,bc", "a,b, c", "a,bc"},
	} {
		r := rowFor(t, out, g)
		for i := range want {
			if r[1+i].Null || r[1+i].String() != want[i] {
				t.Errorf("group %s col %d = %q null=%v, want %q", g, i, r[1+i].String(), r[1+i].Null, want[i])
			}
		}
	}
	if b := rowFor(t, out, "b"); !b[1].Null || !b[2].Null {
		t.Error("a group with nothing to join is NULL, not an empty string")
	}
}

// first, last and any_value respect nulls unless told to skip them: Spark's
// first(x) of a group whose first row is null is null.
func TestFirstLastAnyValueIgnoreNulls(t *testing.T) {
	f := frame.New([]frame.Field{{Name: "g", Kind: frame.KindString}, {Name: "x", Kind: frame.KindInt}})
	s, i := frame.Str, frame.Int
	nul := frame.NullOf(frame.KindInt)
	mustSet(f, [][]frame.Value{{s("a"), nul}, {s("a"), i(1)}, {s("a"), i(2)}, {s("a"), nul}, {s("b"), nul}})
	out, err := Apply(f, []string{"g"}, []Spec{
		{Column: "x", Fn: "first", Alias: "f"}, {Column: "x", Fn: "first", Args: []Arg{lit(true)}, Alias: "ft"},
		{Column: "x", Fn: "last", Alias: "l"}, {Column: "x", Fn: "last", Args: []Arg{lit(true)}, Alias: "lt"},
		{Column: "x", Fn: "any_value", Alias: "a"}, {Column: "x", Fn: "any_value", Args: []Arg{lit(true)}, Alias: "at"},
	})
	if err != nil {
		t.Fatal(err)
	}
	r := rowFor(t, out, "a")
	for k, want := range []string{"", "1", "", "2", "", "1"} {
		if r[1+k].String() != want || (want == "" && !r[1+k].Null) {
			t.Errorf("%s = %q null=%v, want %q", out.Fields[1+k].Name, r[1+k].String(), r[1+k].Null, want)
		}
	}
	for k := 1; k <= 6; k++ {
		if !rowFor(t, out, "b")[k].Null {
			t.Errorf("an all-null group answered %v in column %d", rowFor(t, out, "b")[k], k)
		}
	}
}

func TestSparkAliasesAndOutputNames(t *testing.T) {
	f := twoColumnFrame()
	out, err := Apply(f, []string{"g"}, []Spec{
		{Column: "x", Fn: "array_agg"}, {Column: "x", Fn: "collect_list", Alias: "cl"},
		{Column: "s", Fn: "string_agg", Args: []Arg{lit("|")}},
		{Column: "d", Fn: "approx_percentile", Args: []Arg{lit(0.5)}},
	})
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, fl := range out.Fields {
		names = append(names, fl.Name)
	}
	if got := strings.Join(names, ","); got != "g,array_agg_x,cl,string_agg_s,approx_percentile_d" {
		t.Errorf("columns = %s; an alias keeps the name the author wrote", got)
	}
	a := rowFor(t, out, "a")
	if a[1].String() != a[2].String() || a[1].String() != "[1,1,2,2]" {
		t.Errorf("array_agg = %s, collect_list = %s", a[1].String(), a[2].String())
	}
	if a[3].String() != "p|p|q|q" {
		t.Errorf("string_agg = %s, want input order p|p|q|q", a[3].String())
	}
}

// A sum is an integer total, exact beyond 2^53 (a float total lost the low
// bits) and beyond 1e18 (the decimal add the vector path first used for it
// stopped there), and it raises where Spark does. Both paths.
func TestIntegerSumIsExactAndOverflowsLikeSpark(t *testing.T) {
	mk := func(vals ...int64) *frame.Frame {
		f := frame.New([]frame.Field{{Name: "k", Kind: frame.KindInt}, {Name: "v", Kind: frame.KindInt}})
		for _, v := range vals {
			f.Col(0).Append(frame.Int(1))
			f.Col(1).Append(frame.Int(v))
		}
		return f
	}
	for _, path := range []string{"vector", "row"} {
		run := func(f *frame.Frame, fn string) (*frame.Frame, error) {
			if path == "row" {
				vectorised = false
				defer func() { vectorised = true }()
			}
			return Apply(f, []string{"k"}, []Spec{{Column: "v", Fn: fn}})
		}
		for _, c := range []struct {
			vals []int64
			want string
			over bool
		}{
			{[]int64{9007199254740993, 2}, "9007199254740995", false},
			{[]int64{5_000_000_000_000_000_000, 3_000_000_000_000_000_000}, "8000000000000000000", false},
			{[]int64{math.MaxInt64 - 1, 1}, "9223372036854775807", false},
			{[]int64{math.MaxInt64, 1}, "", true},
			{[]int64{math.MinInt64, -1}, "", true},
			{[]int64{math.MaxInt64, 5, -math.MaxInt64}, "", true}, // overflows midway, stays overflowed
		} {
			out, err := run(mk(c.vals...), "sum")
			if c.over {
				if err == nil || !strings.HasPrefix(err.Error(), "ARITHMETIC_OVERFLOW") {
					t.Errorf("%s sum%v: %v, want ARITHMETIC_OVERFLOW", path, c.vals, err)
				}
				out, err = run(mk(c.vals...), "try_sum")
				if err != nil || !out.At(0, 1).Null {
					t.Errorf("%s try_sum%v = %v, %v, want NULL", path, c.vals, out, err)
				}
				continue
			}
			if err != nil || out.At(0, 1).String() != c.want || out.Fields[1].Kind != frame.KindInt {
				t.Errorf("%s sum%v = %v (%v), want int %s", path, c.vals, out.At(0, 1), err, c.want)
			}
		}
	}
}

// corr and the covariances use Spark's own update, and match it to the last
// digit; the expected values are Spark 4.2's repr() for the same rows. The
// 1e9 group is the one a different association of the same products gets
// wrong in the eighth digit.
func TestCovarianceMatchesSparkToTheLastDigit(t *testing.T) {
	f := frame.New([]frame.Field{
		{Name: "g", Kind: frame.KindString}, {Name: "a", Kind: frame.KindFloat}, {Name: "b", Kind: frame.KindFloat},
	})
	add := func(g string, a, b float64) {
		f.Col(0).Append(frame.Str(g))
		f.Col(1).Append(frame.Float(a))
		f.Col(2).Append(frame.Float(b))
	}
	add("big", 1e9, 2e9)
	add("big", 1e9+1, 2e9+3)
	add("big", 1e9+2, 2e9+4)
	for _, p := range [][2]float64{{0.1, 0.7}, {0.2, 0.1}, {0.35, 0.9}, {1.7, -0.3}, {2.2, 2.2}, {-0.9, 1.1}} {
		add("f", p[0], p[1])
	}
	out, err := Apply(f, []string{"g"}, []Spec{
		{Column: "a", Fn: "corr", Args: []Arg{colArg("b")}, Alias: "corr"},
		{Column: "a", Fn: "covar_pop", Args: []Arg{colArg("b")}, Alias: "pop"},
		{Column: "a", Fn: "covar_samp", Args: []Arg{colArg("b")}, Alias: "samp"},
	})
	if err != nil {
		t.Fatal(err)
	}
	for g, want := range map[string][3]float64{
		"big": {0.9607689404509198, 1.3333333730697632, 2.0000000596046448},
		"f":   {0.17909576630688784, 0.14763888888888899, 0.17716666666666678},
	} {
		r := rowFor(t, out, g)
		for i, w := range want {
			if r[1+i].F != w {
				t.Errorf("%s %s = %.17g, want %.17g", g, out.Fields[1+i].Name, r[1+i].F, w)
			}
		}
	}
	// No spread is Spark's DIVIDE_BY_ZERO in ANSI mode; one pair is NULL.
	one := frame.New(f.Fields)
	one.Col(0).Append(frame.Str("x"))
	one.Col(1).Append(frame.Float(3))
	one.Col(2).Append(frame.Float(4))
	o, err := Apply(one, []string{"g"}, []Spec{{Column: "a", Fn: "corr", Args: []Arg{colArg("b")}}})
	if err != nil || !o.At(0, 1).Null {
		t.Errorf("corr of one pair = %v, %v, want NULL", o, err)
	}
	flat := frame.New(f.Fields)
	for _, p := range [][2]float64{{5, 1}, {5, 2}} {
		flat.Col(0).Append(frame.Str("x"))
		flat.Col(1).Append(frame.Float(p[0]))
		flat.Col(2).Append(frame.Float(p[1]))
	}
	if _, err := Apply(flat, []string{"g"}, []Spec{{Column: "a", Fn: "corr", Args: []Arg{colArg("b")}}}); err == nil ||
		!strings.HasPrefix(err.Error(), "DIVIDE_BY_ZERO") {
		t.Errorf("corr of a constant column: %v, want DIVIDE_BY_ZERO", err)
	}
}

// Spark's skewness and kurtosis answer from the second value on (kurtosis of
// {4,5} is -2); only an empty group or one with no spread is NULL.
func TestKurtosisAnswersFromTwoValues(t *testing.T) {
	f := frame.New([]frame.Field{{Name: "g", Kind: frame.KindString}, {Name: "v", Kind: frame.KindFloat}})
	for _, v := range []float64{4, 5} {
		f.Col(0).Append(frame.Str("g"))
		f.Col(1).Append(frame.Float(v))
	}
	out, err := Apply(f, []string{"g"}, []Spec{{Column: "v", Fn: "skewness"}, {Column: "v", Fn: "kurtosis"}})
	if err != nil {
		t.Fatal(err)
	}
	if out.At(0, 1).F != 0 || out.At(0, 2).F != -2 || out.At(0, 1).Null || out.At(0, 2).Null {
		t.Errorf("skewness, kurtosis of {4,5} = %v, %v, want 0, -2", out.At(0, 1), out.At(0, 2))
	}
}

// Every new aggregate that has both a row and a vector implementation answers
// the same on large inputs at several worker counts, and the ones that only
// have the row path still answer identically when the vector path is allowed.
func TestNewAggregatesAgreeAcrossPaths(t *testing.T) {
	f := vectorInput(vectorThreshold*2, 40, 7)
	specs := []Spec{
		{Column: "vb", Fn: "count_if"}, {Column: "vi", Fn: "try_sum"}, {Column: "vi", Fn: "try_avg"},
		{Column: "vd", Fn: "try_sum"}, {Column: "vd", Fn: "try_avg"}, {Column: "vf", Fn: "try_sum"},
		{Column: "vi", Fn: "sum"}, {Column: "vi", Fn: "any_value"}, {Column: "vi", Fn: "max_by", Args: []Arg{colArg("vf")}},
		{Column: "vi", Fn: "min_by", Args: []Arg{colArg("vd")}}, {Column: "vs", Fn: "listagg", Args: []Arg{lit("-")}},
		{Column: "vi", Fn: "count", Distinct: true}, {Column: "vi", Fn: "sum", Distinct: true},
		{Column: "vi", Fn: "count", Args: []Arg{colArg("vd")}, Distinct: true},
		{Column: "vi", Fn: "array_agg"},
	}
	for i := range specs {
		specs[i].Alias = fmt.Sprintf("c%d", i)
	}
	var want *frame.Frame
	withRowPath(t, func() {
		var err error
		if want, err = Apply(f, []string{"ki"}, specs); err != nil {
			t.Fatal(err)
		}
	})
	for _, workers := range []int{1, 3, 12} {
		got, err := ApplyWith(f, []string{"ki"}, specs, workers)
		if err != nil {
			t.Fatal(err)
		}
		sameFrames(t, got, want, fmt.Sprintf("new aggregates, workers=%d", workers))
	}
}
