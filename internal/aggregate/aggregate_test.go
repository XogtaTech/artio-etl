package aggregate

import (
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/xogtatech/snook-etl/internal/frame"
)

// The customer fixture rows: three regions, one null email, one zero balance
// and one negative balance.
func customers() *frame.Frame {
	f := frame.New([]frame.Field{
		{Name: "region", Kind: frame.KindString},
		{Name: "email", Kind: frame.KindString},
		{Name: "balance", Kind: frame.KindFloat},
	})
	mustSet(f, [][]frame.Value{
		{frame.Str("US"), frame.Str("ada@example.com"), frame.Float(1250.00)},
		{frame.Str("US"), frame.Str("bo@example.com"), frame.Float(99.00)},
		{frame.Str("EU"), frame.Str("cy@example.com"), frame.Float(42000.50)},
		{frame.Str("EU"), frame.NullOf(frame.KindString), frame.Float(0.00)},
		{frame.Str("APAC"), frame.Str("eve@example.com"), frame.Float(-17.25)},
	})
	return f
}

func groupByRegion(t *testing.T, specs ...Spec) map[string][]frame.Value {
	t.Helper()
	out, err := Apply(customers(), []string{"region"}, specs)
	if err != nil {
		t.Fatalf("aggregate: %v", err)
	}
	byRegion := map[string][]frame.Value{}
	// AllRows, not Rows: the iterator reuses one row buffer, so a map that
	// keeps its rows past the loop has to keep copies of them.
	for _, row := range out.AllRows() {
		byRegion[row[0].String()] = row
	}
	return byRegion
}

func TestCountIgnoresNulls(t *testing.T) {
	// EU has two customers but one has a null email, so count(email) is 1.
	rows := groupByRegion(t, Spec{Column: "email", Fn: "count"})
	if got := rows["EU"][1].I; got != 1 {
		t.Errorf("count(email) for EU = %d, want 1 — the null must not be counted", got)
	}
	if got := rows["US"][1].I; got != 2 {
		t.Errorf("count(email) for US = %d, want 2", got)
	}
}

func TestSumAndAvgAcrossGroups(t *testing.T) {
	rows := groupByRegion(t,
		Spec{Column: "balance", Fn: "sum"},
		Spec{Column: "balance", Fn: "avg"},
	)
	if got := rows["US"][1].F; math.Abs(got-1349.00) > 1e-9 {
		t.Errorf("sum(balance) US = %v, want 1349", got)
	}
	if got := rows["US"][2].F; math.Abs(got-674.50) > 1e-9 {
		t.Errorf("avg(balance) US = %v, want 674.5", got)
	}
	// The negative balance must survive rather than being clamped.
	if got := rows["APAC"][1].F; math.Abs(got-(-17.25)) > 1e-9 {
		t.Errorf("sum(balance) APAC = %v, want -17.25", got)
	}
}

func TestMinMaxKeepTheColumnType(t *testing.T) {
	rows := groupByRegion(t,
		Spec{Column: "balance", Fn: "min"},
		Spec{Column: "balance", Fn: "max"},
	)
	if got := rows["US"][1].F; got != 99 {
		t.Errorf("min US = %v, want 99", got)
	}
	if got := rows["US"][2].F; got != 1250 {
		t.Errorf("max US = %v, want 1250", got)
	}
	if k := rows["US"][1].Kind; k != frame.KindFloat {
		t.Errorf("min lost the column type: %v", k)
	}
}

// A group whose values are all null yields null, not zero. Zero would be a
// claim the data does not make.
func TestAllNullGroupYieldsNullNotZero(t *testing.T) {
	f := frame.New([]frame.Field{
		{Name: "region", Kind: frame.KindString},
		{Name: "balance", Kind: frame.KindFloat},
	})
	mustSet(f, [][]frame.Value{
		{frame.Str("US"), frame.NullOf(frame.KindFloat)},
		{frame.Str("US"), frame.NullOf(frame.KindFloat)},
	})
	out, err := Apply(f, []string{"region"}, []Spec{
		{Column: "balance", Fn: "sum"},
		{Column: "balance", Fn: "count"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !out.At(0, 1).Null {
		t.Errorf("sum of an all-null group = %v, want null", out.At(0, 1).String())
	}
	if out.At(0, 2).I != 0 {
		t.Errorf("count of an all-null group = %d, want 0", out.At(0, 2).I)
	}
}

// Unlike a join key, a null group key forms a group: grouping asks which rows
// share a value, and all-null is a legitimate answer.
func TestANullGroupKeyFormsItsOwnGroup(t *testing.T) {
	f := frame.New([]frame.Field{
		{Name: "region", Kind: frame.KindString},
		{Name: "n", Kind: frame.KindInt},
	})
	mustSet(f, [][]frame.Value{
		{frame.Str("US"), frame.Int(1)},
		{frame.NullOf(frame.KindString), frame.Int(2)},
		{frame.NullOf(frame.KindString), frame.Int(3)},
	})
	out, err := Apply(f, []string{"region"}, []Spec{{Column: "n", Fn: "sum"}})
	if err != nil {
		t.Fatal(err)
	}
	if out.NumRows() != 2 {
		t.Fatalf("got %d groups, want 2 (US and the null key)", out.NumRows())
	}
	for _, row := range out.Rows() {
		if row[0].Null && row[1].F != 5 {
			t.Errorf("the null-key group summed to %v, want 5", row[1].F)
		}
	}
}

func TestSampleVarianceUsesNMinusOne(t *testing.T) {
	f := frame.New([]frame.Field{
		{Name: "g", Kind: frame.KindString},
		{Name: "v", Kind: frame.KindFloat},
	})
	// Values 2, 4, 4, 4, 5, 5, 7, 9: sample variance is 4.571428…, population
	// variance is 4. Getting the denominator wrong is silent and plausible.
	for _, v := range []float64{2, 4, 4, 4, 5, 5, 7, 9} {
		if err := f.Append([]frame.Value{frame.Str("g"), frame.Float(v)}); err != nil {
			t.Fatal(err)
		}
	}
	out, err := Apply(f, []string{"g"}, []Spec{
		{Column: "v", Fn: "variance"},
		{Column: "v", Fn: "stddev"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := out.At(0, 1).F; math.Abs(got-32.0/7.0) > 1e-9 {
		t.Errorf("variance = %v, want %v (sample, n-1)", got, 32.0/7.0)
	}
	if got := out.At(0, 2).F; math.Abs(got-math.Sqrt(32.0/7.0)) > 1e-9 {
		t.Errorf("stddev = %v", got)
	}
}

// The textbook `sumSq − n·mean²` form subtracts two nearly equal numbers, and
// for values around 1e8 the float64 mantissa cannot hold the difference: a
// genuinely spread column came back with a zero or negative variance. Welford
// must not.
func TestVarianceSurvivesLargeMagnitudes(t *testing.T) {
	f := frame.New([]frame.Field{
		{Name: "g", Kind: frame.KindString},
		{Name: "v", Kind: frame.KindFloat},
	})
	// 1e8 plus the same spread as the small case above; the exact answer is
	// identical up to the shift.
	for _, v := range []float64{2, 4, 4, 4, 5, 5, 7, 9} {
		if err := f.Append([]frame.Value{frame.Str("g"), frame.Float(1e8 + v)}); err != nil {
			t.Fatal(err)
		}
	}
	out, err := Apply(f, []string{"g"}, []Spec{{Column: "v", Fn: "variance"}})
	if err != nil {
		t.Fatal(err)
	}
	got := out.At(0, 1).F
	if got <= 0 || math.Abs(got-32.0/7.0) > 1e-4 {
		t.Errorf("variance at magnitude 1e8 = %v, want ~%v; the deviations were cancelled away", got, 32.0/7.0)
	}
}

func TestSingleRowGroupHasNoSampleVariance(t *testing.T) {
	f := frame.New([]frame.Field{
		{Name: "g", Kind: frame.KindString},
		{Name: "v", Kind: frame.KindFloat},
	})
	mustSet(f, [][]frame.Value{{frame.Str("g"), frame.Float(3)}})
	out, err := Apply(f, []string{"g"}, []Spec{{Column: "v", Fn: "variance"}})
	if err != nil {
		t.Fatal(err)
	}
	if !out.At(0, 1).Null {
		t.Errorf("variance of one observation = %v, want null", out.At(0, 1).String())
	}
}

func TestOutputNameDefaultsToFnColumn(t *testing.T) {
	if got := (Spec{Column: "amount", Fn: "sum"}).OutputName(); got != "sum_amount" {
		t.Errorf("OutputName = %q, want sum_amount", got)
	}
	if got := (Spec{Column: "amount", Fn: "sum", Alias: "revenue"}).OutputName(); got != "revenue" {
		t.Errorf("alias ignored: %q", got)
	}
}

func TestCollidingOutputNameIsRejected(t *testing.T) {
	_, err := Apply(customers(), []string{"region"}, []Spec{
		{Column: "balance", Fn: "sum", Alias: "region"},
	})
	if err == nil {
		t.Fatal("an aggregate aliased onto a group key should be refused")
	}
}

func TestUnknownAggregateIsATypedError(t *testing.T) {
	_, err := Apply(customers(), []string{"region"}, []Spec{{Column: "balance", Fn: "percentile"}})
	if err == nil {
		t.Fatal("expected UNKNOWN_AGGREGATE")
	}
}

// mustSet loads a fixture into a frame.
//
// A frame stores columns, so rows are handed to it rather than assigned into
// it. A fixture whose rows do not match its schema is a broken test rather than
// a failing one, and most of these fixtures are built outside a test function
// where there is no *testing.T to report to, so it panics.
func mustSet(f *frame.Frame, rows [][]frame.Value) *frame.Frame {
	if err := f.SetRows(rows); err != nil {
		panic(err)
	}
	return f
}

// The derived schema and the computed one have to be the same, because the
// planner hands the first to whatever reads a grouped node while the run
// produces the second. A divergence would be silent: a downstream join planned
// against columns the grouping does not actually emit.
func TestTheDerivedSchemaMatchesWhatApplyProduces(t *testing.T) {
	cases := [][]Spec{
		{{Column: "balance", Fn: "sum"}},
		{{Column: "balance", Fn: "min"}, {Column: "balance", Fn: "max"}},
		{{Column: "email", Fn: "count", Alias: "emails"}},
		{
			{Column: "balance", Fn: "avg"},
			{Column: "balance", Fn: "stddev"},
			{Column: "balance", Fn: "variance"},
			{Column: "email", Fn: "count"},
			{Column: "region", Fn: "max", Alias: "last_region"},
		},
	}
	for _, specs := range cases {
		f := customers()
		want, err := OutputFields(f.Fields, []string{"region"}, specs)
		if err != nil {
			t.Fatalf("%v: deriving: %v", specs, err)
		}
		out, err := Apply(f, []string{"region"}, specs)
		if err != nil {
			t.Fatalf("%v: applying: %v", specs, err)
		}
		if len(out.Fields) != len(want) {
			t.Fatalf("%v: applied %v, derived %v", specs, out.Fields, want)
		}
		for i := range want {
			if !reflect.DeepEqual(out.Fields[i], want[i]) {
				t.Errorf("%v column %d: applied %v, derived %v", specs, i, out.Fields[i], want[i])
			}
		}
	}
}

// The population forms divide by n where the sample forms Spark registers as
// variance/stddev divide by n-1. Same data, both answers pinned.
func TestPopulationVarianceAndStddev(t *testing.T) {
	f := frame.New([]frame.Field{
		{Name: "g", Kind: frame.KindString},
		{Name: "v", Kind: frame.KindFloat},
	})
	for _, v := range []float64{2, 4, 4, 4, 5, 5, 7, 9} {
		if err := f.Append([]frame.Value{frame.Str("g"), frame.Float(v)}); err != nil {
			t.Fatal(err)
		}
	}
	out, err := Apply(f, []string{"g"}, []Spec{
		{Column: "v", Fn: "var_pop"},
		{Column: "v", Fn: "stddev_pop"},
		{Column: "v", Fn: "var_samp"},
		{Column: "v", Fn: "stddev_samp"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := out.At(0, 1).F; math.Abs(got-4.0) > 1e-9 {
		t.Errorf("var_pop = %v, want exactly 4", got)
	}
	if got := out.At(0, 2).F; math.Abs(got-2.0) > 1e-9 {
		t.Errorf("stddev_pop = %v, want exactly 2", got)
	}
	if got := out.At(0, 3).F; math.Abs(got-32.0/7.0) > 1e-9 {
		t.Errorf("var_samp = %v, want %v (matches the sample form)", got, 32.0/7.0)
	}
}

func TestMedianSplitsTheSortedValuesAndAveragesTheMiddlePair(t *testing.T) {
	f := frame.New([]frame.Field{
		{Name: "g", Kind: frame.KindString},
		{Name: "v", Kind: frame.KindFloat},
	})
	rows := [][]frame.Value{}
	for _, v := range []float64{10, 30, 20} { // odd count
		rows = append(rows, []frame.Value{frame.Str("odd"), frame.Float(v)})
	}
	for _, v := range []float64{1, 2, 3, 4} { // even count
		rows = append(rows, []frame.Value{frame.Str("even"), frame.Float(v)})
	}
	mustSet(f, rows)
	out, err := Apply(f, []string{"g"}, []Spec{{Column: "v", Fn: "median"}})
	if err != nil {
		t.Fatal(err)
	}
	idx := out.Index("g")
	var odd, even float64
	for i, row := range out.Rows() {
		if row[idx].String() == "odd" {
			odd = out.At(i, 1).F
		} else {
			even = out.At(i, 1).F
		}
	}
	if odd != 20 {
		t.Errorf("median of an odd group = %v, want 20 (the middle value)", odd)
	}
	if even != 2.5 {
		t.Errorf("median of an even group = %v, want 2.5 (mean of the middle pair)", even)
	}
}

func TestModeReturnsTheMostFrequentValueDeterministically(t *testing.T) {
	f := frame.New([]frame.Field{
		{Name: "g", Kind: frame.KindString},
		{Name: "r", Kind: frame.KindString},
	})
	mustSet(f, [][]frame.Value{
		{frame.Str("g"), frame.Str("US")},
		{frame.Str("g"), frame.Str("EU")},
		{frame.Str("g"), frame.Str("US")},
	})
	out, err := Apply(f, []string{"g"}, []Spec{{Column: "r", Fn: "mode"}})
	if err != nil {
		t.Fatal(err)
	}
	if got := out.At(0, 1).String(); got != "US" {
		t.Errorf("mode = %q, want US", got)
	}
}

func TestFirstAndLastTakeTheNonNullEnds(t *testing.T) {
	f := frame.New([]frame.Field{
		{Name: "g", Kind: frame.KindString},
		{Name: "v", Kind: frame.KindFloat},
	})
	mustSet(f, [][]frame.Value{
		{frame.Str("g"), frame.Float(3)},
		{frame.Str("g"), frame.NullOf(frame.KindFloat)},
		{frame.Str("g"), frame.Float(9)},
	})
	out, err := Apply(f, []string{"g"}, []Spec{
		{Column: "v", Fn: "first"}, {Column: "v", Fn: "last"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := out.At(0, 1).F; got != 3 {
		t.Errorf("first = %v, want 3", got)
	}
	if got := out.At(0, 2).F; got != 9 {
		t.Errorf("last = %v, want 9 (the null in the middle is skipped)", got)
	}
}

func TestBitAggregatesCombineTheIntegerBits(t *testing.T) {
	f := frame.New([]frame.Field{
		{Name: "g", Kind: frame.KindString},
		{Name: "v", Kind: frame.KindInt},
	})
	mustSet(f, [][]frame.Value{
		{frame.Str("g"), frame.Int(6)}, // 110
		{frame.Str("g"), frame.Int(3)}, // 011
	})
	out, err := Apply(f, []string{"g"}, []Spec{
		{Column: "v", Fn: "bit_and"}, {Column: "v", Fn: "bit_or"}, {Column: "v", Fn: "bit_xor"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := out.At(0, 1).I; got != 2 {
		t.Errorf("bit_and(6, 3) = %d, want 2", got)
	}
	if got := out.At(0, 2).I; got != 7 {
		t.Errorf("bit_or(6, 3) = %d, want 7", got)
	}
	if got := out.At(0, 3).I; got != 5 {
		t.Errorf("bit_xor(6, 3) = %d, want 5", got)
	}
}

func TestBooleanAggregatesJudgeTheWholeGroupAndSkipNulls(t *testing.T) {
	f := frame.New([]frame.Field{
		{Name: "g", Kind: frame.KindString},
		{Name: "ok", Kind: frame.KindBool},
	})
	mustSet(f, [][]frame.Value{
		{frame.Str("all_true"), frame.Bool(true)},
		{frame.Str("all_true"), frame.Bool(true)},
		{frame.Str("mixed"), frame.Bool(true)},
		{frame.Str("mixed"), frame.Bool(false)},
		{frame.Str("nulls_only"), frame.NullOf(frame.KindBool)},
	})
	out, err := Apply(f, []string{"g"}, []Spec{
		{Column: "ok", Fn: "every"}, {Column: "ok", Fn: "any"},
	})
	if err != nil {
		t.Fatal(err)
	}
	idx := out.Index("g")
	for i, row := range out.Rows() {
		g, every, any := row[idx].String(), out.At(i, 1), out.At(i, 2)
		switch g {
		case "all_true":
			if !every.B || !any.B {
				t.Errorf("%s: every=%v any=%v, want true true", g, every.B, any.B)
			}
		case "mixed":
			if every.B || !any.B {
				t.Errorf("%s: every=%v any=%v, want false true", g, every.B, any.B)
			}
		case "nulls_only":
			// A group with no non-null boolean answers null rather than
			// claiming the question was decided.
			if !every.Null || !any.Null {
				t.Errorf("%s: every=%v any=%v, want nulls", g, every.String(), any.String())
			}
		}
	}
}

func TestApproxCountDistinctCountsExactly(t *testing.T) {
	f := frame.New([]frame.Field{
		{Name: "g", Kind: frame.KindString},
		{Name: "email", Kind: frame.KindString},
	})
	mustSet(f, [][]frame.Value{
		{frame.Str("g"), frame.Str("a@x.com")},
		{frame.Str("g"), frame.Str("b@x.com")},
		{frame.Str("g"), frame.Str("a@x.com")}, // duplicate
	})
	out, err := Apply(f, []string{"g"}, []Spec{{Column: "email", Fn: "approx_count_distinct"}})
	if err != nil {
		t.Fatal(err)
	}
	if got := out.At(0, 1).I; got != 2 {
		t.Errorf("approx_count_distinct = %d, want the exact 2 distinct values", got)
	}
}

// Skewness and kurtosis carry the third and fourth central moments through
// the same single pass as variance, answering in Spark's BIASED forms —
// verified against Spark 4.2 by scripts/spark_agg_eval.py on 2,4,4,4,5,5,7,9
// (mean 5, m2 32/n=4, m3 42/n=5.25, m4 356/n=44.5).
func TestSkewnessAndKurtosisMatchTheAdjustedForms(t *testing.T) {
	f := frame.New([]frame.Field{
		{Name: "g", Kind: frame.KindString},
		{Name: "v", Kind: frame.KindFloat},
	})
	for _, v := range []float64{2, 4, 4, 4, 5, 5, 7, 9} {
		if err := f.Append([]frame.Value{frame.Str("g"), frame.Float(v)}); err != nil {
			t.Fatal(err)
		}
	}
	out, err := Apply(f, []string{"g"}, []Spec{
		{Column: "v", Fn: "skewness"}, {Column: "v", Fn: "kurtosis"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := out.At(0, 1).F; math.Abs(got-42*math.Sqrt(8)/math.Pow(32, 1.5)) > 1e-9 {
		t.Errorf("skewness = %v, want %v (biased ratio, normalized)", got, 5.25/8.0)
	}
	if got := out.At(0, 2).F; math.Abs(got+0.21875) > 1e-9 {
		t.Errorf("kurtosis = %v, want -0.21875 (biased excess)", got)
	}
}

// A group too small for the statistic answers null rather than a division by
// a zero degree of freedom.
func TestSkewnessAndKurtosisOfATinyGroupAreNull(t *testing.T) {
	f := frame.New([]frame.Field{
		{Name: "g", Kind: frame.KindString},
		{Name: "v", Kind: frame.KindFloat},
	})
	mustSet(f, [][]frame.Value{{frame.Str("g"), frame.Float(1)}})
	out, err := Apply(f, []string{"g"}, []Spec{
		{Column: "v", Fn: "skewness"}, {Column: "v", Fn: "kurtosis"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !out.At(0, 1).Null || !out.At(0, 2).Null {
		t.Errorf("one observation: skewness=%v kurtosis=%v, want nulls",
			out.At(0, 1).String(), out.At(0, 2).String())
	}
}

// listOf reads a list cell into a comparable Go slice. A list Value is a view
// over the column that holds the elements, so it is read through ListAt rather
// than unwrapped.
func listOf(v frame.Value) []string {
	if v.Null {
		return nil
	}
	out := make([]string, 0, v.ListLen())
	for i := 0; i < v.ListLen(); i++ {
		e := v.ListAt(i)
		if e.Null {
			out = append(out, "<null>")
			continue
		}
		out = append(out, e.String())
	}
	return out
}

// Spark 4.2: collect_list drops nulls, keeps duplicates, and preserves the
// order the values arrived in. EU's null email is absent rather than collected
// as a null element.
func TestCollectListDropsNullsAndKeepsOrder(t *testing.T) {
	rows := groupByRegion(t, Spec{Column: "email", Fn: "collect_list", Alias: "emails"})
	if got, want := listOf(rows["EU"][1]), []string{"cy@example.com"}; !reflect.DeepEqual(got, want) {
		t.Errorf("EU = %v, want %v", got, want)
	}
	if got, want := listOf(rows["US"][1]), []string{"ada@example.com", "bo@example.com"}; !reflect.DeepEqual(got, want) {
		t.Errorf("US = %v, want %v", got, want)
	}
}

func repeats() *frame.Frame {
	f := frame.New([]frame.Field{
		{Name: "g", Kind: frame.KindString},
		{Name: "v", Kind: frame.KindInt},
	})
	mustSet(f, [][]frame.Value{
		{frame.Str("k"), frame.Int(2)},
		{frame.Str("k"), frame.Int(1)},
		{frame.Str("k"), frame.NullOf(frame.KindInt)},
		{frame.Str("k"), frame.Int(2)},
		{frame.Str("k"), frame.Int(1)},
		{frame.Str("z"), frame.NullOf(frame.KindInt)},
	})
	return f
}

func collected(t *testing.T, fn string) map[string]frame.Value {
	t.Helper()
	out, err := Apply(repeats(), []string{"g"}, []Spec{{Column: "v", Fn: fn, Alias: "c"}})
	if err != nil {
		t.Fatalf("aggregate: %v", err)
	}
	by := map[string]frame.Value{}
	for _, row := range out.AllRows() {
		by[row[0].String()] = row[1]
	}
	return by
}

// collect_list keeps every sighting; collect_set keeps the first of each. Spark
// leaves the set's order unspecified, so this pins the engine's own choice.
func TestCollectListKeepsDuplicatesAndCollectSetDoesNot(t *testing.T) {
	if got, want := listOf(collected(t, "collect_list")["k"]), []string{"2", "1", "2", "1"}; !reflect.DeepEqual(got, want) {
		t.Errorf("collect_list = %v, want %v", got, want)
	}
	if got, want := listOf(collected(t, "collect_set")["k"]), []string{"2", "1"}; !reflect.DeepEqual(got, want) {
		t.Errorf("collect_set = %v, want %v", got, want)
	}
}

// The edge a row count never catches: a group whose every value was null
// collects an empty list. Spark returns [] here, not NULL, and the difference
// only shows up in a downstream size() or explode.
func TestAllNullGroupCollectsEmptyListNotNull(t *testing.T) {
	for _, fn := range []string{"collect_list", "collect_set"} {
		v := collected(t, fn)["z"]
		if v.Null {
			t.Errorf("%s of an all-null group is NULL, want an empty list", fn)
		}
		if v.ListLen() != 0 {
			t.Errorf("%s of an all-null group has %d elements, want 0", fn, v.ListLen())
		}
	}
}

// A collector's output field is a list of the column it read, and the element
// type has to be on the field: a list column cannot be built without it.
func TestCollectedFieldIsAListOfTheColumnType(t *testing.T) {
	fields, err := OutputFields(repeats().Fields, []string{"g"},
		[]Spec{{Column: "v", Fn: "collect_list", Alias: "c"}})
	if err != nil {
		t.Fatalf("OutputFields: %v", err)
	}
	got := fields[1]
	if got.Kind != frame.KindList {
		t.Fatalf("kind = %v, want KindList", got.Kind)
	}
	if got.Elem == nil {
		t.Fatal("list field has no Elem; the column cannot be built")
	}
	if got.Elem.Kind != frame.KindInt {
		t.Errorf("element kind = %v, want KindInt", got.Elem.Kind)
	}
}

// percentiles groups a deterministic spread by one key.
func percentileOf(t *testing.T, kind frame.Kind, vals []float64, args ...any) frame.Value {
	t.Helper()
	f := frame.New([]frame.Field{
		{Name: "g", Kind: frame.KindString},
		{Name: "v", Kind: kind},
	})
	rows := make([][]frame.Value, 0, len(vals))
	for _, v := range vals {
		cell := frame.Float(v)
		if kind == frame.KindInt {
			cell = frame.Int(int64(v))
		}
		rows = append(rows, []frame.Value{frame.Str("g"), cell})
	}
	mustSet(f, rows)
	spec := Spec{Column: "v", Fn: "percentile_approx", Alias: "p"}
	for _, a := range args {
		spec.Args = append(spec.Args, Arg{Kind: ArgLiteral, Value: a})
	}
	out, err := Apply(f, []string{"g"}, []Spec{spec})
	if err != nil {
		t.Fatalf("aggregate: %v", err)
	}
	return out.AllRows()[0][1]
}

// Spark's rank convention, measured: rank = ceil(p*count), counting from one.
// On 1..10 that puts p=0.25 at the third value and p=0.75 at the eighth — not
// an interpolation between neighbours, and not zero-indexed.
func TestPercentileApproxUsesSparksCeilingRank(t *testing.T) {
	vals := []float64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}
	for _, c := range []struct {
		p    float64
		want float64
	}{{0, 1}, {0.25, 3}, {0.5, 5}, {0.75, 8}, {1, 10}} {
		if got := percentileOf(t, frame.KindFloat, vals, c.p); got.F != c.want {
			t.Errorf("p=%v = %v, want %v", c.p, got.F, c.want)
		}
	}
}

// Spark hands back the input's own type, because the value returned is one that
// was actually seen rather than a computed statistic.
func TestPercentileApproxKeepsAnIntegerColumnIntegral(t *testing.T) {
	got := percentileOf(t, frame.KindInt, []float64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, 0.5)
	if got.Kind != frame.KindInt {
		t.Fatalf("kind = %v, want KindInt", got.Kind)
	}
	if got.I != 5 {
		t.Errorf("p50 = %d, want 5", got.I)
	}
}

// The collectors answer an empty list for an all-null group; this one answers
// NULL. The difference is Spark's, and worth pinning because the two sit next
// to each other in the same switch.
func TestPercentileApproxOfAnAllNullGroupIsNull(t *testing.T) {
	f := frame.New([]frame.Field{
		{Name: "g", Kind: frame.KindString},
		{Name: "v", Kind: frame.KindFloat},
	})
	mustSet(f, [][]frame.Value{{frame.Str("z"), frame.NullOf(frame.KindFloat)}})
	out, err := Apply(f, []string{"g"}, []Spec{{Column: "v", Fn: "percentile_approx",
		Alias: "p", Args: []Arg{{Kind: ArgLiteral, Value: 0.5}}}})
	if err != nil {
		t.Fatalf("aggregate: %v", err)
	}
	if got := out.AllRows()[0][1]; !got.Null {
		t.Errorf("all-null group = %v, want NULL", got)
	}
}

// Arguments are settled before a row is read, like every other thing resolve
// decides, so a percentage of 2 is a plan-time refusal and not a wrong number.
func TestPercentileApproxRefusesBadArgumentsAtPlanTime(t *testing.T) {
	in := []frame.Field{{Name: "g", Kind: frame.KindString}, {Name: "v", Kind: frame.KindFloat}}
	for _, c := range []struct {
		name string
		args []Arg
		want string
	}{
		{"no percentage", nil, "MISSING_ARGUMENT"},
		{"percentage above one", []Arg{{Kind: ArgLiteral, Value: 2.0}}, "INVALID_ARGUMENT"},
		{"percentage below zero", []Arg{{Kind: ArgLiteral, Value: -0.5}}, "INVALID_ARGUMENT"},
		{"non-numeric percentage", []Arg{{Kind: ArgLiteral, Value: "half"}}, "INVALID_ARGUMENT"},
		{"accuracy below one", []Arg{{Kind: ArgLiteral, Value: 0.5}, {Kind: ArgLiteral, Value: 0.0}}, "INVALID_ARGUMENT"},
		{"too many", []Arg{{Kind: ArgLiteral, Value: 0.5}, {Kind: ArgLiteral, Value: 100.0}, {Kind: ArgLiteral, Value: 1.0}}, "TOO_MANY_ARGUMENTS"},
	} {
		_, err := OutputFields(in, []string{"g"},
			[]Spec{{Column: "v", Fn: "percentile_approx", Alias: "p", Args: c.args}})
		if err == nil {
			t.Errorf("%s: accepted, want %s", c.name, c.want)
			continue
		}
		if !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v, want %s", c.name, err, c.want)
		}
	}
}

// An aggregate that takes no arguments refuses any, rather than ignoring them
// and answering a number the document did not ask for.
func TestArgumentsOnAnArglessAggregateAreRefused(t *testing.T) {
	in := []frame.Field{{Name: "g", Kind: frame.KindString}, {Name: "v", Kind: frame.KindFloat}}
	_, err := OutputFields(in, []string{"g"},
		[]Spec{{Column: "v", Fn: "sum", Args: []Arg{{Kind: ArgLiteral, Value: 0.5}}}})
	if err == nil || !strings.Contains(err.Error(), "UNEXPECTED_ARGUMENTS") {
		t.Errorf("sum with an argument: %v, want UNEXPECTED_ARGUMENTS", err)
	}
}
