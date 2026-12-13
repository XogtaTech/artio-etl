package window

import (
	"testing"

	"github.com/xogtatech/artio-etl/internal/transforms"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// The classic window fixture: two departments, salaries chosen so the
// interesting cases exist — a tie at the top of engineering, an odd row count
// for ntile, and enough rows for lag/lead to have somewhere to go.
func windowFixture(t *testing.T) (*frame.Frame, map[string]int) {
	t.Helper()
	f := frame.New([]frame.Field{
		{Name: "name", Kind: frame.KindString},
		{Name: "dept", Kind: frame.KindString},
		{Name: "salary", Kind: frame.KindInt},
	})
	rows := [][]frame.Value{
		{frame.Str("alice"), frame.Str("eng"), frame.Int(100)},
		{frame.Str("bob"), frame.Str("eng"), frame.Int(90)},
		{frame.Str("carol"), frame.Str("eng"), frame.Int(100)},
		{frame.Str("dave"), frame.Str("ops"), frame.Int(80)},
		{frame.Str("erin"), frame.Str("ops"), frame.Int(70)},
	}
	for _, r := range rows {
		if err := f.Append(r); err != nil {
			t.Fatal(err)
		}
	}
	return f, map[string]int{"name": 0, "dept": 1, "salary": 2}
}

func compute(t *testing.T, f *frame.Frame, index map[string]int,
	fn string, owner string, w Spec, args ...transforms.Arg,
) []frame.Value {
	t.Helper()
	vals, err := Compute(transforms.Call{Fn: fn, Args: args}, w, index[owner], f, index)
	if err != nil {
		t.Fatalf("%s: %v", fn, err)
	}
	return vals
}

func wantInts(vals []frame.Value, want ...int64) bool {
	for i, v := range vals {
		if v.Null || v.I != want[i] {
			return false
		}
	}
	return true
}

func TestWindowRankingFamilyOverDepartments(t *testing.T) {
	f, idx := windowFixture(t)
	w := Spec{
		PartitionBy: []string{"dept"},
		OrderBy:     []Order{{Column: "salary", Desc: true}},
	}

	// Engineering holds a tie at the top: alice and carol share rank 1, bob
	// lands at rank 3 — the gap is what distinguishes rank from dense_rank.
	rn := compute(t, f, idx, "row_number", "salary", w)
	if !wantInts(rn, 1, 3, 2, 1, 2) {
		t.Errorf("row_number = %v, want 1,3,2,1,2 (input order breaks ties)", intsOf(rn))
	}
	if got := compute(t, f, idx, "rank", "salary", w); !wantInts(got, 1, 3, 1, 1, 2) {
		t.Errorf("rank = %v, want 1,3,1,1,2 (bob carries the tie's gap)", intsOf(got))
	}
	if got := compute(t, f, idx, "dense_rank", "salary", w); !wantInts(got, 1, 2, 1, 1, 2) {
		t.Errorf("dense_rank = %v, want 1,2,1,1,2 (no gap)", intsOf(got))
	}

	pr := compute(t, f, idx, "percent_rank", "salary", w)
	if pr[0].F != 0 || pr[2].F != 0 || pr[1].F != 1 {
		t.Errorf("percent_rank = %v,%v,%v for eng, want 0,1,0", pr[0].F, pr[1].F, pr[2].F)
	}

	cd := compute(t, f, idx, "cume_dist", "salary", w)
	// The tied pair sits at or below 2 of 3 engineering rows; bob below all 3.
	if cd[0].F != 2.0/3.0 || cd[2].F != 2.0/3.0 || cd[1].F != 1 {
		t.Errorf("cume_dist eng = %v %v %v, want 2/3, 1, 2/3", cd[0].F, cd[1].F, cd[2].F)
	}
}

func intsOf(vals []frame.Value) []int64 {
	out := make([]int64, len(vals))
	for i, v := range vals {
		out[i] = v.I
	}
	return out
}

// Five rows into two buckets: three then two, smaller buckets never first.
func TestNtileSplitsAsEvenlyAsPossible(t *testing.T) {
	f, idx := windowFixture(t)
	w := Spec{
		OrderBy: []Order{{Column: "salary"}},
	}
	got := compute(t, f, idx, "ntile", "salary", w, windowLit(2))
	if !wantInts(got, 2, 1, 2, 1, 1) {
		t.Errorf("ntile(2) by salary asc = %v, want 2,1,2,1,1", intsOf(got))
	}
}

func TestLagAndLeadNavigateWithDefaults(t *testing.T) {
	f, idx := windowFixture(t)
	w := Spec{
		OrderBy: []Order{{Column: "salary"}},
	}
	// Ascending salary orders the partition erin, dave, bob, alice, carol;
	// values come back in the frame's own row order, so each row carries its
	// neighbour from that sorted arrangement.

	lag := compute(t, f, idx, "lag", "salary", w)
	if !lag[4].Null {
		t.Errorf("lag at the partition head (erin) = %v, want null", lag[4].String())
	}
	if lag[0].I != 90 || lag[1].I != 80 { // alice←bob, bob←dave
		t.Errorf("lag values = %v %v, want 90, 80", lag[0].I, lag[1].I)
	}

	lead := compute(t, f, idx, "lead", "salary", w, windowLit(1), windowLit(-1))
	if lead[2].I != -1 {
		t.Errorf("lead past the end with default -1 (carol) = %v, want -1", lead[2].I)
	}
	if lead[3].I != 90 || lead[4].I != 80 { // dave→bob, erin→dave
		t.Errorf("lead values = %v %v, want 90, 80", lead[3].I, lead[4].I)
	}
}

func TestNthValueReadsTheOrderedPosition(t *testing.T) {
	f, idx := windowFixture(t)
	w := Spec{
		PartitionBy: []string{"dept"},
		OrderBy:     []Order{{Column: "salary"}},
	}
	got := compute(t, f, idx, "nth_value", "salary", w, windowLit(2))
	// Spark's default frame ends at the last peer of the current row. eng
	// ordered: bob 90, alice 100, carol 100 → bob's frame holds one row (null),
	// alice and carol are peers and see both (100); ops: erin 70 sees one row
	// (null), dave 80 sees two (80).
	if got[0].I != 100 || got[2].I != 100 || got[3].I != 80 || !got[1].Null || !got[4].Null {
		t.Errorf("nth_value(2) = %v %v %v %v %v, want 100,NULL,100,80,NULL", got[0], got[1], got[2], got[3], got[4])
	}
}

func TestWindowValidationIsTypedAndEarly(t *testing.T) {
	f, idx := windowFixture(t)

	// No orderBy: there is no position to answer from.
	if _, err := Compute(transforms.Call{Fn: "rank"}, Spec{}, idx["salary"], f, idx); err == nil {
		t.Error("rank without orderBy must be refused")
	}
	// Not a window function at all.
	if _, err := Compute(transforms.Call{Fn: "upper"}, Spec{
		OrderBy: []Order{{Column: "salary"}},
	}, idx["salary"], f, idx); err == nil {
		t.Error("upper under a window must be refused")
	}
	// A reference to a column the node does not have.
	if _, err := Compute(transforms.Call{Fn: "row_number"}, Spec{
		OrderBy: []Order{{Column: "missing"}},
	}, idx["salary"], f, idx); err == nil {
		t.Error("orderBy naming an unknown column must be refused")
	}
}

func TestWindowKindsFollowTheFunction(t *testing.T) {
	if k := transforms.WindowResultKind("row_number", frame.KindInt); k != frame.KindInt {
		t.Errorf("row_number kind = %v, want int", k)
	}
	if k := transforms.WindowResultKind("lag", frame.KindDate); k != frame.KindDate {
		t.Errorf("lag kind = %v, want the input's date", k)
	}
	if k := transforms.WindowResultKind("cume_dist", frame.KindInt); k != frame.KindFloat {
		t.Errorf("cume_dist kind = %v, want float", k)
	}
}

// nullableFixture has one partition with a null in the middle and one whose
// every value is null, which is what the ignoreNulls argument is about.
func nullableFixture(t *testing.T) (*frame.Frame, map[string]int) {
	t.Helper()
	f := frame.New([]frame.Field{
		{Name: "g", Kind: frame.KindString},
		{Name: "o", Kind: frame.KindInt},
		{Name: "v", Kind: frame.KindString},
	})
	rows := [][]frame.Value{
		{frame.Str("k"), frame.Int(1), frame.Str("a")},
		{frame.Str("k"), frame.Int(2), frame.NullOf(frame.KindString)},
		{frame.Str("k"), frame.Int(3), frame.Str("c")},
		{frame.Str("k"), frame.Int(4), frame.Str("d")},
		{frame.Str("z"), frame.Int(1), frame.NullOf(frame.KindString)},
	}
	for _, r := range rows {
		if err := f.Append(r); err != nil {
			t.Fatal(err)
		}
	}
	return f, map[string]int{"g": 0, "o": 1, "v": 2}
}

func orderedByO() Spec {
	return Spec{PartitionBy: []string{"g"}, OrderBy: []Order{{Column: "o"}}}
}

// Spark's default frame for an ordered window is RANGE BETWEEN UNBOUNDED
// PRECEDING AND CURRENT ROW: first_value is the partition's first everywhere,
// and last_value is the last peer of the current row — the column back
// unchanged when nothing ties. Verified against Spark (scripts/spark_window_eval.py).
func TestFirstAndLastValueAnswerOverSparksDefaultFrame(t *testing.T) {
	f, idx := nullableFixture(t)
	first := compute(t, f, idx, "first_value", "v", orderedByO())
	last := compute(t, f, idx, "last_value", "v", orderedByO())
	wantLast := []string{"a", "", "c", "d"} // the current row; row 1 is the null
	for i := 0; i < 4; i++ {
		if first[i].S != "a" {
			t.Errorf("first_value row %d = %q, want \"a\"", i, first[i].S)
		}
		if last[i].S != wantLast[i] || last[i].Null != (i == 1) {
			t.Errorf("last_value row %d = %q (null=%v), want %q", i, last[i].S, last[i].Null, wantLast[i])
		}
	}
}

// Without ignoreNulls a null is a value like any other and is returned as one.
func TestFirstValueReturnsANullItLandsOn(t *testing.T) {
	f, idx := nullableFixture(t)
	got := compute(t, f, idx, "first_value", "v", Spec{
		PartitionBy: []string{"g"},
		OrderBy:     []Order{{Column: "o", Desc: true}},
	})
	// k descending: d, c, null, a → first is "d"; partition z is a lone null.
	if got[0].S != "d" {
		t.Errorf("first_value desc = %q, want \"d\"", got[0].S)
	}
	if !got[4].Null {
		t.Errorf("all-null partition = %v, want NULL", got[4])
	}
}

// ignoreNulls does not mean "null-safe result", it means the nulls are not
// counted at all — so nth_value(2) skips past them rather than landing on one.
func TestIgnoreNullsSkipsRatherThanCounts(t *testing.T) {
	f, idx := nullableFixture(t)
	// v ordered is a, NULL, c, d. Position 2 is the null; ignoring nulls it is "c".
	if got := compute(t, f, idx, "nth_value", "v", orderedByO(), windowLit(2)); !got[0].Null {
		t.Errorf("nth_value(2) = %q, want NULL", got[0].S)
	}
	got := compute(t, f, idx, "nth_value", "v", orderedByO(), windowLit(2), transforms.Arg{Kind: transforms.ArgLiteral, Value: true})
	// Frames grow with the row: a and the null see one non-null, c and d two.
	if !got[0].Null || !got[1].Null || got[2].S != "c" || got[3].S != "c" {
		t.Errorf("nth_value(2, ignoreNulls) = %v %v %v %v, want NULL NULL c c", got[0], got[1], got[2], got[3])
	}
	// A partition with nothing but nulls has no non-null to answer with.
	if !got[4].Null {
		t.Errorf("all-null partition with ignoreNulls = %v, want NULL", got[4])
	}
}

func TestFirstAndLastValueAreKnownWindowFunctions(t *testing.T) {
	for _, fn := range []string{"first_value", "last_value"} {
		if !transforms.WindowKnown(fn) {
			t.Errorf("%s is not registered as a window function", fn)
		}
		if got := transforms.WindowResultKind(fn, frame.KindString); got != frame.KindString {
			t.Errorf("%s result kind = %v, want the input's", fn, got)
		}
	}
}

func TestIgnoreNullsMustBeABoolean(t *testing.T) {
	f, idx := nullableFixture(t)
	_, err := Compute(
		transforms.Call{Fn: "first_value", Args: []transforms.Arg{{Kind: transforms.ArgLiteral, Value: "yes"}}},
		orderedByO(), idx["v"], f, idx)
	if err == nil {
		t.Error("first_value with a non-boolean ignoreNulls must be refused")
	}
}

// With a null at each end, ignoreNulls is the whole difference between the
// answer being the null it landed on and the nearest value that is not one.
// Measured against Spark over its default frame (scripts/spark_window_eval.py).
func TestIgnoreNullsChangesFirstAndLastAtTheEdges(t *testing.T) {
	f := frame.New([]frame.Field{
		{Name: "g", Kind: frame.KindString},
		{Name: "o", Kind: frame.KindInt},
		{Name: "v", Kind: frame.KindString},
	})
	rows := [][]frame.Value{
		{frame.Str("k"), frame.Int(1), frame.NullOf(frame.KindString)},
		{frame.Str("k"), frame.Int(2), frame.Str("b")},
		{frame.Str("k"), frame.Int(3), frame.Str("c")},
		{frame.Str("k"), frame.Int(4), frame.NullOf(frame.KindString)},
	}
	for _, r := range rows {
		if err := f.Append(r); err != nil {
			t.Fatal(err)
		}
	}
	idx := map[string]int{"g": 0, "o": 1, "v": 2}
	yes := transforms.Arg{Kind: transforms.ArgLiteral, Value: true}

	if got := compute(t, f, idx, "first_value", "v", orderedByO()); !got[0].Null {
		t.Errorf("first_value = %q, want NULL", got[0].S)
	}
	// The first row's frame holds only the null, so it has no non-null to answer.
	if got := compute(t, f, idx, "first_value", "v", orderedByO(), yes); !got[0].Null || got[1].S != "b" || got[3].S != "b" {
		t.Errorf("first_value(ignoreNulls) = %v %v %v, want NULL b b", got[0], got[1], got[3])
	}
	if got := compute(t, f, idx, "last_value", "v", orderedByO()); !got[0].Null {
		t.Errorf("last_value = %q, want NULL", got[0].S)
	}
	if got := compute(t, f, idx, "last_value", "v", orderedByO(), yes); !got[0].Null || got[1].S != "b" || got[3].S != "c" {
		t.Errorf("last_value(ignoreNulls) = %v %v %v, want NULL b c", got[0], got[1], got[3])
	}
}

// percent_rank divides by n-1, which is zero for a lone row. Spark answers 0.0
// there, and cume_dist answers 1.0 — the whole partition is at or below the
// only row in it. Both measured against Spark 4.2.
func TestPercentRankAndCumeDistOnASingleRowPartition(t *testing.T) {
	f := frame.New([]frame.Field{
		{Name: "dept", Kind: frame.KindString},
		{Name: "salary", Kind: frame.KindInt},
	})
	if err := f.Append([]frame.Value{frame.Str("x"), frame.Int(1)}); err != nil {
		t.Fatal(err)
	}
	idx := map[string]int{"dept": 0, "salary": 1}
	w := Spec{PartitionBy: []string{"dept"}, OrderBy: []Order{{Column: "salary"}}}

	if got := compute(t, f, idx, "percent_rank", "salary", w); got[0].F != 0 {
		t.Errorf("percent_rank of a lone row = %v, want 0", got[0].F)
	}
	if got := compute(t, f, idx, "cume_dist", "salary", w); got[0].F != 1 {
		t.Errorf("cume_dist of a lone row = %v, want 1", got[0].F)
	}
}

// The second partition of the shared fixture, which the ranking test leaves
// unasserted: ops is dave 80 then erin 70 descending, with no tie.
func TestPercentRankAndCumeDistOverAnUntiedPartition(t *testing.T) {
	f, idx := windowFixture(t)
	w := Spec{
		PartitionBy: []string{"dept"},
		OrderBy:     []Order{{Column: "salary", Desc: true}},
	}
	pr := compute(t, f, idx, "percent_rank", "salary", w)
	cd := compute(t, f, idx, "cume_dist", "salary", w)
	// Rows 3 and 4 are dave and erin.
	if pr[3].F != 0 || pr[4].F != 1 {
		t.Errorf("percent_rank ops = %v,%v, want 0,1", pr[3].F, pr[4].F)
	}
	if cd[3].F != 0.5 || cd[4].F != 1 {
		t.Errorf("cume_dist ops = %v,%v, want 0.5,1", cd[3].F, cd[4].F)
	}
}

// windowLit is a literal argument, as transforms' own tests write one.
func windowLit(v any) transforms.Arg { return transforms.Arg{Kind: transforms.ArgLiteral, Value: v} }
