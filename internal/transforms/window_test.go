package transforms

import (
	"testing"

	"github.com/xogtatech/etl-engine-go/internal/contract"
	"github.com/xogtatech/etl-engine-go/internal/frame"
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
	fn string, owner string, w contract.Window, args ...Arg,
) []frame.Value {
	t.Helper()
	vals, err := ComputeWindow(Call{Fn: fn, Args: args}, w, index[owner], f, index)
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
	w := contract.Window{
		PartitionBy: []string{"dept"},
		OrderBy:     []contract.WindowOrder{{Column: "salary", Desc: true}},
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
	w := contract.Window{
		OrderBy: []contract.WindowOrder{{Column: "salary"}},
	}
	got := compute(t, f, idx, "ntile", "salary", w, lit(2))
	if !wantInts(got, 2, 1, 2, 1, 1) {
		t.Errorf("ntile(2) by salary asc = %v, want 2,1,2,1,1", intsOf(got))
	}
}

func TestLagAndLeadNavigateWithDefaults(t *testing.T) {
	f, idx := windowFixture(t)
	w := contract.Window{
		OrderBy: []contract.WindowOrder{{Column: "salary"}},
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

	lead := compute(t, f, idx, "lead", "salary", w, lit(1), lit(-1))
	if lead[2].I != -1 {
		t.Errorf("lead past the end with default -1 (carol) = %v, want -1", lead[2].I)
	}
	if lead[3].I != 90 || lead[4].I != 80 { // dave→bob, erin→dave
		t.Errorf("lead values = %v %v, want 90, 80", lead[3].I, lead[4].I)
	}
}

func TestNthValueReadsTheOrderedPosition(t *testing.T) {
	f, idx := windowFixture(t)
	w := contract.Window{
		PartitionBy: []string{"dept"},
		OrderBy:     []contract.WindowOrder{{Column: "salary"}},
	}
	got := compute(t, f, idx, "nth_value", "salary", w, lit(2))
	// eng ordered: bob 90, alice 100, carol 100 → second is 100 everywhere;
	// ops: erin 70, dave 80 → second is 80.
	if got[0].I != 100 || got[1].I != 100 || got[3].I != 80 {
		t.Errorf("nth_value(2) = %v %v %v, want 100,100,80", got[0].I, got[1].I, got[3].I)
	}
}

func TestWindowValidationIsTypedAndEarly(t *testing.T) {
	f, idx := windowFixture(t)

	// No orderBy: there is no position to answer from.
	if _, err := ComputeWindow(Call{Fn: "rank"}, contract.Window{}, idx["salary"], f, idx); err == nil {
		t.Error("rank without orderBy must be refused")
	}
	// Not a window function at all.
	if _, err := ComputeWindow(Call{Fn: "upper"}, contract.Window{
		OrderBy: []contract.WindowOrder{{Column: "salary"}},
	}, idx["salary"], f, idx); err == nil {
		t.Error("upper under a window must be refused")
	}
	// A reference to a column the node does not have.
	if _, err := ComputeWindow(Call{Fn: "row_number"}, contract.Window{
		OrderBy: []contract.WindowOrder{{Column: "missing"}},
	}, idx["salary"], f, idx); err == nil {
		t.Error("orderBy naming an unknown column must be refused")
	}
}

func TestWindowKindsFollowTheFunction(t *testing.T) {
	if k := WindowResultKind("row_number", frame.KindInt); k != frame.KindInt {
		t.Errorf("row_number kind = %v, want int", k)
	}
	if k := WindowResultKind("lag", frame.KindDate); k != frame.KindDate {
		t.Errorf("lag kind = %v, want the input's date", k)
	}
	if k := WindowResultKind("cume_dist", frame.KindInt); k != frame.KindFloat {
		t.Errorf("cume_dist kind = %v, want float", k)
	}
}
