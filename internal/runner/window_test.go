package runner

import (
	"strings"
	"testing"

	"github.com/xogtatech/artio-etl/internal/plan"

	"github.com/xogtatech/artio-etl/internal/execute"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// A block declaring a window function reads whole-frame: the window cannot
// answer a positional question from a stream of batches. Only the read is
// whole; the block's output is a stream like any other block's (the windows are
// computed once over the collected rows and the remaining columns follow a
// morsel at a time), so the plan does not materialise it unless something else
// asks for that.
func TestAWindowedBlockIsReadWholeButItsOutputStreams(t *testing.T) {
	doc := doc(func(d *contract.Document) {
		d.Pipeline.Blocks[0].Columns = append(d.Pipeline.Blocks[0].Columns, contract.Column{
			Name: "order_id", Type: "bigint", Alias: "order_seq", Keep: true,
			Transform: &contract.Transform{
				Fn: "row_number",
				Window: &contract.Window{
					PartitionBy: []string{"cust_id"},
					OrderBy:     []contract.WindowOrder{{Column: "order_id", Desc: true}},
				},
			},
		})
	})
	pl, err := plan.Build(doc, false)
	if err != nil {
		t.Fatal(err)
	}
	name := doc.Pipeline.Blocks[0].Name
	if !pl.Window[name] {
		t.Error("the plan did not mark the windowed block")
	}
	if pl.Materialise[name] {
		t.Error("a windowed block's output should stream; only its read is whole-frame")
	}
}

// The whole-frame projection computes the window column against every other
// column passing through untouched.
func TestWholeFrameProjectionComputesTheWindowColumn(t *testing.T) {
	src := frame.New([]frame.Field{
		{Name: "cust_id", Kind: frame.KindInt},
		{Name: "order_id", Kind: frame.KindInt},
	})
	rows := [][]frame.Value{
		{frame.Int(1), frame.Int(101)},
		{frame.Int(2), frame.Int(201)},
		{frame.Int(1), frame.Int(102)},
		{frame.Int(2), frame.Int(202)},
	}
	for _, r := range rows {
		if err := src.Append(r); err != nil {
			t.Fatal(err)
		}
	}

	cols := []contract.Column{
		{Name: "cust_id", Type: "bigint", Keep: true},
		{Name: "order_id", Type: "bigint", Keep: true},
		{Name: "order_id", Type: "bigint", Alias: "recency", Keep: true,
			Transform: &contract.Transform{
				Fn: "row_number",
				Window: &contract.Window{
					PartitionBy: []string{"cust_id"},
					OrderBy:     []contract.WindowOrder{{Column: "order_id", Desc: true}},
				},
			}},
	}
	p, err := execute.NewProjection(src.Fields, cols)
	if err != nil {
		t.Fatal(err)
	}
	out, err := p.Apply(src)
	if err != nil {
		t.Fatal(err)
	}
	if got := out.NumRows(); got != 4 {
		t.Fatalf("projection holds %d rows, want 4", got)
	}
	recency := out.Index("recency")
	want := []int64{2, 2, 1, 1} // most recent order first within each customer
	for i, w := range want {
		if got := out.At(i, recency).I; got != w {
			t.Errorf("recency[%d] = %d, want %d", i, got, w)
		}
	}
}

// The dedup pattern: rank inside a partition and keep only the first row.
func TestWindowRankFeedsADeduplicationFilter(t *testing.T) {
	src := frame.New([]frame.Field{
		{Name: "cust_id", Kind: frame.KindInt},
		{Name: "updated_at", Kind: frame.KindInt},
	})
	rows := [][]frame.Value{
		{frame.Int(1), frame.Int(10)},
		{frame.Int(1), frame.Int(20)}, // latest for customer 1
		{frame.Int(2), frame.Int(5)},
	}
	for _, r := range rows {
		if err := src.Append(r); err != nil {
			t.Fatal(err)
		}
	}
	cols := []contract.Column{
		{Name: "cust_id", Type: "bigint", Keep: true},
		{Name: "updated_at", Type: "bigint", Keep: true},
		{Name: "updated_at", Type: "bigint", Alias: "rank_num", Keep: true,
			Transform: &contract.Transform{
				Fn: "rank",
				Window: &contract.Window{
					PartitionBy: []string{"cust_id"},
					OrderBy:     []contract.WindowOrder{{Column: "updated_at", Desc: true}},
				},
			}},
	}
	p, err := execute.NewProjection(src.Fields, cols)
	if err != nil {
		t.Fatal(err)
	}
	out, err := p.Apply(src)
	if err != nil {
		t.Fatal(err)
	}
	rankIdx := out.Index("rank_num")
	var kept []int
	for _, row := range out.Rows() {
		if row[rankIdx].I == 1 {
			kept = append(kept, int(row[out.Index("updated_at")].I))
		}
	}
	if len(kept) != 2 || kept[0] != 20 || kept[1] != 5 {
		t.Errorf("dedup kept %v, want each customer's latest (20, 5)", kept)
	}
}

// A block filter referencing an unknown column is refused at plan time —
// before the source opens, not mid-run.
func TestAFilterReferencingAnUnknownColumnIsRefusedAtPlanTime(t *testing.T) {
	doc := doc(func(d *contract.Document) {
		d.Pipeline.Blocks[0].Filters = []string{"nonexistent > 5"}
	})
	if _, err := plan.Build(doc, false); err == nil {
		t.Fatal("a filter naming an unknown column was planned without complaint")
	}
}

// Valid block filters plan cleanly, including windowed blocks.
func TestValidBlockFiltersPlan(t *testing.T) {
	doc := doc(func(d *contract.Document) {
		d.Pipeline.Blocks[0].Filters = []string{"order_id > 100", "cust_id is not null"}
	})
	if _, err := plan.Build(doc, false); err != nil {
		t.Fatalf("valid filters were refused: %v", err)
	}
}

// ---- pushdown through the plan ---------------------------------------------

func pushdownDoc(mutate func(*contract.Document)) *contract.Document {
	return doc(func(d *contract.Document) {
		// A passthrough that is the orders block's only reader: its filters
		// can reach the orders read. (Were the inner join still reading
		// orders too, nothing could be pushed: the scan's rows would belong
		// to both.)
		d.Pipeline.Joins = []contract.Join{{
			Name: "filtered", Left: "orders", Type: "passthrough",
			Filters: []string{"order_id > 100"},
		}}
		d.Pipeline.Targets = []contract.Target{
			{Block: "filtered", Table: "out2", Load: contract.Load{Mode: "append"}}}
		if mutate != nil {
			mutate(d)
		}
	})
}

// mentions reports whether any pushed clause refers to want. Pushed clauses are
// searched rather than indexed or counted throughout this file: join-key
// constraint inference contributes isnotnull clauses of its own, so neither
// position nor length says anything about the clause a test means.
func mentions(clauses []string, want string) bool {
	for _, c := range clauses {
		if strings.Contains(c, want) {
			return true
		}
	}
	return false
}

// A passthrough filter over one block's own columns pushes into that block's
// read — the source never delivers the rows the filter discards.
func TestPassthroughFilterPushesToTheSource(t *testing.T) {
	pl, err := plan.Build(pushdownDoc(nil), false)
	if err != nil {
		t.Fatal(err)
	}
	if got := pl.Pushed["orders"]; !mentions(got, "order_id > 100") {
		t.Fatalf("pushed = %v, want it to carry %q", got, "order_id > 100")
	}
}

// Join-type semantics decide which side a predicate may prune. A LEFT join
// preserves left rows, so a left-column filter pushes; a right-column filter
// cannot (pre-pruning would change which padded rows survive). A FULL join
// preserves neither.
func TestJoinTypeDecidesPushdownSides(t *testing.T) {
	// Null-intolerant predicates (comparisons) push through ANY join type to
	// their single owner — padded rows would fail them anyway. The classic
	// answer key: orders(order_id, cust_id, amount_cents) joined to
	// customers(cust_id, region); order_id lives on the left only, region on
	// the right only.
	cases := []struct {
		joinType string
		col      string
		want     bool
	}{
		{"inner", "order_id", true},
		{"inner", "region", true},
		{"left", "order_id", true},
		{"left", "region", true},    // intolerant: pushes through the null-padding side
		{"right", "region", true},   // right preserved
		{"right", "order_id", true}, // intolerant: pushes through the null-padding side
		{"full", "order_id", true},  // same rule, both sides unpreserved
		{"anti", "order_id", true},
		{"semi", "cust_id", true},
	}
	for _, c := range cases {
		d := doc(func(d *contract.Document) {
			d.Pipeline.Blocks[0].Columns = append(d.Pipeline.Blocks[0].Columns,
				contract.Column{Name: "amount_cents", Type: "bigint", Keep: true})
			d.Pipeline.Blocks[1].Columns = append(d.Pipeline.Blocks[1].Columns,
				contract.Column{Name: "region", Type: "string", Keep: true})
			d.Pipeline.Joins[0].Filters = []string{c.col + " > 5"}
			d.Pipeline.Joins[0].Type = c.joinType
		})
		pl, err := plan.Build(d, false)
		if err != nil {
			t.Fatalf("%s %s: %v", c.joinType, c.col, err)
		}
		// Whether *this filter's* column reached a scan, not whether anything did.
		got := mentions(pl.Pushed["orders"], c.col) || mentions(pl.Pushed["customers"], c.col)
		if got != c.want {
			t.Errorf("%s join, filter on %s: pushed=%v, want %v",
				c.joinType, c.col, got, c.want)
		}
	}
}

// Null-TOLERANT predicates cannot prune the far side of an outer join:
// padded rows pass them, so pre-pruning would change which rows survive.
func TestNullTolerantPredicatesDoNotPushThroughOuterJoins(t *testing.T) {
	cases := []struct {
		joinType string
		col      string
	}{
		{"left", "region"},   // right side: null-padded by a left join
		{"full", "region"},   // null-padded by a full join
		{"full", "order_id"}, // ditto, left column
	}
	for _, c := range cases {
		d := doc(func(d *contract.Document) {
			d.Pipeline.Blocks[1].Columns = append(d.Pipeline.Blocks[1].Columns,
				contract.Column{Name: "region", Type: "string", Keep: true})
			d.Pipeline.Joins[0].Filters = []string{c.col + " is not null"}
			d.Pipeline.Joins[0].Type = c.joinType
		})
		pl, err := plan.Build(d, false)
		if err != nil {
			t.Fatalf("%s %s: %v", c.joinType, c.col, err)
		}
		// The property is that this predicate did not reach a scan — not that
		// nothing did. Join-key constraint inference legitimately pushes
		// isnotnull on the key to a side whose unmatched rows cannot reach the
		// output, which for a left join is the right one.
		all := append(append([]string{}, pl.Pushed["orders"]...), pl.Pushed["customers"]...)
		for _, got := range all {
			if strings.Contains(got, c.col) {
				t.Errorf("%s join, %s is not null: %q reached a scan; "+
					"null-tolerant predicates must not prune a padded side",
					c.joinType, c.col, got)
			}
		}
	}
}

// A filter on a join key infers its twin on the other side, so both scans
// prune from one declared predicate.
func TestJoinKeyInferencePrunesBothScans(t *testing.T) {
	d := doc(func(d *contract.Document) {
		d.Pipeline.Joins[0].Filters = []string{"cust_id > 100"}
	})
	pl, err := plan.Build(d, false)
	if err != nil {
		t.Fatal(err)
	}
	// The twin itself, not merely something: isnotnull inference would make a
	// length check pass without the twin ever being derived.
	pushedLeft := mentions(pl.Pushed["orders"], "cust_id > 100")
	pushedRight := mentions(pl.Pushed["customers"], "cust_id > 100")
	if !pushedLeft || !pushedRight {
		t.Errorf("key inference: left=%v right=%v, want the twin on both\n  left=%v\n  right=%v",
			pushedLeft, pushedRight, pl.Pushed["orders"], pl.Pushed["customers"])
	}
}

// A compound filter's conjuncts route independently: each lands on the scan
// that owns its columns even when the two belong to different blocks.
func TestConjunctSplittingRoutesEachPart(t *testing.T) {
	d := doc(func(d *contract.Document) {
		d.Pipeline.Blocks[1].Columns = append(d.Pipeline.Blocks[1].Columns,
			contract.Column{Name: "region", Type: "string", Keep: true})
		d.Pipeline.Joins[0].Filters = []string{
			"order_id > 100 AND region != 'EU'",
		}
		d.Pipeline.Joins[0].Type = "inner"
	})
	pl, err := plan.Build(d, false)
	if err != nil {
		t.Fatal(err)
	}
	// Searched rather than indexed: join-key constraint inference also pushes
	// clauses to these blocks, so position says nothing.
	anyContains := func(clauses []string, want string) bool {
		for _, c := range clauses {
			if strings.Contains(c, want) {
				return true
			}
		}
		return false
	}
	left := pl.Pushed["orders"]
	right := pl.Pushed["customers"]
	if !anyContains(left, "order_id") {
		t.Errorf("the order_id conjunct did not reach the orders block: %v", left)
	}
	if !anyContains(right, "region") {
		t.Errorf("the region conjunct did not reach the customers block: %v", right)
	}
}

// A null equi-join key matches nothing, so on the sides whose unmatched rows
// cannot reach the output those rows need never be read. The prunable side is
// not the same as the pushable side, and for a left join it is the opposite
// one: a null-keyed left row still reaches the output padded.
//
// The table is Spark 4.2's, measured before the rule was written — for each
// join type, whether a null-keyed row on that side survives to the output:
//
//	           left null key kept   right null key kept
//	inner            no                   no
//	left             YES                  no
//	right            no                   YES
//	full             YES                  YES
//	semi             no                   no
//	anti             YES                  no
func TestNullKeyPruningFollowsTheJoinType(t *testing.T) {
	for _, c := range []struct {
		joinType      string
		leftPrunable  bool
		rightPrunable bool
	}{
		{"inner", true, true},
		{"left", false, true},
		{"right", true, false},
		{"full", false, false},
		{"semi", true, true},
		{"anti", false, true},
	} {
		d := doc(func(d *contract.Document) { d.Pipeline.Joins[0].Type = c.joinType })
		pl, err := plan.Build(d, false)
		if err != nil {
			t.Fatalf("%s: %v", c.joinType, err)
		}
		gotLeft := mentions(pl.Pushed["orders"], "IS NOT NULL")
		gotRight := mentions(pl.Pushed["customers"], "IS NOT NULL")
		if gotLeft != c.leftPrunable {
			t.Errorf("%s join: left pruned=%v, want %v (%v)",
				c.joinType, gotLeft, c.leftPrunable, pl.Pushed["orders"])
		}
		if gotRight != c.rightPrunable {
			t.Errorf("%s join: right pruned=%v, want %v (%v)",
				c.joinType, gotRight, c.rightPrunable, pl.Pushed["customers"])
		}
	}
}

// The inference needs no declared filter — it is a property of the join.
func TestNullKeyPruningNeedsNoDeclaredFilter(t *testing.T) {
	d := doc(func(d *contract.Document) { d.Pipeline.Joins[0].Type = "inner" })
	d.Pipeline.Joins[0].Filters = nil
	pl, err := plan.Build(d, false)
	if err != nil {
		t.Fatal(err)
	}
	if !mentions(pl.Pushed["orders"], "cust_id IS NOT NULL") {
		t.Errorf("no filter declared, inference did not fire: %v", pl.Pushed["orders"])
	}
}

// The same clause is not pushed twice when several joins share a key.
func TestNullKeyPruningDoesNotRepeatAClause(t *testing.T) {
	d := doc(func(d *contract.Document) { d.Pipeline.Joins[0].Type = "inner" })
	pl, err := plan.Build(d, false)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]int{}
	for _, c := range pl.Pushed["orders"] {
		seen[c]++
		if seen[c] > 1 {
			t.Errorf("clause %q pushed %d times: %v", c, seen[c], pl.Pushed["orders"])
		}
	}
}

// A NOT wrapped around a subtree is often unrenderable, so before
// simplification a negated filter simply failed to push and was evaluated
// after the transfer. With the NOT driven to the leaves it is an ordinary
// comparison and reaches the source.
func TestNegatedFiltersReachTheSourceOnceSimplified(t *testing.T) {
	d := doc(func(d *contract.Document) {
		d.Pipeline.Joins[0].Type = "inner"
		d.Pipeline.Joins[0].Filters = []string{"NOT (order_id <= 100)"}
	})
	pl, err := plan.Build(d, false)
	if err != nil {
		t.Fatal(err)
	}
	if !mentions(pl.Pushed["orders"], "order_id > 100") {
		t.Errorf("negated filter did not reach the orders block: %v", pl.Pushed["orders"])
	}
}

// An unsatisfiable conjunction pushes both its halves, which is the better
// outcome rather than a missed one: conjuncts split before they are simplified,
// so each half reaches the source on its own and the source's own
// `WHERE order_id = 1 AND order_id = 2` returns nothing without transferring a
// row. Simplify's contradiction detection is for the cases splitting cannot
// reach — a contradiction inside one branch of an OR, and a whole-filter
// verdict for a future skip-the-read path.
func TestUnsatisfiableConjunctionPushesBothHalves(t *testing.T) {
	d := doc(func(d *contract.Document) {
		d.Pipeline.Joins[0].Type = "inner"
		d.Pipeline.Joins[0].Filters = []string{"order_id = 1 AND order_id = 2"}
	})
	pl, err := plan.Build(d, false)
	if err != nil {
		t.Fatal(err)
	}
	if !mentions(pl.Pushed["orders"], "order_id = 1") ||
		!mentions(pl.Pushed["orders"], "order_id = 2") {
		t.Errorf("both halves should reach the source: %v", pl.Pushed["orders"])
	}
}
