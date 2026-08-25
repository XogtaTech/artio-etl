package runner

import (
	"testing"

	"github.com/xogtatech/etl-engine-go/internal/contract"
	"github.com/xogtatech/etl-engine-go/internal/frame"
)

// A block declaring a window function is planned whole-frame: the projection
// cannot answer a positional question from a stream of batches.
func TestAWindowedBlockIsMaterialisedByThePlan(t *testing.T) {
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
	pl, err := planRun(doc, false)
	if err != nil {
		t.Fatal(err)
	}
	name := doc.Pipeline.Blocks[0].Name
	if !pl.window[name] {
		t.Error("the plan did not mark the windowed block")
	}
	if !pl.materialise[name] {
		t.Error("a windowed block must be materialised; no batch can answer position alone")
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
	p, err := newProjection(src.Fields, cols)
	if err != nil {
		t.Fatal(err)
	}
	out, err := p.apply(src)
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
	p, err := newProjection(src.Fields, cols)
	if err != nil {
		t.Fatal(err)
	}
	out, err := p.apply(src)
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
	if _, err := planRun(doc, false); err == nil {
		t.Fatal("a filter naming an unknown column was planned without complaint")
	}
}

// Valid block filters plan cleanly, including windowed blocks.
func TestValidBlockFiltersPlan(t *testing.T) {
	doc := doc(func(d *contract.Document) {
		d.Pipeline.Blocks[0].Filters = []string{"order_id > 100", "cust_id is not null"}
	})
	if _, err := planRun(doc, false); err != nil {
		t.Fatalf("valid filters were refused: %v", err)
	}
}

// ---- pushdown through the plan ---------------------------------------------

func pushdownDoc(mutate func(*contract.Document)) *contract.Document {
	return doc(func(d *contract.Document) {
		// A passthrough on the orders block: its filters can reach the
		// orders read.
		d.Pipeline.Joins = append(d.Pipeline.Joins, contract.Join{
			Name: "filtered", Left: "orders", Type: "passthrough",
			Filters: []string{"order_id > 100"},
		})
		d.Pipeline.Targets = append(d.Pipeline.Targets,
			contract.Target{Block: "filtered", Table: "out2", Load: contract.Load{Mode: "append"}})
		if mutate != nil {
			mutate(d)
		}
	})
}

// A passthrough filter over one block's own columns pushes into that block's
// read — the source never delivers the rows the filter discards.
func TestPassthroughFilterPushesToTheSource(t *testing.T) {
	pl, err := planRun(pushdownDoc(nil), false)
	if err != nil {
		t.Fatal(err)
	}
	got := pl.pushed["orders"]
	want := []string{"order_id > 100"}
	if len(got) != 1 || got[0] != want[0] {
		t.Fatalf("pushed = %v, want %v", got, want)
	}
}

// Join-type semantics decide which side a predicate may prune. A LEFT join
// preserves left rows, so a left-column filter pushes; a right-column filter
// cannot (pre-pruning would change which padded rows survive). A FULL join
// preserves neither.
func TestJoinTypeDecidesPushdownSides(t *testing.T) {
	// The fixture: orders(order_id, cust_id, amount_cents) joined to
	// customers(cust_id, region). order_id lives on the left only; region on
	// the right only.
	cases := []struct {
		joinType string
		col      string
		want     bool
	}{
		{"inner", "order_id", true},
		{"inner", "region", true},
		{"left", "order_id", true},   // left preserved
		{"left", "region", false},    // right null-padded: no push
		{"right", "region", true},    // right preserved
		{"right", "order_id", false}, // left null-padded
		{"full", "order_id", false},  // neither side exclusively preserved
		{"anti", "order_id", true},   // output rows come from the left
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
		pl, err := planRun(d, false)
		if err != nil {
			t.Fatalf("%s %s: %v", c.joinType, c.col, err)
		}
		got := len(pl.pushed["orders"]) > 0 || len(pl.pushed["customers"]) > 0
		if got != c.want {
			t.Errorf("%s join, filter on %s: pushed=%v, want %v",
				c.joinType, c.col, got, c.want)
		}
	}
}
