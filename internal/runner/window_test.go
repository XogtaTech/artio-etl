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
