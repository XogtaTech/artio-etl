package lineage

import (
	"testing"

	"github.com/xogtatech/artio-etl/internal/contract"
)

// The spelling is the contract. Two pipelines connect in the graph because one
// writes the string another reads, so a change here silently disconnects a
// graph rather than breaking a build.
func TestDatasetNames(t *testing.T) {
	for _, c := range []struct {
		name string
		src  contract.Source
		want string
	}{
		{"a catalog table is named by catalog and table",
			contract.Source{Kind: "iceberg", Catalog: "polaris_prod", Table: "gold.customer_dim"},
			"iceberg://polaris_prod/gold.customer_dim"},
		{"delta is spelled the same way",
			contract.Source{Kind: "delta", Catalog: "lake", Table: "silver.x"},
			"delta://lake/silver.x"},
		{"a database table is named by its connection, never its host",
			contract.Source{Kind: "jdbc", Connection: "postgres_oltp", Table: "sales.orders"},
			"jdbc:postgres_oltp/sales.orders"},
		{"a query has no table, and is not named by its SQL",
			contract.Source{Kind: "jdbc", Connection: "oracle_crm", Mode: "sql", Table: "ignored"},
			"jdbc:oracle_crm/(query)"},
		{"a file source is named by its connection",
			contract.Source{Kind: "file", Connection: "mainframe_landing"},
			"file:mainframe_landing/"},
	} {
		if got := SourceDataset(c.src); got != c.want {
			t.Errorf("%s: got %q, want %q", c.name, got, c.want)
		}
	}

	if got := TargetDataset(contract.Target{Format: "iceberg", Catalog: "glue", Table: "gold.x"}); got != "iceberg://glue/gold.x" {
		t.Errorf("target: got %q", got)
	}
}

// A target with no catalog is landed output. Named by the old rule it became
// ":///sales.orders" — an empty scheme and an empty catalog — so every landed
// target in the estate shared a namespace and the graph merged unrelated
// pipelines into one node.
func TestALandedTargetIsNamedAsLandedRatherThanAnEmptyCatalog(t *testing.T) {
	got := TargetDataset(contract.Target{Table: "rollup.by_region", Load: contract.Load{Mode: "overwrite"}})
	if got != "landed:/rollup.by_region" {
		t.Fatalf("got %q, want landed:/rollup.by_region", got)
	}
	other := TargetDataset(contract.Target{Table: "guarded.full_load"})
	if got == other {
		t.Fatal("two landed targets with different tables must not share a name")
	}
}

// A target written by one pipeline and read by another must produce the
// identical string from both sides, which is the whole mechanism by which the
// project-wide graph has any edges at all.
func TestATargetAndASourceForTheSameTableAgree(t *testing.T) {
	target := contract.Target{Format: "iceberg", Catalog: "polaris_prod", Table: "gold.customer_dim"}
	source := contract.Source{Kind: "iceberg", Catalog: "polaris_prod", Table: "gold.customer_dim"}
	if TargetDataset(target) != SourceDataset(source) {
		t.Fatalf("a written table and the same table read do not match:\n  write %q\n  read  %q",
			TargetDataset(target), SourceDataset(source))
	}
}

// Ordering is by pipeline name so the emitted graph can be committed as a
// fixture and compared; directory order is not stable across machines.
func TestTheGraphIsOrderedByPipelineName(t *testing.T) {
	docs := []*contract.Document{
		{Pipeline: contract.Pipeline{Name: "zulu"}},
		{Pipeline: contract.Pipeline{Name: "alpha"}},
	}
	g := Across(docs)
	if g.Pipelines[0].Job != "alpha" || g.Pipelines[1].Job != "zulu" {
		t.Fatalf("not ordered: %v", g.Pipelines)
	}
}

// Empty rather than null: the UI iterates these without a guard, and a null
// list is the kind of thing that reads as an empty one until it does not.
func TestAPipelineWithNothingDeclaredEmitsEmptyLists(t *testing.T) {
	e := Of(&contract.Document{Pipeline: contract.Pipeline{Name: "p"}})
	if e.Inputs == nil || e.Outputs == nil {
		t.Fatalf("nil lists: %+v", e)
	}
}

// A delivery leaves the lake; its dataset names the connection and the
// destination, never a host.
func TestADeliveryIsNamedByItsConnection(t *testing.T) {
	got := TargetDataset(contract.Target{Block: "out", Deliver: &contract.Deliver{
		Connection: "settlement_pg", Kind: "database", Table: "settlement.chargebacks", Mode: "append"}})
	if got != "deliver-database://settlement_pg/settlement.chargebacks" {
		t.Fatal(got)
	}
}
