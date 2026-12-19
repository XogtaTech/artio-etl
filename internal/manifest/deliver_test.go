package manifest

import (
	"testing"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/deliver"
	"github.com/xogtatech/artio-etl/internal/runner"
)

// A delivery is a target entry in the run manifest: its table is the
// delivery's label, its status follows the commit, and the manifest still
// validates against the schema the control plane reads.
func TestDeliveriesAreTargetsInTheManifest(t *testing.T) {
	d := &contract.Document{Pipeline: contract.Pipeline{
		Name: "chargebacks_out",
		Targets: []contract.Target{
			{Block: "out", Deliver: &contract.Deliver{Connection: "settlement_pg", Kind: "database", Table: "settlement.chargebacks", Mode: "replace"}},
			{Block: "out", Deliver: &contract.Deliver{Connection: "files", Kind: "file", Path: "c/${business_date}.csv", Format: "csv", Mode: "create"}},
		},
	}}
	r := result()
	r.Targets = nil
	r.Deliveries = []deliver.Delivered{
		{Target: 0, Connection: "settlement_pg", Kind: "database", Destination: "settlement.chargebacks", RowCount: 7, Status: deliver.StatusCommitted},
		{Target: 1, Connection: "files", Kind: "file", Destination: "c/2026-12-19.csv", RowCount: 7, Status: deliver.StatusCommitted},
	}
	m := Build(d, r, Options{})
	validate(t, m)
	if m.Targets[0].Table != "deliver:settlement_pg/settlement.chargebacks" || m.Targets[0].Mode != "overwrite" ||
		m.Targets[0].Status != "succeeded" || *m.Targets[0].RowsWritten != 7 {
		t.Fatalf("%+v", m.Targets[0])
	}
	if m.Targets[1].Table != "deliver:files/c/2026-12-19.csv" || m.Targets[1].Mode != "append" {
		t.Fatalf("%+v", m.Targets[1])
	}

	r.Status = "failed"
	r.Failure = &runner.Failure{Code: deliver.CodeRefused, Pointer: "/pipeline/targets/1", Message: "x"}
	r.Deliveries = []deliver.Delivered{{Target: 0, Status: deliver.StatusAborted, Destination: "settlement.chargebacks", Connection: "settlement_pg"}}
	m = Build(d, r, Options{})
	validate(t, m)
	if m.Targets[0].Status != "failed" || m.Targets[1].Status != "failed" || m.Targets[0].RowsWritten != nil {
		t.Fatalf("%+v", m.Targets)
	}
}
