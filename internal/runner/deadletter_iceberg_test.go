package runner

import (
	"context"
	"strings"
	"testing"

	"github.com/xogtatech/artio-etl/internal/plan"

	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/quality"
	"github.com/xogtatech/artio-etl/internal/sources"
)

func icebergDeadLetterDoc() *contract.Document {
	spec := &quality.Spec{
		DeadLetter: quality.DeadLetter{Format: "iceberg", Catalog: "out", Table: "dq.rejected"},
		OnFailure:  "quarantine",
		Columns:    []quality.ColumnRule{{Column: "email", Kind: "notNull"}},
	}
	return gapsDoc("dl_iceberg", []contract.Block{srcBlock(spec)}, nil, []contract.Target{{
		Block: "df_src", Format: "iceberg", Catalog: "out", Table: "gold.clean", Load: contract.Load{Mode: "overwrite"},
	}})
}

func checkIcebergDeadLetter(t *testing.T, cats sources.Catalogs, res *Result, wantRejected int) {
	t.Helper()
	if len(res.DeadLetter) != 1 {
		t.Fatalf("DeadLetter = %+v, want one entry", res.DeadLetter)
	}
	dl := res.DeadLetter[0]
	if dl.Format != "iceberg" || dl.Table != "dq.rejected" || dl.RowCount != wantRejected || dl.Snapshot == 0 {
		t.Errorf("DeadLetter[0] = %+v, want iceberg dq.rejected with %d rows and a snapshot", dl, wantRejected)
	}
	ctx := context.Background()
	cat, _, err := cats.OpenForWrite(ctx, "out")
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := cat.LoadTable(ctx, icetable.Identifier{"dq", "rejected"})
	if err != nil {
		t.Fatalf("the dead letter is not an iceberg table in the out catalog: %v", err)
	}
	at, err := tbl.Scan().ToArrowTable(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer at.Release()
	if int(at.NumRows()) != wantRejected {
		t.Errorf("dead letter table holds %d rows, want %d", at.NumRows(), wantRejected)
	}
	have := map[string]bool{}
	for _, f := range at.Schema().Fields() {
		have[f.Name] = true
	}
	for _, c := range []string{"id", "email", quality.FailuresColumn, quality.FromColumn, quality.RunColumn, quality.AtColumn} {
		if !have[c] {
			t.Errorf("dead letter table lacks column %q (has %v)", c, have)
		}
	}
	if dl.Snapshot != tbl.CurrentSnapshot().SnapshotID {
		t.Errorf("recorded snapshot %d is not the table's current %d", dl.Snapshot, tbl.CurrentSnapshot().SnapshotID)
	}
	if res.DeadLetter[0].Files != nil && len(res.DeadLetter[0].Files) > 0 && strings.HasSuffix(res.DeadLetter[0].Files[0], ".iceberg") {
		t.Errorf("dead letter landed as a file named %v", res.DeadLetter[0].Files)
	}
}

// A dead letter declared format: iceberg is an Iceberg table in its catalog,
// not a CSV file called part-*.iceberg: the materialised gate.
func TestMaterialisedGateWritesAnIcebergDeadLetter(t *testing.T) {
	prev := plan.StreamGates
	plan.StreamGates = false
	defer func() { plan.StreamGates = prev }()
	cats := lakeWithSource(t, 1000) // every fifth email is null: 200 rejected
	res, err := Run(icebergDeadLetterDoc(), Options{Catalogs: cats, Warehouse: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	checkIcebergDeadLetter(t, cats, res, 200)
	if got := res.Targets[0].RowCount; got != 800 {
		t.Errorf("target rows = %d, want the 800 that passed", got)
	}
}

// The same declaration on the streaming gate, which feeds the table a batch
// at a time from its own goroutine.
func TestStreamingGateWritesAnIcebergDeadLetter(t *testing.T) {
	prev := plan.StreamGates
	plan.StreamGates = true
	defer func() { plan.StreamGates = prev }()
	cats := lakeWithSource(t, 1000)
	res, err := Run(icebergDeadLetterDoc(), Options{Catalogs: cats, Warehouse: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	checkIcebergDeadLetter(t, cats, res, 200)
	if got := res.Targets[0].RowCount; got != 800 {
		t.Errorf("target rows = %d, want the 800 that passed", got)
	}
}

func TestUnknownFileFormatIsRefused(t *testing.T) {
	_, err := Run(gapsDoc("bad_fmt", []contract.Block{srcBlock()}, nil, []contract.Target{{
		Block: "df_src", Format: "avro", Table: "t", Load: contract.Load{Mode: "overwrite"},
	}}), Options{Catalogs: lakeWithSource(t, 10), Warehouse: t.TempDir()})
	if err == nil || !strings.Contains(err.Error(), "avro") {
		t.Fatalf("err = %v, want a refusal naming the format", err)
	}
}
