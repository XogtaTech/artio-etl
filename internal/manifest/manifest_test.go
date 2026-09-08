package manifest

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"testing"

	"github.com/xeipuuv/gojsonschema"

	"github.com/xogtatech/snook-etl/internal/contract"
	"github.com/xogtatech/snook-etl/internal/runner"
	"github.com/xogtatech/snook-etl/internal/targets"
)

// The schema is the contract the control-plane API and the UI are written
// against, and the archived PySpark engine emits it. Nothing checked that this
// engine did, and it did not: it marshalled runner.Result raw, which fails on
// every axis and reaches the UI as `pipeline.commitSha` on a string — a
// TypeError that takes the Runs screen down rather than leaving a blank cell.
//
// This is the check that was missing. Every case below renders a manifest and
// validates the actual JSON against the actual schema file.
func validate(t *testing.T, m Manifest) {
	t.Helper()
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	path, err := filepath.Abs("../../schemas/run-manifest.schema.json")
	if err != nil {
		t.Fatal(err)
	}
	result, err := gojsonschema.Validate(
		gojsonschema.NewReferenceLoader("file://"+path),
		gojsonschema.NewBytesLoader(raw),
	)
	if err != nil {
		t.Fatalf("validating: %v", err)
	}
	if !result.Valid() {
		for _, e := range result.Errors() {
			t.Errorf("schema: %s", e)
		}
		t.Fatalf("manifest does not validate:\n%s", raw)
	}
}

func doc() *contract.Document {
	return &contract.Document{Pipeline: contract.Pipeline{
		Name: "customer_dim_load",
		Targets: []contract.Target{
			{Block: "df_cust", Table: "gold.customer_dim", Catalog: "lake", Format: "iceberg",
				Load: contract.Load{Mode: "scd2"}},
			{Block: "latest_only", Table: "gold.audit", Load: contract.Load{Mode: "append"}},
		},
	}}
}

func result() *runner.Result {
	return &runner.Result{
		Pipeline:  "customer_dim_load",
		RunID:     "0192f0a1-7c3d-7abc-8def-0123456789ab",
		StartedAt: "2026-09-08T13:04:05.000Z",
		Duration:  "1500",
		Status:    "succeeded",
		Targets: []targets.Written{
			{Table: "gold.customer_dim", Format: "iceberg", Mode: "scd2", RowCount: 42},
		},
	}
}

func TestASucceededRunValidates(t *testing.T) {
	m := Build(doc(), result(), Options{})
	validate(t, m)

	if m.Pipeline.CommitSha != "local" {
		t.Errorf("a run with no commit must be marked local, got %q", m.Pipeline.CommitSha)
	}
	if m.Mode != "run" {
		t.Errorf("mode = %q", m.Mode)
	}
	if m.FinishedAt == nil || *m.FinishedAt != "2026-09-08T13:04:06.500Z" {
		t.Errorf("finishedAt = %v, want start plus the duration", m.FinishedAt)
	}
}

// A declared target that never wrote is reported skipped rather than left out.
// "This target did not run" is what a reader is looking for, and an absent row
// says it far too quietly.
func TestADeclaredTargetThatDidNotWriteIsSkipped(t *testing.T) {
	m := Build(doc(), result(), Options{})
	validate(t, m)

	if len(m.Targets) != 2 {
		t.Fatalf("both declared targets belong in the manifest, got %d", len(m.Targets))
	}
	if m.Targets[0].Status != "succeeded" || m.Targets[0].RowsWritten == nil || *m.Targets[0].RowsWritten != 42 {
		t.Errorf("written target: %+v", m.Targets[0])
	}
	if m.Targets[1].Status != "skipped" || m.Targets[1].RowsWritten != nil {
		t.Errorf("unwritten target: %+v", m.Targets[1])
	}
}

func TestAFailedRunCarriesAClassifiedError(t *testing.T) {
	res := result()
	res.Status = "failed"
	res.Targets = nil
	res.Failure = &runner.Failure{
		Code: "WRITE_FAILED", Pointer: "/pipeline/targets/0", Message: "catalog refused the commit",
		Retryable: true,
	}
	m := Build(doc(), res, Options{CommitSha: "9f1c2ab"})
	validate(t, m)

	if m.Error == nil || m.Error.Stage != "runtime" {
		t.Fatalf("error = %+v", m.Error)
	}
	if m.Targets[0].Status != "failed" {
		t.Errorf("the target named by the failure pointer should read failed: %+v", m.Targets[0])
	}
}

// Every stage the schema names must be reachable, or the classification is
// decoration: a code that maps to nothing valid fails validation at the worst
// possible moment, when a run has already failed for another reason.
func TestEveryClassifiedStageValidates(t *testing.T) {
	for _, code := range []string{
		"INVALID_DOCUMENT", "UNKNOWN_BLOCK", "UNSUPPORTED_TRANSFORM",
		"UNSUPPORTED_CATALOG", "CONNECTION_UNAVAILABLE", "SOMETHING_NEW",
	} {
		res := result()
		res.Status = "failed"
		res.Failure = &runner.Failure{Code: code, Message: "m"}
		validate(t, Build(doc(), res, Options{}))
	}
}

func TestADryRunSaysSo(t *testing.T) {
	m := Build(doc(), result(), Options{DryRun: true})
	validate(t, m)
	if m.Mode != "dry-run" {
		t.Errorf("mode = %q", m.Mode)
	}
}

// The two fields the engine had wrong. A "go-<nanos>" id and an RFC3339
// timestamp in local time both validate against nothing, and both are what
// the engine emitted before this.
func TestTheRunIdAndTimestampAreTheShapesTheSchemaRequires(t *testing.T) {
	raw, err := os.ReadFile("../../schemas/run-manifest.schema.json")
	if err != nil {
		t.Fatal(err)
	}
	var schema struct {
		Defs map[string]struct {
			Pattern string `json:"pattern"`
		} `json:"$defs"`
	}
	if err := json.Unmarshal(raw, &schema); err != nil {
		t.Fatal(err)
	}

	m := Build(doc(), result(), Options{})
	if !regexp.MustCompile(schema.Defs["sortableId"].Pattern).MatchString(m.RunID) {
		t.Errorf("run id %q is not a UUIDv7 or ULID", m.RunID)
	}
	if !regexp.MustCompile(schema.Defs["timestamp"].Pattern).MatchString(m.StartedAt) {
		t.Errorf("startedAt %q is not UTC with a Z", m.StartedAt)
	}
}
