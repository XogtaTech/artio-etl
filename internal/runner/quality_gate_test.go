package runner

import (
	"errors"
	"testing"
	"time"

	"github.com/xogtatech/etl-engine-go/internal/frame"
	"github.com/xogtatech/etl-engine-go/internal/quality"
	"github.com/xogtatech/etl-engine-go/internal/targets"
)

func gateFixture(t *testing.T) *frame.Frame {
	t.Helper()
	f := frame.New([]frame.Field{
		{Name: "id", Kind: frame.KindInt},
		{Name: "email", Kind: frame.KindString},
	})
	rows := [][]frame.Value{
		{frame.Int(1), frame.Str("ada@example.com")},
		{frame.Int(2), frame.NullOf(frame.KindString)}, // breaks the notNull rule
	}
	for _, r := range rows {
		if err := f.Append(r); err != nil {
			t.Fatal(err)
		}
	}
	return f
}

func gateSpec(onFailure string) *quality.Spec {
	return &quality.Spec{
		DeadLetter: quality.DeadLetter{Table: "dead_letter"},
		OnFailure:  onFailure,
		Columns:    []quality.ColumnRule{{Column: "email", Kind: "notNull"}},
	}
}

// A gate on a block applies before anything downstream reads the node, so a
// quarantined row can never reach a join or a target. Before this ran at all,
// a block declaring `quality` wrote every row ungated.
func TestABlockGateQuarantinesBeforeAnythingDownstream(t *testing.T) {
	res := &Result{}
	gated, err := runQualityGate(gateFixture(t), gateSpec("quarantine"), "customers",
		"run-1", time.Now(), targets.Options{Warehouse: t.TempDir(), Format: "csv"}, res, false)
	if err != nil {
		t.Fatal(err)
	}
	if got := gated.NumRows(); got != 1 {
		t.Fatalf("quarantine returned %d rows, want the 1 that passed", got)
	}
	if len(res.Violations) != 1 {
		t.Fatalf("recorded %d violations, want 1", len(res.Violations))
	}
	if len(res.DeadLetter) != 1 || res.DeadLetter[0].RowCount != 1 {
		t.Fatalf("the rejected row did not land in the dead-letter: %+v", res.DeadLetter)
	}
}

// The default policy stops the run, but only after the evidence has landed.
func TestAFailingDefaultPolicyStopsAfterTheDeadLetterIsWritten(t *testing.T) {
	res := &Result{}
	_, err := runQualityGate(gateFixture(t), gateSpec(""), "customers",
		"run-1", time.Now(), targets.Options{Warehouse: t.TempDir(), Format: "csv"}, res, false)
	if err == nil {
		t.Fatal("a failing rule under the default policy must fail the gate")
	}
	var gf *gateFailure
	if !errors.As(err, &gf) || gf.code != "QUALITY_VIOLATION" {
		t.Fatalf("error %v is not a QUALITY_VIOLATION gate failure", err)
	}
	if len(res.DeadLetter) != 1 {
		t.Fatalf("the dead-letter must be written even when the policy fails the run: %+v", res.DeadLetter)
	}
}

// Warn records the violation and lets every row through.
func TestWarnRecordsTheViolationAndWritesEverything(t *testing.T) {
	res := &Result{}
	gated, err := runQualityGate(gateFixture(t), gateSpec("warn"), "customers",
		"run-1", time.Now(), targets.Options{Warehouse: t.TempDir(), Format: "csv"}, res, false)
	if err != nil {
		t.Fatal(err)
	}
	if gated.NumRows() != 2 {
		t.Fatalf("warn returned %d rows, want all 2", gated.NumRows())
	}
	if len(res.Violations) != 1 {
		t.Fatalf("warn recorded %d violations, want 1", len(res.Violations))
	}
}

// A dry run answers whether the gate would fail — it evaluates every rule and
// reports every violation — but writes nothing. Before the flag reached the
// gate, "dry" was a lie told only where rejected rows existed.
func TestADryRunEvaluatesTheGateButWritesNothing(t *testing.T) {
	res := &Result{}
	gated, err := runQualityGate(gateFixture(t), gateSpec("quarantine"), "customers",
		"run-1", time.Now(), targets.Options{Warehouse: t.TempDir(), Format: "csv"}, res, true)
	if err != nil {
		t.Fatal(err)
	}
	if got := gated.NumRows(); got != 1 {
		t.Fatalf("quarantine returned %d rows, want the 1 that passed", got)
	}
	if len(res.Violations) != 1 {
		t.Fatalf("dry run recorded %d violations, want 1", len(res.Violations))
	}
	if len(res.DeadLetter) != 0 {
		t.Fatalf("a dry run wrote a dead-letter: %+v", res.DeadLetter)
	}
}

// A failing gate fails a dry run too — that is exactly what the operator was
// trying to find out.
func TestADryRunStillFailsOnTheFailPolicy(t *testing.T) {
	res := &Result{}
	_, err := runQualityGate(gateFixture(t), gateSpec("fail"), "customers",
		"run-1", time.Now(), targets.Options{Warehouse: t.TempDir(), Format: "csv"}, res, true)
	var gf *gateFailure
	if !errors.As(err, &gf) || gf.code != "QUALITY_VIOLATION" {
		t.Fatalf("error %v is not a QUALITY_VIOLATION gate failure", err)
	}
}
