package runner

import (
	"errors"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/execute"

	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/quality"
	"github.com/xogtatech/artio-etl/internal/targets"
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
		"run-1", time.Now(), targets.Options{Warehouse: t.TempDir(), Format: "csv"}, Options{}, res, false)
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
		"run-1", time.Now(), targets.Options{Warehouse: t.TempDir(), Format: "csv"}, Options{}, res, false)
	if err == nil {
		t.Fatal("a failing rule under the default policy must fail the gate")
	}
	var gf *execute.CodedError
	if !errors.As(err, &gf) || gf.Code != "QUALITY_VIOLATION" {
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
		"run-1", time.Now(), targets.Options{Warehouse: t.TempDir(), Format: "csv"}, Options{}, res, false)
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
		"run-1", time.Now(), targets.Options{Warehouse: t.TempDir(), Format: "csv"}, Options{}, res, true)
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
		"run-1", time.Now(), targets.Options{Warehouse: t.TempDir(), Format: "csv"}, Options{}, res, true)
	var gf *execute.CodedError
	if !errors.As(err, &gf) || gf.Code != "QUALITY_VIOLATION" {
		t.Fatalf("error %v is not a QUALITY_VIOLATION gate failure", err)
	}
}

// The streamed gate settles the same things the whole-frame gate does: the
// passing rows go on in order, the rejected rows land in the dead-letter with
// their evidence, and the report and counts match.
func TestAStreamedGateMatchesTheWholeFrameGate(t *testing.T) {
	fields := []frame.Field{{Name: "id", Kind: frame.KindInt}, {Name: "email", Kind: frame.KindString}}
	whole := frame.New(fields)
	for i := 0; i < 5000; i++ {
		email := frame.Str("e")
		if i%20 == 3 {
			email = frame.NullOf(frame.KindString)
		}
		if err := whole.Append([]frame.Value{frame.Int(int64(i)), email}); err != nil {
			t.Fatal(err)
		}
	}
	spec := gateSpec("quarantine")
	now := time.Unix(1700000000, 0).UTC()

	wantRes := &Result{}
	want, err := runQualityGate(whole, spec, "n", "run", now,
		targets.Options{Warehouse: t.TempDir(), Format: "parquet"}, Options{}, wantRes, false)
	if err != nil {
		t.Fatal(err)
	}

	for _, workers := range []int{1, 3} {
		cut := 997 * workers
		src := func(yield func(*frame.Frame, error) bool) {
			for lo := 0; lo < 5000; lo += cut {
				if !yield(whole.Slice(lo, min(lo+cut, 5000)), nil) {
					return
				}
			}
		}
		res := &Result{}
		wh := t.TempDir()
		n, err := gatedStream(execute.Streaming(fields, src), spec, "n", "run", now,
			targets.Options{Warehouse: wh, Format: "parquet"}, Options{}, res, false)
		if err != nil {
			t.Fatal(err)
		}
		got, err := n.Collect()
		if err != nil {
			t.Fatal(err)
		}
		if err := res.settleGates(); err != nil {
			t.Fatal(err)
		}
		if got.NumRows() != want.NumRows() {
			t.Fatalf("passing %d, want %d", got.NumRows(), want.NumRows())
		}
		for i := 0; i < got.NumRows(); i++ {
			if got.At(i, 0).I != want.At(i, 0).I {
				t.Fatalf("row %d out of order", i)
			}
		}
		if len(res.DeadLetter) != 1 || res.DeadLetter[0].RowCount != wantRes.DeadLetter[0].RowCount {
			t.Errorf("dead letter %+v, want %+v", res.DeadLetter, wantRes.DeadLetter)
		}
		if len(res.Violations) != 1 || res.Violations[0] != wantRes.Violations[0] {
			t.Errorf("violations %+v, want %+v", res.Violations, wantRes.Violations)
		}
	}
}
