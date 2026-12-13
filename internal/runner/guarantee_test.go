package runner

import (
	"strings"
	"testing"

	"github.com/xogtatech/artio-etl/internal/plan"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// A pipeline asks; the planner answers before anything opens.
//
// Each of these is a failure the platform had, which the author of a pipeline
// had no way to rule out. The engine grew exact decimals so money is money,
// and nothing stopped a float being pointed at the money table. Reruns happen,
// and an append is not the same table afterwards. Delete files strand a table
// in the cloud that wrote it, because Unity refuses the whole table rather
// than the snapshot carrying them.
//
// What is asserted below is not only that a bad pipeline is refused, but that
// a good one is not — a check that refuses everything protects nothing.

func targetAsking(mode string, guarantees ...string) contract.Target {
	return contract.Target{
		Block:      "gold",
		Load:       contract.Load{Mode: mode},
		Guarantees: guarantees,
	}
}

func TestExactNumbersRefusesAFloatAndNamesTheColumn(t *testing.T) {
	fields := []frame.Field{
		{Name: "customer_id", Kind: frame.KindString},
		frame.DecimalField("balance", 18, 2),
		{Name: "rate", Kind: frame.KindFloat},
		{Name: "fee", Kind: frame.KindFloat},
	}
	err := plan.CheckGuarantees(targetAsking("overwrite", contract.GuaranteeExactNumbers), fields)
	if err == nil {
		t.Fatal("a target asking for exact numbers accepted two float columns")
	}
	// The column names are the point: "somewhere in this pipeline there is a
	// double" is not something an author can act on.
	for _, want := range []string{"rate", "fee", contract.GuaranteeExactNumbers} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("refusal %q does not mention %q", err, want)
		}
	}
	if strings.Contains(err.Error(), "balance") || strings.Contains(err.Error(), "customer_id") {
		t.Errorf("refusal %q names a column that is not approximate", err)
	}
}

func TestExactNumbersAcceptsDecimalsAndIntegers(t *testing.T) {
	fields := []frame.Field{
		{Name: "customer_id", Kind: frame.KindString},
		{Name: "txn_count", Kind: frame.KindInt},
		frame.DecimalField("balance", 18, 2),
		{Name: "opened", Kind: frame.KindDate},
	}
	if err := plan.CheckGuarantees(targetAsking("overwrite", contract.GuaranteeExactNumbers), fields); err != nil {
		t.Fatalf("a table of exact columns was refused: %v", err)
	}
}

func TestReplayableRefusesAnAppend(t *testing.T) {
	err := plan.CheckGuarantees(targetAsking("append", contract.GuaranteeReplayable), nil)
	if err == nil {
		t.Fatal("an append was accepted as replayable; a second run adds its rows again")
	}
	if !strings.Contains(err.Error(), "again") {
		t.Errorf("refusal %q does not say what a second run would do", err)
	}
}

func TestReplayableAcceptsTheLoadsThatAreTheirOwnSecondRun(t *testing.T) {
	for _, mode := range []string{"overwrite", "scd2", "upsert", "merge"} {
		if err := plan.CheckGuarantees(targetAsking(mode, contract.GuaranteeReplayable), nil); err != nil {
			t.Errorf("%s was refused as not replayable: %v", mode, err)
		}
	}
}

func TestNoDeleteFilesRefusesMergeOnRead(t *testing.T) {
	target := targetAsking("scd2", contract.GuaranteeNoDeleteFiles)
	target.Load.Strategy = "merge-on-read"
	err := plan.CheckGuarantees(target, nil)
	if err == nil {
		t.Fatal("merge-on-read was accepted by a target that must hold no delete files")
	}
	if !strings.Contains(err.Error(), "copy-on-write") {
		t.Errorf("refusal %q does not say what to do instead", err)
	}

	// Unset means copy-on-write, which is what the guarantee wants.
	target.Load.Strategy = ""
	if err := plan.CheckGuarantees(target, nil); err != nil {
		t.Errorf("a target with no strategy was refused: %v", err)
	}
}

// Several guarantees on one target, and the first that fails is the one
// reported — with its own name, so an author fixing one is not told about a
// different one.
func TestTheRefusalNamesTheGuaranteeThatFailed(t *testing.T) {
	target := targetAsking("append",
		contract.GuaranteeExactNumbers, contract.GuaranteeReplayable)
	err := plan.CheckGuarantees(target, []frame.Field{{Name: "amount", Kind: frame.KindInt}})
	if err == nil {
		t.Fatal("an append asking to be replayable was accepted")
	}
	if !strings.Contains(err.Error(), contract.GuaranteeReplayable) {
		t.Errorf("refusal %q does not name the guarantee that failed", err)
	}
	if strings.Contains(err.Error(), contract.GuaranteeExactNumbers) {
		t.Errorf("refusal %q names a guarantee that held", err)
	}
}

// A target that asks for nothing is unaffected. Guarantees are opt-in, and a
// pipeline written before they existed must run exactly as it did.
func TestATargetThatAsksForNothingIsUnaffected(t *testing.T) {
	fields := []frame.Field{{Name: "rate", Kind: frame.KindFloat}}
	if err := plan.CheckGuarantees(targetAsking("append"), fields); err != nil {
		t.Fatalf("a target asking for no guarantees was refused: %v", err)
	}
}

// Every guarantee the vocabulary offers has an answer here. Adding one to
// contract.Guarantees without adding it to the switch would leave a name a
// document may use and the planner cannot check.
func TestEveryGuaranteeInTheVocabularyHasAnAnswer(t *testing.T) {
	for _, g := range contract.Guarantees() {
		// A target shaped so that every guarantee holds: an overwrite, no
		// strategy, exact columns. Any refusal here is a missing answer
		// rather than a failing guarantee.
		err := plan.CheckGuarantees(targetAsking("overwrite", g),
			[]frame.Field{{Name: "id", Kind: frame.KindString}})
		if err != nil && strings.Contains(err.Error(), "has no answer for it") {
			t.Errorf("guarantee %q is in the vocabulary and the planner cannot check it", g)
		}
	}
}

// The whole path: a document says what it needs, and plan.Build refuses before
// anything opens.
//
// The unit tests above check the answers; this checks that the planner asks
// them at all, and asks them where the schemas are — a guarantee evaluated
// after the first read would be a guarantee that lets a run touch a database
// before refusing.
func TestPlanningRefusesAPipelineThatCannotKeepItsPromise(t *testing.T) {
	d := doc(func(d *contract.Document) {
		d.Pipeline.Targets[0].Load = contract.Load{Mode: "append"}
		d.Pipeline.Targets[0].Guarantees = []string{contract.GuaranteeReplayable}
	})
	_, err := plan.Build(d, false)
	if err == nil {
		t.Fatal("a pipeline appending to a target that must be replayable was planned")
	}
	if !strings.Contains(err.Error(), contract.GuaranteeReplayable) {
		t.Errorf("the refusal %q does not name the guarantee", err)
	}
}

// And the schema the planner computed is what answers the column question, so
// a float arriving through a join is caught as surely as one declared on a
// block.
func TestPlanningSeesTheColumnsAsTheyReachTheTarget(t *testing.T) {
	d := doc(func(d *contract.Document) {
		d.Pipeline.Blocks[0].Columns = append(d.Pipeline.Blocks[0].Columns,
			contract.Column{Name: "rate", Type: "double", Keep: true})
		d.Pipeline.Targets[0].Load = contract.Load{Mode: "overwrite"}
		d.Pipeline.Targets[0].Guarantees = []string{contract.GuaranteeExactNumbers}
	})
	_, err := plan.Build(d, false)
	if err == nil {
		t.Fatal("a float reaching the target through a join was not caught")
	}
	if !strings.Contains(err.Error(), "rate") {
		t.Errorf("the refusal %q does not name the column", err)
	}
}

// A pipeline that keeps its promise plans normally.
func TestAPipelineThatKeepsItsPromiseIsPlanned(t *testing.T) {
	d := doc(func(d *contract.Document) {
		d.Pipeline.Targets[0].Load = contract.Load{Mode: "overwrite"}
		d.Pipeline.Targets[0].Guarantees = []string{
			contract.GuaranteeExactNumbers, contract.GuaranteeReplayable, contract.GuaranteeNoDeleteFiles,
		}
	})
	if _, err := plan.Build(d, false); err != nil {
		t.Fatalf("a pipeline that keeps all three promises was refused: %v", err)
	}
}
