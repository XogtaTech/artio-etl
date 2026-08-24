package predicate

import (
	"strings"
	"testing"

	"github.com/xogtatech/etl-engine-go/internal/frame"
)

func testIndex() map[string]int {
	return map[string]int{"amount": 0, "region": 1}
}

func testRow(amount int64, region string) []frame.Value {
	return []frame.Value{frame.Int(amount), frame.Str(region)}
}

func mustEval(t *testing.T, expr string, r []frame.Value) bool {
	t.Helper()
	e, err := Compile(expr)
	if err != nil {
		t.Fatalf("%q: %v", expr, err)
	}
	got, err := e.Eval(r, testIndex())
	if err != nil {
		t.Fatalf("%q: %v", expr, err)
	}
	return got
}

// The grammar has no precedence rule, so an expression mixing `and` and `or`
// would otherwise be evaluated as whichever connective Compile happened to
// pick — silently turning a disjunction into a conjunction and dropping rows.
// Refusing is the only honest answer; the document can carry each term as its
// own filter.
func TestAMixedExpressionIsRefusedRatherThanMisread(t *testing.T) {
	for _, expr := range []string{
		"amount > 100 or region = 'US' and amount < 200",
		"amount < 5 and amount > 100 or region = 'US'",
	} {
		if _, err := Compile(expr); err == nil {
			t.Errorf("%q compiled; mixed and/or must be refused", expr)
		} else if !strings.Contains(err.Error(), "UNSUPPORTED_FILTER") {
			t.Errorf("%q: error %v is not the typed one", expr, err)
		}
	}
}

func TestPureAndRequiresEveryTerm(t *testing.T) {
	r := testRow(150, "US")
	if !mustEval(t, "amount > 100 and region = 'US'", r) {
		t.Error("both terms hold, so AND must be true")
	}
	if mustEval(t, "amount > 100 and region = 'EU'", r) {
		t.Error("one term fails, so AND must be false")
	}
}

func TestPureOrNeedsOneTerm(t *testing.T) {
	r := testRow(150, "EU")
	if !mustEval(t, "amount > 100 or region = 'US'", r) {
		t.Error("one term holds, so OR must be true")
	}
	if mustEval(t, "amount > 500 or region = 'US'", r) {
		t.Error("neither term holds, so OR must be false")
	}
}

func TestConnectivesAreCaseInsensitive(t *testing.T) {
	r := testRow(150, "US")
	if !mustEval(t, "amount > 100 AND region = 'US'", r) {
		t.Error("uppercase AND was not read as a connective")
	}
	if !mustEval(t, "amount > 100 OR region = 'US'", r) {
		t.Error("mixed-case Or was not read as a connective")
	}
}

func TestNullTestsObserveANullAndComparisonsDoNot(t *testing.T) {
	nullAmount := []frame.Value{frame.NullOf(frame.KindInt), frame.Str("US")}
	if !mustEval(t, "amount is null", nullAmount) {
		t.Error("is null did not observe a null")
	}
	if mustEval(t, "amount is not null", nullAmount) {
		t.Error("is not null held for a null")
	}
	// Three-valued logic: a comparison against null is never true.
	if mustEval(t, "amount > 0", nullAmount) {
		t.Error("a comparison admitted a row whose value is null")
	}
	if !mustEval(t, "region is not null", nullAmount) {
		t.Error("is not null failed for a present value")
	}
}
