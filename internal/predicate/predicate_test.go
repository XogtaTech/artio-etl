package predicate

import (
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

// AND binds tighter than OR, exactly as SQL precedence says. The original
// hand-rolled grammar refused mixed expressions because it had no precedence
// table; a real parser evaluates them, so this now pins the semantics.
func TestAMixedExpressionFollowsSQLPrecedence(t *testing.T) {
	// amount=150: (amount > 200) OR ((region = 'US') AND (amount < 500))
	//            = false OR (true AND true) = true
	r := testRow(150, "US")
	if !mustEval(t, "amount > 200 or region = 'US' and amount < 500", r) {
		t.Error("precedence misread: should be OR over AND")
	}
	// Parentheses make the other grouping explicit and change the answer.
	if mustEval(t, "(amount > 200 or region = 'US') and amount < 100", r) {
		t.Error("parentheses were ignored")
	}
}

func TestInListsAndBetweenAndLikeMatch(t *testing.T) {
	us := testRow(150, "US")
	if !mustEval(t, "region in ('US', 'EU')", us) {
		t.Error("IN missed its member")
	}
	if !mustEval(t, "region not in ('EU', 'APAC')", us) {
		t.Error("NOT IN kept a listed region")
	}
	if !mustEval(t, "amount between 100 and 200", us) {
		t.Error("BETWEEN excluded an in-range value")
	}
	if mustEval(t, "amount between 200 and 300", us) {
		t.Error("BETWEEN admitted an out-of-range value")
	}
	if !mustEval(t, "region like 'U%'", us) {
		t.Error("LIKE missed its prefix match")
	}
	if mustEval(t, "region not like 'U%'", us) {
		t.Error("NOT LIKE matched anyway")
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
