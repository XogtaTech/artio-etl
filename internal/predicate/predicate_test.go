package predicate

import (
	"strings"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/frame"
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

// ---- scalar functions inside filters ---------------------------------------
//
// The filter borrows the transform registry's implementations, so anything
// the engine can compute per row it can also test per row — upper, year, md5
// and friends behave here exactly as they behave in a projection.

func funcRow() ([]frame.Value, map[string]int) {
	orderDate := frame.Date(time.Date(2026, 8, 24, 0, 0, 0, 0, time.UTC))
	row := []frame.Value{frame.Int(150), frame.Str("us"), orderDate}
	return row, map[string]int{"amount": 0, "region": 1, "order_date": 2}
}

func mustEvalRow(t *testing.T, expr string, row []frame.Value, index map[string]int) bool {
	t.Helper()
	e, err := Compile(expr)
	if err != nil {
		t.Fatalf("%q: %v", expr, err)
	}
	got, err := e.Eval(row, index)
	if err != nil {
		t.Fatalf("%q: %v", expr, err)
	}
	return got
}

func TestScalarFunctionsWorkInsideFilters(t *testing.T) {
	row, index := funcRow()

	// A datetime function against a date column.
	if !mustEvalRow(t, "year(order_date) = 2026", row, index) {
		t.Error("year(order_date) = 2026 did not match")
	}
	if mustEvalRow(t, "year(order_date) = 2025", row, index) {
		t.Error("year(order_date) matched the wrong year")
	}
	// A string function whose result feeds an IN list.
	if !mustEvalRow(t, "upper(region) in ('US', 'EU')", row, index) {
		t.Error("upper(region) in (...) did not match lowercase source data")
	}
	// A function on the left of LIKE.
	if !mustEvalRow(t, "upper(region) like 'U%'", row, index) {
		t.Error("upper(region) like 'U%' did not match")
	}
	// Null propagation holds inside filters: upper of a null is null, and
	// null never matches.
	nullRegion := []frame.Value{frame.Int(150), frame.NullOf(frame.KindString)}
	if mustEvalRow(t, "upper(region) in ('US', 'EU')", nullRegion, index) {
		t.Error("a null region matched through upper()")
	}
}

func TestFunctionFiltersRefuseWhatTheyShould(t *testing.T) {
	row, index := funcRow()

	// An unregistered function names itself.
	if _, err := Compile("wibble(region) = 'x'"); err == nil ||
		!strings.Contains(err.Error(), "UNKNOWN_TRANSFORM") {
		t.Errorf("expected UNKNOWN_TRANSFORM, got %v", err)
	}
	// A window function cannot answer position inside a filter.
	if _, err := Compile("rank(order_date) over (order by amount) = 1"); err == nil ||
		!strings.Contains(err.Error(), "UNSUPPORTED_FILTER") {
		t.Errorf("window call in filter must be refused, got %v", err)
	}
	// A subquery as an IN argument.
	if _, err := Compile("region in (select code from t)"); err == nil ||
		!strings.Contains(err.Error(), "UNSUPPORTED_FILTER") {
		t.Errorf("subquery in filter must be refused, got %v", err)
	}
	// An aggregate needs a group, not a row.
	if _, err := Compile("sum(amount) > 150"); err == nil ||
		!strings.Contains(err.Error(), "UNSUPPORTED_FILTER") {
		t.Errorf("aggregate in a row filter must be refused, got %v", err)
	}
	// Arithmetic is part of the language: amount is 150 in the row below.
	if !mustEval(t, "amount + 1 > 150", testRow(150, "US")) || mustEval(t, "amount + 1 > 151", testRow(150, "US")) {
		t.Error("arithmetic in a filter must evaluate")
	}

	_ = row
	_ = index
}

func TestLiteralTypingSurvivesParsing(t *testing.T) {
	// Function arguments keep the parser's typing: an unquoted literal stays
	// numeric, a quoted one stays text, and typeof sees the difference.
	row := []frame.Value{frame.NullOf(frame.KindInt)}
	index := map[string]int{"v": 0}
	if !mustEvalRow(t, "typeof(coalesce(v, 5)) = 'int'", row, index) {
		t.Error("the numeric literal 5 lost its kind on the way into the function")
	}
	if !mustEvalRow(t, "typeof(coalesce(v, 'x')) = 'string'", row, index) {
		t.Error("the string literal 'x' lost its kind on the way into the function")
	}
	// Comparison operands are deliberately coercive, matching SQL's implicit
	// casts: '5' compares equal to 5.
	if mustEvalRow(t, "v = 5", row, index) {
		t.Error("a null should not match anything")
	}
	numRow := []frame.Value{frame.Str("5")}
	if !mustEvalRow(t, "v = 5", numRow, index) {
		t.Error("'5' should compare equal to 5 under SQL's implicit cast")
	}
}

// Source pushdown renders the tree back to SQL text — composed into a
// database WHERE clause, so what the document declares is what the database
// executes. Literals escape; identifiers validate.
func TestSQLRenderingForSourcePushdown(t *testing.T) {
	cases := []struct{ expr, want string }{
		{"amount > 100", "amount > 100"},
		{"region = 'US'", "region = 'US'"},
		{"region != 'EU'", "region != 'EU'"},
		{"a = 1 and b = 2", "(a = 1 AND b = 2)"},
		{"a = 1 or b = 2", "(a = 1 OR b = 2)"},
		{"email like 'a%'", "email LIKE 'a%'"},
		{"amount between 1 and 9", "amount BETWEEN 1 AND 9"},
		{"region in ('US', 'EU')", "region IN ('EU', 'US')"},
		{"amount is not null", "amount IS NOT NULL"},
	}
	for _, c := range cases {
		e, err := Compile(c.expr)
		if err != nil {
			t.Errorf("%q: %v", c.expr, err)
			continue
		}
		got, err := e.SQL()
		if err != nil {
			t.Errorf("%q: render %v", c.expr, err)
			continue
		}
		if got != c.want {
			t.Errorf("SQL(%q) = %q, want %q", c.expr, got, c.want)
		}
	}
}

// A single quote in a literal must be doubled for SQL, never interpolated
// raw — this is the injection boundary.
func TestSQLLiteralsEscapeQuotes(t *testing.T) {
	e, err := Compile("region = 'o''brien'")
	if err != nil {
		t.Fatal(err)
	}
	got, err := e.SQL()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(got, "'o''brien'") {
		t.Errorf("quote escaping lost: %s", got)
	}
}

// An identifier that could close itself and inject SQL is refused.
func TestUnsafeIdentifiersAreRefused(t *testing.T) {
	e, err := Compile("id = 1")
	if err != nil {
		t.Fatal(err)
	}
	// Hand-build a tree with an unsafe column to test the renderer directly.
	n, nerr := e.Root()
	if nerr != nil {
		t.Fatal(nerr)
	}
	bad := &CompareNode{Column: "x; DROP TABLE t--", Op: "=", Lit: "1"}
	_ = n
	_ = bad
	// The renderer refuses via renderIdent; exercise through a compiled
	// filter whose column fails the safe-ident check by construction:
	if _, err := renderIdent("x; DROP TABLE t--"); err == nil {
		t.Error("an unsafe identifier rendered without refusal")
	}
}
