package predicate

import (
	"github.com/xogtatech/artio-etl/internal/decimal"

	"strings"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/frame"
)

func evalOn(t *testing.T, expr string, names []string, row ...frame.Value) (bool, error) {
	t.Helper()
	e, err := Compile(expr)
	if err != nil {
		t.Fatalf("%q: %v", expr, err)
	}
	index := map[string]int{}
	for i, n := range names {
		index[n] = i
	}
	return e.Eval(row, index)
}

func mustKeep(t *testing.T, want bool, expr string, names []string, row ...frame.Value) {
	t.Helper()
	got, err := evalOn(t, expr, names, row...)
	if err != nil {
		t.Fatalf("%q: %v", expr, err)
	}
	if got != want {
		t.Errorf("%q over %v: kept=%v, want %v", expr, row, got, want)
	}
}

// A decimal compares exactly: two figures a double cannot tell apart are two
// figures here, and a decimal column against a numeric literal is a number
// comparison, not a refusal.
func TestDecimalColumnComparesExactlyToNumericLiterals(t *testing.T) {
	cols := []string{"price"}
	big := frame.Decimal(999999999999999999, 0) // 18 digits: not representable as a double
	mustKeep(t, true, "price > 999999999999999998", cols, big)
	mustKeep(t, false, "price = 999999999999999998", cols, big)
	mustKeep(t, true, "price <> 999999999999999998", cols, big)

	m := frame.Decimal(1050, 2) // 10.50
	mustKeep(t, true, "price > 10", cols, m)
	mustKeep(t, true, "price = 10.5", cols, m)
	mustKeep(t, true, "price = 10.50", cols, m)
	mustKeep(t, true, "price = 10.500", cols, m) // more places than the column has
	mustKeep(t, false, "price = 10.501", cols, m)
	mustKeep(t, true, "price < 10.501", cols, m)
	mustKeep(t, true, "price > 10.499", cols, m)
	mustKeep(t, true, "price BETWEEN 10 AND 11", cols, m)
	mustKeep(t, true, "price IN (10.5, 3)", cols, m)
	mustKeep(t, true, "price > -1", cols, frame.Decimal(-50, 2) /* -0.50 */)
	mustKeep(t, true, "price < -0.4", cols, frame.Decimal(-50, 2))
	mustKeep(t, true, "price > 1e1", cols, m) // an exponent makes the literal a double
}

func TestNegativeAndSignedLiterals(t *testing.T) {
	cols := []string{"i", "f"}
	mustKeep(t, true, "i <= -5", cols, frame.Int(-7), frame.Float(0))
	mustKeep(t, false, "i <= -5", cols, frame.Int(-3), frame.Float(0))
	mustKeep(t, true, "-5 < i", cols, frame.Int(-3), frame.Float(0))
	mustKeep(t, true, "f > -2.5", cols, frame.Int(0), frame.Float(-2))
	mustKeep(t, true, "i >= +3", cols, frame.Int(3), frame.Float(0))
	mustKeep(t, true, "- -3 = 3", cols, frame.Int(0), frame.Float(0))
	mustKeep(t, true, "-i > 3", cols, frame.Int(-4), frame.Float(0))
	mustKeep(t, true, "i BETWEEN -10 AND -1", cols, frame.Int(-4), frame.Float(0))
	mustKeep(t, true, "i IN (-4, 9)", cols, frame.Int(-4), frame.Float(0))
}

// x = NULL is UNKNOWN, and so is everything built from it — never true, and
// not true under NOT either.
func TestComparisonWithNullLiteralIsUnknown(t *testing.T) {
	cols := []string{"x"}
	for _, row := range []frame.Value{frame.Int(1), frame.NullOf(frame.KindInt)} {
		for _, expr := range []string{"x = NULL", "x <> NULL", "x != NULL", "x > NULL", "NOT (x = NULL)",
			"NOT (x <> NULL)", "NULL = NULL", "NULL <> NULL", "x IN (NULL)", "x NOT IN (NULL)", "NOT NULL", "x > 0 AND NULL"} {
			mustKeep(t, false, expr, cols, row)
		}
	}
	mustKeep(t, true, "x = NULL OR x IS NULL", cols, frame.NullOf(frame.KindInt))
	mustKeep(t, true, "x = NULL OR x = 1", cols, frame.Int(1))
	mustKeep(t, false, "x = NULL AND x = 1", cols, frame.Int(1))
	// NOT IN with a NULL in the list never keeps a row that is not listed.
	mustKeep(t, false, "x NOT IN (2, NULL)", cols, frame.Int(1))
	mustKeep(t, false, "x NOT IN (1, NULL)", cols, frame.Int(1))
	mustKeep(t, true, "x IN (1, NULL)", cols, frame.Int(1))
}

func TestBooleanLiteralsAndStrings(t *testing.T) {
	cols := []string{"b", "n"}
	tr, fa, nu := frame.Bool(true), frame.Bool(false), frame.NullOf(frame.KindBool)
	n := frame.Int(0)
	mustKeep(t, true, "b", cols, tr, n)
	mustKeep(t, false, "b", cols, fa, n)
	mustKeep(t, false, "b", cols, nu, n)
	mustKeep(t, true, "NOT b", cols, fa, n)
	mustKeep(t, false, "NOT b", cols, nu, n) // NOT UNKNOWN is UNKNOWN
	mustKeep(t, true, "b = true", cols, tr, n)
	mustKeep(t, true, "b = TRUE AND NOT (b = false)", cols, tr, n)
	mustKeep(t, true, "b = 'true'", cols, tr, n)
	mustKeep(t, true, "b = 'TRUE'", cols, tr, n)
	mustKeep(t, true, "b = 'yes'", cols, tr, n)
	mustKeep(t, false, "b = 'maybe'", cols, tr, n) // not a boolean: UNKNOWN
	mustKeep(t, false, "NOT (b = 'maybe')", cols, tr, n)
	mustKeep(t, true, "TRUE", cols, tr, n)
	mustKeep(t, false, "FALSE", cols, tr, n)
	if _, err := evalOn(t, "n", cols, tr, frame.Int(5)); err == nil {
		t.Error("an integer column standing as a condition must say it is not one")
	}
}

// A temporal column compares as an instant, not as the text it renders to.
func TestTemporalAgainstISOLiterals(t *testing.T) {
	cols := []string{"t", "dt"}
	noon := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	ts := frame.Time(noon)
	dt := frame.Date(time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC))
	mustKeep(t, true, "t > '2026-05-01'", cols, ts, dt)
	mustKeep(t, true, "t = '2026-05-01 12:00:00'", cols, ts, dt)
	mustKeep(t, true, "t = '2026-05-01T12:00:00'", cols, ts, dt)
	mustKeep(t, true, "t = '2026-05-01T12:00:00Z'", cols, ts, dt)
	mustKeep(t, true, "t = '2026-05-01 12:00:00.000'", cols, ts, dt)
	mustKeep(t, true, "t = '2026-05-01T14:00:00+02:00'", cols, ts, dt) // the same instant
	mustKeep(t, false, "t > '2026-05-01T14:00:00+02:00'", cols, ts, dt)
	mustKeep(t, true, "t >= '2026-05-01 12:00:00' AND t < '2026-05-01 12:00:01'", cols, ts, dt)
	mustKeep(t, true, "dt = '2026-05-01'", cols, ts, dt)
	mustKeep(t, true, "dt = '2026-05-01 17:30:00'", cols, ts, dt) // a date drops the time of day
	mustKeep(t, true, "dt < '2026-05-02'", cols, ts, dt)
	mustKeep(t, true, "t > dt", cols, ts, dt)
	mustKeep(t, true, "dt BETWEEN '2026-04-30' AND '2026-05-01'", cols, ts, dt)
	mustKeep(t, true, "dt IN ('2026-05-01', '2026-06-01')", cols, ts, dt)
	// Text that is not a time is UNKNOWN, so it does not survive NOT either.
	mustKeep(t, false, "t > 'last tuesday'", cols, ts, dt)
	mustKeep(t, false, "NOT (t > 'last tuesday')", cols, ts, dt)
	// A rendering-order trap: '2026-5-1' sorts after '2026-05-01' as text.
	mustKeep(t, false, "t < '2026-05-01 9:00:00'", cols, ts, dt)
}

func TestColumnToColumnAndArithmetic(t *testing.T) {
	cols := []string{"a", "b", "d", "e", "f"}
	row := []frame.Value{frame.Int(7), frame.Int(5), frame.Decimal(1234, 2), frame.Decimal(66, 2), frame.Float(2.5)}
	mustKeep(t, true, "a > b", cols, row...)
	mustKeep(t, false, "a = b", cols, row...)
	mustKeep(t, true, "d > e", cols, row...)
	mustKeep(t, true, "d > b", cols, row...) // 12.34 against an integer, exactly
	mustKeep(t, true, "f < a", cols, row...)
	mustKeep(t, true, "a + b >= 12", cols, row...)
	mustKeep(t, false, "a + b > 12", cols, row...)
	mustKeep(t, true, "a * 2 - b = 9", cols, row...)
	mustKeep(t, true, "(a + b) * 2 = 24", cols, row...)
	mustKeep(t, true, "a % 4 = 3", cols, row...)
	mustKeep(t, true, "-7 % 4 = -3", cols, row...) // the remainder takes the dividend's sign
	// Integer division is a double quotient, as in Spark.
	mustKeep(t, true, "a / b = 1.4", cols, row...)
	mustKeep(t, true, "a / 2 = 3.5", cols, row...)
	// A quotient by zero is an error, as in Spark's ANSI mode (see sql_ansi_test.go).
	// Decimals stay exact through + - *.
	mustKeep(t, true, "d + e = 13", cols, row...)     // 12.34 + 0.66
	mustKeep(t, true, "d - e = 11.68", cols, row...)  // exact, and equal at a different scale
	mustKeep(t, true, "d * e = 8.1444", cols, row...) // scales add
	mustKeep(t, true, "d * 2 = 24.68", cols, row...)
	mustKeep(t, true, "d + 0.01 = 12.35", cols, row...)
	mustKeep(t, true, "d / 2 = 6.17", cols, row...)
	mustKeep(t, true, "d / 100 < 0.1235 AND d / 100 > 0.1233", cols, row...)
	// With a double on either side the whole expression is a double.
	mustKeep(t, true, "f * 2 = 5", cols, row...)
	mustKeep(t, true, "d + f > 14.8", cols, row...)
	mustKeep(t, true, "'ab' || 'c' = 'abc'", cols, row...)
	// A string in arithmetic is read as a double; a non-number makes it null.
	mustKeep(t, true, "'3' + 4 = 7", cols, row...)
	mustKeep(t, false, "'x' + 4 = 7", cols, row...)
}

func TestDecimalArithmeticOverflowIsLoud(t *testing.T) {
	cols := []string{"d"}
	// Eighteen nines is no longer the edge: the sum is a 19-digit decimal.
	eighteen := frame.Decimal(999999999999999999, 0)
	mustKeep(t, true, "d + d = 1999999999999999998", cols, eighteen)
	// Thirty-eight is. Spark raises NUMERIC_VALUE_OUT_OF_RANGE under ANSI.
	nines, err := decimal.ParseWide(strings.Repeat("9", 38), 0)
	if err != nil {
		t.Fatal(err)
	}
	huge := frame.DecimalOf(nines, 0, 38)
	if _, err := evalOn(t, "d + d > 0", cols, huge); err == nil || !strings.Contains(err.Error(), "NUMERIC_VALUE_OUT_OF_RANGE") {
		t.Errorf("a sum past thirty-eight digits must say so, got %v", err)
	}
	// A big money total divided down still fits: the quotient gives up scale, not digits.
	mustKeep(t, true, "d / 100 > 9000000000000000", cols, eighteen)
	// decimal(38,0) / 100 is decimal(38,6) in Spark, and 36 integer digits
	// plus six places do not fit it: Spark raises, and so does this.
	if _, err := evalOn(t, "d / 100 > 0", cols, huge); err == nil || !strings.Contains(err.Error(), "Decimal(38, 6)") {
		t.Errorf("the quotient does not fit decimal(38,6), got %v", err)
	}
}

// Wide decimals through + - * / %, comparisons and casts, with the result
// types Spark gives them (answers pinned from Spark 4.2).
func TestWideDecimalArithmetic(t *testing.T) {
	wide := func(text string, p, s int32) frame.Value {
		u, err := decimal.ParseWide(text, s)
		if err != nil {
			t.Fatal(err)
		}
		return frame.DecimalOf(u, s, p)
	}
	cols := []string{"a", "b"}
	row := []frame.Value{wide("12345678901234567890.12", 38, 2), wide("98765432109876543210.98", 30, 2)}
	mustKeep(t, true, "a + b = 111111111011111111101.10", cols, row...)
	mustKeep(t, true, "b - a = 86419753208641975320.86", cols, row...)
	mustKeep(t, true, "a * 2 = 24691357802469135780.24", cols, row...)
	mustKeep(t, true, "a > 0", cols, row...)
	mustKeep(t, true, "a < b", cols, row...)
	mustKeep(t, true, "a = 12345678901234567890.120", cols, row...)
	mustKeep(t, true, "a % 7 = 1.12", cols, row...)
	mustKeep(t, true, "CAST(a AS DECIMAL(38,0)) = 12345678901234567890", cols, row...)
	mustKeep(t, true, "CAST(a AS BIGINT) = 0", cols, frame.Decimal(5, 1), frame.Decimal(0, 0))
	mustKeep(t, true, "CAST('123456789012345678901234567890' AS DECIMAL(30,0)) > 1", cols, row...)
	mustKeep(t, true, "a > 1234567890123456789012345678", []string{"x", "a"}, frame.Int(0),
		wide("1234567890123456789012345678.5", 38, 1))
	if _, err := evalOn(t, "CAST(a AS BIGINT) > 0", cols, row...); err == nil {
		t.Error("a 20-digit decimal does not fit a bigint")
	}
	// decimal(38,10) * decimal(38,10) is decimal(38,6) in Spark: the product
	// is rounded to six places.
	r := []frame.Value{wide("1.0000005", 38, 10), wide("1", 38, 10)}
	mustKeep(t, true, "a * b = 1.000001", cols, r...)
}

func TestCaseCastAndFunctionsInPredicates(t *testing.T) {
	cols := []string{"i", "s", "d", "x"}
	row := []frame.Value{frame.Int(4), frame.Str("12"), frame.Decimal(1234, 2), frame.NullOf(frame.KindInt)}
	mustKeep(t, true, "CASE WHEN i > 3 THEN 'big' ELSE 'small' END = 'big'", cols, row...)
	mustKeep(t, true, "CASE i WHEN 1 THEN 10 WHEN 4 THEN 40 ELSE 0 END = 40", cols, row...)
	mustKeep(t, false, "CASE WHEN i > 9 THEN 1 END = 1", cols, row...) // no ELSE: null
	mustKeep(t, true, "CASE WHEN x > 0 THEN 1 ELSE 2 END = 2", cols, row...)
	mustKeep(t, true, "CAST(s AS INT) > 11", cols, row...)
	mustKeep(t, true, "CAST(d AS DOUBLE) > 12.3", cols, row...)
	mustKeep(t, true, "CAST(i AS STRING) = '4'", cols, row...)
	mustKeep(t, true, "coalesce(x, i) = 4", cols, row...)
	mustKeep(t, true, "CAST(s AS DECIMAL(10,2)) = 12", cols, row...) // a parameterised decimal is honoured
	// VARCHAR(n) and CHAR(n) in a CAST are STRING in Spark: not truncated, not padded.
	mustKeep(t, true, "CAST(s AS VARCHAR(5)) = '12'", cols, row...)
	mustKeep(t, true, "CAST(s AS VARCHAR(1)) = '12'", cols, row...)
	mustKeep(t, true, "CAST(s AS CHAR(9)) = '12'", cols, row...)
	mustKeep(t, true, "CAST(i AS CHARACTER(1)) = '4'", cols, row...)
	if _, err := Compile("max(i) > 1"); err == nil || !strings.Contains(err.Error(), "UNSUPPORTED_FILTER") {
		t.Errorf("an aggregate must be refused as unsupported, got %v", err)
	}
}

func TestLikeEscapeAndFold(t *testing.T) {
	cols := []string{"s"}
	mustKeep(t, true, `s LIKE 'x\\_1'`, cols, frame.Str("x_1"))
	mustKeep(t, false, `s LIKE 'x\\_1'`, cols, frame.Str("xy1"))
	mustKeep(t, true, "s LIKE 'x_1'", cols, frame.Str("xy1"))
	mustKeep(t, false, "s LIKE 'A%'", cols, frame.Str("abc"))
	mustKeep(t, true, "s ILIKE 'A%'", cols, frame.Str("abc"))
	mustKeep(t, true, "s LIKE 'a%'", cols, frame.Str("a\nb"))
	mustKeep(t, false, "s NOT LIKE 'a%'", cols, frame.NullOf(frame.KindString))
	mustKeep(t, true, "s LIKE '5%'", cols, frame.Int(55)) // a number is read as its text
}

func TestStringAgainstNumber(t *testing.T) {
	cols := []string{"s"}
	mustKeep(t, true, "s = 5", cols, frame.Str("5.0"))
	mustKeep(t, true, "s > 5", cols, frame.Str("12"))
	mustKeep(t, false, "s > 5", cols, frame.Str("abc"))
	mustKeep(t, false, "NOT (s > 5)", cols, frame.Str("abc")) // UNKNOWN, not false
	// Between two strings the order is text, even when they look like numbers.
	mustKeep(t, true, "s > '5'", cols, frame.Str("abc"))
	mustKeep(t, false, "s > '5'", cols, frame.Str("12"))
	mustKeep(t, true, "s IN (5, 7)", cols, frame.Str("5")) // the string is read as the number, as = does
	mustKeep(t, false, "s IN (5, 7)", cols, frame.Str("6"))
}

func TestFilterNodesCarryLiteralTypes(t *testing.T) {
	e, err := Compile("a = '5' AND b = 5 AND c > 1.5 AND d IN (1, 2) AND e BETWEEN -1 AND 2 AND f = true AND g LIKE 'a\\\\_%'")
	if err != nil {
		t.Fatal(err)
	}
	parts := e.Conjuncts()
	if len(parts) != 7 {
		t.Fatalf("want 7 conjuncts, got %d", len(parts))
	}
	if c := parts[0].(*CompareNode); c.LitKind != LitString || c.IsNum {
		t.Errorf("'5' is a string literal: %+v", c)
	}
	if c := parts[1].(*CompareNode); c.LitKind != LitInt || !c.IsNum {
		t.Errorf("5 is an integer literal: %+v", c)
	}
	if c := parts[2].(*CompareNode); c.LitKind != LitDecimal {
		t.Errorf("1.5 is a decimal literal: %+v", c)
	}
	if n := parts[3].(*InNode); n.Values[0] != "1" || n.Kinds[0] != LitInt || n.Kinds[1] != LitInt {
		t.Errorf("IN list lost its literal types: %+v", n)
	}
	if b := parts[4].(*BetweenNode); b.Low != "-1" || b.LowKind != LitInt {
		t.Errorf("BETWEEN lost its literal types: %+v", b)
	}
	if c := parts[5].(*CompareNode); c.LitKind != LitBool {
		t.Errorf("true is a boolean literal: %+v", c)
	}
	if l := parts[6].(*LikeNode); !l.Escaped {
		t.Errorf("a backslash in the pattern must be flagged: %+v", l)
	}

	// Shapes with no translation are simply not in the list; the filter keeps them.
	e, err = Compile("a > 1 AND b + 1 > 2 AND c > d AND lower(s) = 'x'")
	if err != nil {
		t.Fatal(err)
	}
	if parts := e.Conjuncts(); len(parts) != 1 {
		t.Errorf("only a > 1 has a translatable shape, got %d parts", len(parts))
	}
	if _, err := e.Root(); err == nil {
		t.Error("a filter with untranslatable parts must not claim a Root")
	}
	if got := len(e.ConjunctExprs()); got != 4 {
		t.Errorf("ConjunctExprs should split into 4, got %d", got)
	}
}

// Rendering a node for another database keeps the type the literal was written
// with, and the text this package renders for itself reads back the same.
func TestRenderedLiteralsKeepTheirTypes(t *testing.T) {
	cases := map[string]string{
		"s = '5'":              "s = '5'",
		"n = 5":                "n = 5",
		"d > -1.5":             "d > -1.5",
		"b = TRUE":             "b = TRUE",
		"n IN (6, 5)":          "n IN (5, 6)",
		"n BETWEEN -2 AND '3'": "n BETWEEN -2 AND '3'",
		"s = 'it''s'":          "s = 'it''s'",
		"s LIKE 'a%'":          "s LIKE 'a%'",
		"5 < n":                "n > 5",
	}
	for in, want := range cases {
		e, err := Compile(in)
		if err != nil {
			t.Fatalf("%s: %v", in, err)
		}
		root, err := e.Root()
		if err != nil {
			t.Fatalf("%s: %v", in, err)
		}
		got, err := RenderNode(root)
		if err != nil {
			t.Fatalf("%s: %v", in, err)
		}
		if got != want {
			t.Errorf("%s rendered as %s, want %s", in, got, want)
		}
		if _, err := Compile(got); err != nil {
			t.Errorf("%s: rendered text %q does not compile: %v", in, got, err)
		}
	}
	// A backslash survives the round trip through this package's parser.
	e, _ := Compile(`s LIKE 'a\\_%'`)
	root, _ := e.Root()
	text, _ := RenderNode(root)
	again, err := Compile(text)
	if err != nil {
		t.Fatalf("%s: %v", text, err)
	}
	mustKeep(t, true, text, []string{"s"}, frame.Str("a_x"))
	mustKeep(t, false, text, []string{"s"}, frame.Str("abx"))
	_ = again
}

// Simplify must not call a filter unsatisfiable on the strength of literal
// spellings that a column type reads as one value.
func TestSimplifyDoesNotReadSpellingsAsDifferentValues(t *testing.T) {
	for _, text := range []string{
		"i = 1 AND i = 1.0",
		"t = '2026-05-01' AND t = '2026-05-01 00:00:00'",
		"b = 'true' AND b = true",
		"i = 1 AND i = '1'",
	} {
		e, err := Compile(text)
		if err != nil {
			t.Fatal(err)
		}
		root, err := e.Root()
		if err != nil {
			t.Fatal(err)
		}
		if _, tri := Simplify(root); tri == AlwaysFalse {
			t.Errorf("%s was reported unsatisfiable", text)
		}
	}
	for _, text := range []string{"i = 1 AND i = 2", "s = 'a' AND s = 'b'", "i > 5 AND i < 3"} {
		e, _ := Compile(text)
		root, _ := e.Root()
		if _, tri := Simplify(root); tri != AlwaysFalse {
			t.Errorf("%s should be unsatisfiable", text)
		}
	}
}
