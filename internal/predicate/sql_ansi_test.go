package predicate

import (
	"errors"
	"strings"
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
)

func mustFailWith(t *testing.T, code, expr string, names []string, row ...frame.Value) *EvalError {
	t.Helper()
	_, err := evalOn(t, expr, names, row...)
	var ee *EvalError
	if !errors.As(err, &ee) || ee.Code != code {
		t.Fatalf("%q: want a typed %s, got %v", expr, code, err)
	}
	if ee.Expr != strings.TrimSpace(expr) {
		t.Errorf("%q: error does not carry the expression: %v", expr, err)
	}
	return ee
}

func TestAnsiArithmeticErrors(t *testing.T) {
	cols := []string{"a", "z", "f", "d"}
	row := []frame.Value{frame.Int(7), frame.Int(0), frame.Float(0), frame.Decimal(150, 2)}
	for _, e := range []string{"a / z > 0", "a % z > 0", "f / z > 0", "a / f > 0", "d / z > 0", "d % z > 0", "a / 0 > 0", "1.5 % 0 = 0"} {
		mustFailWith(t, "DIVIDE_BY_ZERO", e, cols, row...)
	}
	big := []frame.Value{frame.Int(9223372036854775807), frame.Int(2), frame.Float(0), frame.Decimal(0, 2)}
	for _, e := range []string{"a * z > 0", "a + z > 0", "-a - z < 0", "a * -2 < 0"} {
		mustFailWith(t, "ARITHMETIC_OVERFLOW", e, cols, big...)
	}
	mustKeep(t, true, "a / z > 0.1", cols, frame.Int(7), frame.Int(7), frame.Float(0), frame.Decimal(0, 2)) // no zero, no error
	mustKeep(t, true, "a - z < 9223372036854775807", cols, frame.Int(-1), frame.Int(1), frame.Float(0), frame.Decimal(0, 2))
	// Null operands propagate before the divisor is judged.
	mustKeep(t, false, "a / z > 0", cols, frame.NullOf(frame.KindInt), frame.Int(0), frame.Float(0), frame.Decimal(0, 2))
}

func TestAnsiErrorsCarryTheRow(t *testing.T) {
	e, err := Compile("a / z > 1")
	if err != nil {
		t.Fatal(err)
	}
	f := frame.NewSized([]frame.Field{{Name: "a", Kind: frame.KindInt}, {Name: "z", Kind: frame.KindInt}}, 3)
	for _, r := range [][2]int64{{4, 1}, {4, 2}, {9, 0}} {
		f.Col(0).Append(frame.Int(r[0]))
		f.Col(1).Append(frame.Int(r[1]))
	}
	index := map[string]int{"a": 0, "z": 1}
	_, err = KeepRows(f, []*Expr{e}, index)
	var ee *EvalError
	if !errors.As(err, &ee) || ee.Code != "DIVIDE_BY_ZERO" || ee.Row != 2 || ee.Expr != "a / z > 1" {
		t.Fatalf("KeepRows must surface the typed error with the row, got %v", err)
	}
	if !strings.Contains(err.Error(), "(row 2)") || !strings.Contains(err.Error(), "`a / z > 1`") {
		t.Errorf("message lacks position or expression: %v", err)
	}
}

func TestRefusedAtCompile(t *testing.T) {
	for expr, want := range map[string]string{
		"s IN ('a1', 5)":                          "IN list members must share a type",
		"5 IN ('a')":                              "IN list members must share a type",
		"b IN (true, 1)":                          "IN list members must share a type",
		"NULL":                                    "FILTER_NOT_BOOLEAN",
		"1":                                       "FILTER_NOT_BOOLEAN",
		"'a'":                                     "FILTER_NOT_BOOLEAN",
		"CASE WHEN NULL THEN true END":            "FILTER_NOT_BOOLEAN",
		"CAST(i AS STRING)":                       "FILTER_NOT_BOOLEAN",
		"CAST(i AS VARCHAR) = '5'":                "STRING",
		"CAST(i AS TEXT) = '5'":                   "STRING",
		"CAST(i AS BOOL)":                         "BOOLEAN",
		"CAST(i AS DATETIME) > t":                 "TIMESTAMP",
		"CAST(i AS DOUBLE PRECISION) > 1":         "UNSUPPORTED_FILTER",
		"CAST(i AS VARCHAR(-5)) = '5'":            "UNSUPPORTED_FILTER",
		"CAST(i AS CHAR) = '5'":                   "needs a length",
		"CAST(i AS VARCHAR(5,2)) = '5'":           "one non-negative INT",
		"CAST(i AS VARCHAR(99999999999)) = '5'":   "one non-negative INT",
		"CAST(i AS DECIMAL(40,2)) > 1":            "UNSUPPORTED_FILTER",
		"CAST(i AS DECIMAL(5,6)) > 1":             "UNSUPPORTED_FILTER",
		"CAST(i AS BINARY) = i":                   "not a type Spark accepts",
		"s LIKE 'a\\\\b'":                         "ESC_IN_THE_MIDDLE",
		"s LIKE 'a\\\\'":                          "ESC_AT_THE_END",
		"s RLIKE '('":                             "INVALID_PARAMETER_VALUE",
		"s RLIKE '(?P<n>a)'":                      "INVALID_PARAMETER_VALUE",
		"s RLIKE '(?m)^a'":                        "inline flag (?m)",
		"s RLIKE 'a**'":                           "dangling meta character",
		"s RLIKE '\\\\p{IsLatin}'":                "only the general categories",
		"s RLIKE 'a&&b[a&&b]'":                    "intersection",
		"a <=> b = c":                             "ambiguous",
		"s LIKE x ESCAPE 'ab'":                    "single character",
		"s LIKE x ESCAPE y":                       "ESCAPE is supported as",
		"i IN (SELECT 1)":                         "semi join",
		"NOT EXISTS (SELECT 1)":                   "anti join",
		"a IS DISTINCT FROM b LIKE 'x'":           "ambiguous",
		"a IS DISTINCT FROM b IS DISTINCT FROM c": "ambiguous",
		"s LIKE 'a!b' ESCAPE '!'":                 "ESC_IN_THE_MIDDLE",
		"s LIKE 'a!' ESCAPE '!'":                  "ESC_AT_THE_END",
		"(a IS DISTINCT FROM b) = true":           "conditions",
		"__artio_distinct(a, b)":                  "reserved",
		"upper(a IS DISTINCT FROM b) = 'x'":       "conditions",
	} {
		_, err := Compile(expr)
		if err == nil || !strings.Contains(err.Error(), want) || !typedRefusal.MatchString(err.Error()) {
			t.Errorf("%q: want a typed refusal mentioning %q, got %v", expr, want, err)
		}
	}
	// NULL as an operand is boolean in Spark and stays allowed; so is a boolean column alone.
	for _, ok := range []string{"i > 0 AND NULL", "NOT NULL", "b", "b AND NULL", "CAST(i AS BOOLEAN)"} {
		if _, err := Compile(ok); err != nil {
			t.Errorf("%q should compile: %v", ok, err)
		}
	}
}

func TestCastIsAnsi(t *testing.T) {
	cols := []string{"s", "i", "f", "d"}
	row := func(s string) []frame.Value {
		return []frame.Value{frame.Str(s), frame.Int(300), frame.Float(2.7), frame.Decimal(12345, 2)}
	}
	mustKeep(t, true, "CAST(s AS INT) = 7", cols, row(" 7 ")...)
	mustFailWith(t, "CAST_INVALID_INPUT", "CAST(s AS INT) = 7", cols, row("2.7")...)
	mustFailWith(t, "CAST_INVALID_INPUT", "CAST(s AS DOUBLE) > 1", cols, row("x")...)
	mustFailWith(t, "CAST_INVALID_INPUT", "CAST(s AS BOOLEAN)", cols, row("x")...)
	mustFailWith(t, "CAST_INVALID_INPUT", "CAST(s AS DATE) > '2020-01-01'", cols, row("nope")...)
	mustFailWith(t, "CAST_OVERFLOW", "CAST(i AS TINYINT) > 0", cols, row("1")...)
	mustFailWith(t, "CAST_OVERFLOW", "CAST(i AS SMALLINT) > 0 AND CAST(i * 1000 AS SMALLINT) > 0", cols, row("1")...)
	mustKeep(t, true, "CAST(i AS SMALLINT) = 300", cols, row("1")...)
	mustKeep(t, true, "CAST(f AS INT) = 2", cols, row("1")...)
	mustKeep(t, true, "CAST(d AS BIGINT) = 123", cols, row("1")...)
	mustFailWith(t, "CAST_OVERFLOW", "CAST(f * 1e30 AS BIGINT) > 0", cols, row("1")...)
	// DECIMAL(p,s): half-up rounding, precision checked.
	mustKeep(t, true, "CAST(d AS DECIMAL(10,1)) = 123.5", cols, row("1")...)
	mustKeep(t, true, "CAST(f AS DECIMAL(10,0)) = 3", cols, row("1")...)
	mustKeep(t, true, "CAST('1.005' AS DECIMAL(10,2)) = 1.01", cols, row("1")...)
	mustKeep(t, true, "CAST('-1.005' AS DECIMAL(10,2)) = -1.01", cols, row("1")...)
	mustKeep(t, true, "CAST(i AS DECIMAL(5,2)) = 300", cols, row("1")...)
	mustFailWith(t, "NUMERIC_VALUE_OUT_OF_RANGE", "CAST(i AS DECIMAL(4,2)) > 0", cols, row("1")...)
	mustFailWith(t, "NUMERIC_VALUE_OUT_OF_RANGE", "CAST(d AS DECIMAL(3,2)) > 0", cols, row("1")...)
	mustKeep(t, true, "CAST(i AS DECIMAL) = 300", cols, row("1")...) // bare DECIMAL is (10,0)
	mustKeep(t, false, "CAST(NULL AS INT) > 0", cols, row("1")...)
}

func TestNullSafeComparison(t *testing.T) {
	cols := []string{"a", "b"}
	n, v := frame.NullOf(frame.KindInt), frame.Int
	for _, c := range []struct {
		a, b           frame.Value
		same, distinct bool
	}{
		{v(1), v(1), true, false}, {v(1), v(2), false, true}, {n, n, true, false}, {n, v(1), false, true}, {v(1), n, false, true},
	} {
		mustKeep(t, c.same, "a IS NOT DISTINCT FROM b", cols, c.a, c.b)
		mustKeep(t, c.same, "a <=> b", cols, c.a, c.b)
		mustKeep(t, c.distinct, "a IS DISTINCT FROM b", cols, c.a, c.b)
		mustKeep(t, c.distinct, "NOT (a <=> b)", cols, c.a, c.b)
		mustKeep(t, c.distinct, "NOT a IS NOT DISTINCT FROM b", cols, c.a, c.b)
		mustKeep(t, c.distinct, "a IS DISTINCT FROM b AND true", cols, c.a, c.b)
	}
	mustKeep(t, true, "a + 1 IS DISTINCT FROM b * 2", cols, v(1), v(3))
	mustKeep(t, true, "a IS NOT DISTINCT FROM 5 OR b IS NOT DISTINCT FROM NULL", cols, v(0), n)
	// The operator words inside a literal or a comment are text, not operators.
	mustKeep(t, true, "CAST(a AS STRING) = 'x IS DISTINCT FROM y' OR a IS NULL", cols, n, v(1))
	mustKeep(t, true, "a = 1 /* IS DISTINCT FROM */ AND b = 2 -- RLIKE\n", cols, v(1), v(2))
	// Never UNKNOWN, so NOT works on the result and a mixed-type pair is just different.
	mustKeep(t, true, "a IS DISTINCT FROM 'abc'", cols, v(1), v(2))
	// Not a FilterNode: it stays in the engine.
	e, _ := Compile("a IS DISTINCT FROM b")
	if len(e.Conjuncts()) != 0 {
		t.Error("IS DISTINCT FROM must not be offered to a source")
	}
	if _, err := e.Root(); err == nil {
		t.Error("IS DISTINCT FROM must have no pushdown root")
	}
}

func TestLikeEscapeClause(t *testing.T) {
	cols := []string{"s"}
	mustKeep(t, true, "s LIKE 'x!_1' ESCAPE '!'", cols, frame.Str("x_1"))
	mustKeep(t, false, "s LIKE 'x!_1' ESCAPE '!'", cols, frame.Str("xy1"))
	mustKeep(t, true, "s LIKE 'x!!%' ESCAPE '!'", cols, frame.Str("x!yz"))
	mustKeep(t, true, "s NOT LIKE 'x!%' ESCAPE '!'", cols, frame.Str("xy"))
	mustKeep(t, true, "s LIKE 'it''s_' ESCAPE '#'", cols, frame.Str("it's!"))
	mustKeep(t, true, "s ILIKE 'X#_%' ESCAPE '#'", cols, frame.Str("x_ab"))
	// A backslash is an ordinary character when another escape is declared.
	mustKeep(t, true, "s LIKE 'a_b' ESCAPE '#'", cols, frame.Str("a\\b"))
	mustKeep(t, true, "s LIKE 'x\\\\_1' ESCAPE '\\\\'", cols, frame.Str("x_1"))
}

func TestLikePatternFromAColumn(t *testing.T) {
	cols := []string{"s", "p"}
	mustKeep(t, true, "s LIKE p", cols, frame.Str("abc"), frame.Str("a%"))
	mustKeep(t, false, "s LIKE p", cols, frame.Str("abc"), frame.Str("b%"))
	mustKeep(t, true, "s NOT LIKE p", cols, frame.Str("abc"), frame.Str("b%"))
	mustKeep(t, false, "s LIKE p", cols, frame.Str("abc"), frame.NullOf(frame.KindString))
	mustKeep(t, false, "s NOT LIKE p", cols, frame.Str("abc"), frame.NullOf(frame.KindString))
	if _, err := evalOn(t, "s LIKE p", cols, frame.Str("abc"), frame.Str("a\\b")); err == nil || !strings.Contains(err.Error(), "ESC_IN_THE_MIDDLE") {
		t.Errorf("a per-row pattern with a bad escape must raise, got %v", err)
	}
	e, _ := Compile("s LIKE p")
	if len(e.Conjuncts()) != 0 {
		t.Error("a LIKE with a column pattern must not be pushed down")
	}
	// Select declines the dynamic shape; KeepRows still answers through the row path.
	f := frame.NewSized([]frame.Field{{Name: "s", Kind: frame.KindString}, {Name: "p", Kind: frame.KindString}}, 2)
	f.Col(0).Append(frame.Str("abc"))
	f.Col(1).Append(frame.Str("a%"))
	f.Col(0).Append(frame.Str("abc"))
	f.Col(1).Append(frame.Str("z%"))
	out, err := KeepRows(f, []*Expr{e}, map[string]int{"s": 0, "p": 1})
	if err != nil || out.NumRows() != 1 {
		t.Fatalf("KeepRows: %v rows=%d", err, out.NumRows())
	}
}

func TestRlike(t *testing.T) {
	cols := []string{"s", "p"}
	mustKeep(t, true, "s RLIKE 'b.'", cols, frame.Str("abc"), frame.Str(""))
	mustKeep(t, false, "s RLIKE '^b'", cols, frame.Str("abc"), frame.Str(""))
	mustKeep(t, true, "s REGEXP '^a[a-c]+$'", cols, frame.Str("abc"), frame.Str(""))
	mustKeep(t, true, "s NOT RLIKE 'z'", cols, frame.Str("abc"), frame.Str(""))
	mustKeep(t, true, "s NOT REGEXP 'z' AND s RLIKE 'c$'", cols, frame.Str("abc"), frame.Str(""))
	mustKeep(t, true, "s RLIKE p", cols, frame.Str("abc"), frame.Str("c$"))
	mustKeep(t, false, "s RLIKE p", cols, frame.Str("abc"), frame.NullOf(frame.KindString))
	mustKeep(t, false, "s NOT RLIKE 'z'", cols, frame.NullOf(frame.KindString), frame.Str(""))
	mustKeep(t, true, "s RLIKE '(?<n>a)b'", cols, frame.Str("abc"), frame.Str(""))
	mustKeep(t, true, "s RLIKE 'x.*' OR s RLIKE 'b'", cols, frame.Str("abc"), frame.Str(""))
	if _, err := evalOn(t, "s RLIKE p", cols, frame.Str("abc"), frame.Str("(")); err == nil || !strings.Contains(err.Error(), "INVALID_PARAMETER_VALUE") {
		t.Errorf("a per-row pattern RE2 cannot compile must raise, got %v", err)
	}
	e, _ := Compile("s RLIKE 'a'")
	if len(e.Conjuncts()) != 0 {
		t.Error("RLIKE must not be offered to a source")
	}
}
