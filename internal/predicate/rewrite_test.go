package predicate

import (
	"errors"
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// The readings of a backslash in a string literal, each taken from Spark 4.2
// (SELECT length(...), hex(...) on the literal) rather than from its source.
func TestSparkStringLiteralDecoding(t *testing.T) {
	for in, want := range map[string]string{
		`x\y`:          "xy",   // a backslash before an ordinary character is dropped
		`x\%y`:         `x\%y`, // \% and \_ keep the backslash for LIKE's escape
		`x\_y`:         `x\_y`,
		`x\\y`:         `x\y`,
		`x\'y`:         "x'y",
		`x\"y`:         `x"y`,
		`x''y`:         "x'y",
		`x\101y`:       "xAy", // three octal digits, first 0 or 1
		`x\000y`:       "x\x00y",
		`\177`:         "\x7f",
		`\100`:         "@",
		`\077`:         "?",
		`\200`:         "200", // first digit above 1: not an octal escape
		`\377`:         "377",
		`\378`:         "378",
		`x\1y`:         "x1y",
		`x\12y`:        "x12y",
		`\18`:          "18",
		`\0`:           "\x00",
		`a\0b`:         "a\x00b",
		`\08a`:         "\x008a",
		`x\u0041y`:     "xAy",
		`x\u00e9y`:     "x\u00e9y",
		`x\U00000041y`: "xAy",
		`\U0001F600`:   "\U0001F600",
		`x\uZZZZy`:     "xuZZZZy", // not four hex digits: the backslash is dropped
		`x\u00y`:       "xu00y",
		`\u00e`:        "u00e",
		`\U0000004`:    "U0000004",
		`x\by`:         "x\by",
		`\n\r\t`:       "\n\r\t",
		`\Z`:           "\x1a",
		`x\x41y`:       "xx41y", // \x, \a, \e, \f, \v are not escapes in Spark
		`x\ay`:         "xay",
		`x\fy`:         "xfy",
		`x\vy`:         "xvy",
		`x\ey`:         "xey",
	} {
		got, err := decodeSparkString(in)
		if err != nil || got != want {
			t.Errorf("%q: got %q, %v; want %q", in, got, err, want)
		}
	}
	for _, bad := range []string{`\ud800`, `\U00110000`, `\UFFFFFFFF`} {
		if _, err := decodeSparkString(bad); err == nil {
			t.Errorf("%q should be refused", bad)
		}
	}
}

func TestStringLiteralsThroughCompile(t *testing.T) {
	cols := []string{"s"}
	mustKeep(t, true, `s LIKE 'x\y%'`, cols, frame.Str("xy1"))   // the pattern is xy%
	mustKeep(t, false, `s LIKE 'x\y%'`, cols, frame.Str(`x\y1`)) // not a literal backslash
	mustKeep(t, true, `s = 'x\\y1'`, cols, frame.Str(`x\y1`))
	mustKeep(t, true, `s LIKE 'x\\\\y%'`, cols, frame.Str(`x\y1`)) // LIKE's escaped backslash
	mustKeep(t, true, `s LIKE 'x\\y%' ESCAPE '!'`, cols, frame.Str(`x\y1`))
	mustKeep(t, true, `s = 'a\u0663'`, cols, frame.Str("a\u0663"))
	mustKeep(t, true, `s = 'a\nb'`, cols, frame.Str("a\nb"))
	mustKeep(t, true, `s = 'it\'s'`, cols, frame.Str("it's"))
	mustKeep(t, true, `s = 'x\134y'`, cols, frame.Str(`x\y`))
	for _, bad := range []string{`s LIKE 'x\\y'`, `s LIKE 'x\\'`} {
		if _, err := Compile(bad); err == nil {
			t.Errorf("%s: the decoded pattern x\\y / x\\ is an invalid LIKE escape in Spark; want a refusal", bad)
		}
	}
}

func TestRewriteGrouping(t *testing.T) {
	for in, want := range map[string]string{
		"i = a IS DISTINCT FROM b":                         "__artio_distinct(i = a, b)",
		"i = a IS NOT DISTINCT FROM b":                     "__artio_not_distinct(i = a, b)",
		"b IS DISTINCT FROM i = a":                         "__artio_distinct(b, i = a)",
		"NOT i = a IS DISTINCT FROM b":                     "NOT __artio_distinct(i = a, b)",
		"a + 1 < c IS DISTINCT FROM b":                     "__artio_distinct(a + 1 < c, b)",
		"x BETWEEN 1 AND 2 AND a IS DISTINCT FROM c":       "x BETWEEN 1 AND 2 AND __artio_distinct(a, c)",
		"a IS DISTINCT FROM c AND x BETWEEN 1 AND 2":       "__artio_distinct(a, c) AND x BETWEEN 1 AND 2",
		"p OR i = a IS DISTINCT FROM b OR q":               "p OR __artio_distinct(i = a, b) OR q",
		"i = a <=> b":                                      "__artio_not_distinct(i = a, b)",
		"a <=> c <=> b":                                    "__artio_not_distinct(__artio_not_distinct(a, c), b)",
		"a <=> c IS NOT DISTINCT FROM b":                   "__artio_not_distinct(__artio_not_distinct(a, c), b)",
		"CASE WHEN i = a IS DISTINCT FROM b THEN 1 END":    "CASE WHEN __artio_distinct(i = a, b) THEN 1 END",
		"coalesce(i = a IS DISTINCT FROM b, true)":         "coalesce(__artio_distinct(i = a, b), true)",
		"s3 LIKE s ESCAPE '!'":                             "__artio_like(s3, s, '!')",
		"x = 1 AND s3 NOT ILIKE concat(s, '%') ESCAPE '#'": "x = 1 AND __artio_not_ilike(s3, concat(s, '%'), '#')",
		"s RLIKE 'a' = true":                               "__artio_rlike(s, 'a' = true)",
	} {
		got, err := rewriteSQL(in)
		if err != nil || got != want {
			t.Errorf("%s:\n got %q, %v\nwant %q", in, got, err, want)
		}
	}
	for _, bad := range []string{
		"a IS DISTINCT FROM c IS DISTINCT FROM i", "a <=> c = b", "a IS DISTINCT FROM b LIKE 'x'",
		"x BETWEEN a IS DISTINCT FROM b AND 5", "a IN (1) IS DISTINCT FROM b", "s LIKE a = b ESCAPE '!'",
	} {
		if _, err := rewriteSQL(bad); err == nil {
			t.Errorf("%s: want a refusal", bad)
		}
	}
}

// The grouping, proved on rows the other groupings would answer differently.
func TestDistinctGroupingOnRows(t *testing.T) {
	cols := []string{"i", "a", "b"}
	row := func(i, a int64, b bool) []frame.Value {
		return []frame.Value{frame.Int(i), frame.Int(a), frame.Bool(b)}
	}
	null := frame.NullOf(frame.KindInt)
	// (i = a) is TRUE: IS DISTINCT FROM true is false, from false is true
	mustKeep(t, false, "i = a IS DISTINCT FROM b", cols, row(1, 1, true)...)
	mustKeep(t, true, "i = a IS DISTINCT FROM b", cols, row(1, 1, false)...)
	mustKeep(t, true, "i = a IS DISTINCT FROM b", cols, row(1, 2, true)...)
	// (i = a) is NULL when either is NULL: NULL is distinct from true, not from NULL
	mustKeep(t, true, "i = a IS DISTINCT FROM b", cols, null, frame.Int(1), frame.Bool(true))
	mustKeep(t, false, "i = a IS DISTINCT FROM b", cols, null, frame.Int(1), frame.NullOf(frame.KindBool))
	mustKeep(t, true, "i = a IS NOT DISTINCT FROM b", cols, row(1, 2, false)...)
	// the right operand is the whole comparison
	mustKeep(t, true, "b IS DISTINCT FROM i = a", cols, row(1, 1, false)...)
	mustKeep(t, false, "b IS DISTINCT FROM i = a", cols, row(1, 1, true)...)
	// IS binds tighter than NOT and AND
	mustKeep(t, true, "NOT i = a IS DISTINCT FROM b", cols, row(1, 1, true)...)
	mustKeep(t, false, "NOT i = a IS DISTINCT FROM b", cols, row(1, 1, false)...)
	// BETWEEN's AND is not a boundary of the neighbouring predicate
	mustKeep(t, true, "i BETWEEN 0 AND 5 AND a IS DISTINCT FROM 9", cols, row(1, 1, true)...)
	mustKeep(t, false, "i BETWEEN 0 AND 5 AND a IS DISTINCT FROM 1", cols, row(1, 1, true)...)
	mustKeep(t, false, "i BETWEEN 3 AND 5 AND a IS DISTINCT FROM 9", cols, row(1, 1, true)...)
	// <=> chains left to right
	mustKeep(t, true, "i = a <=> b", cols, row(1, 1, true)...)
	mustKeep(t, true, "a <=> i <=> b", cols, row(1, 1, true)...)
	// a boolean against a number is Spark's DATATYPE_MISMATCH
	e, err := Compile("b IS DISTINCT FROM i")
	if err != nil {
		t.Fatal(err)
	}
	_, err = e.Eval(row(1, 1, true), map[string]int{"i": 0, "a": 1, "b": 2})
	var ee *EvalError
	if !errors.As(err, &ee) || ee.Code != "DATATYPE_MISMATCH" {
		t.Errorf("want a typed DATATYPE_MISMATCH, got %v", err)
	}
}

func TestLikeEscapeWithAPerRowPattern(t *testing.T) {
	cols := []string{"s", "p"}
	mustKeep(t, true, "s LIKE p ESCAPE '!'", cols, frame.Str("x_1"), frame.Str("x!_%"))
	mustKeep(t, false, "s LIKE p ESCAPE '!'", cols, frame.Str("xy1"), frame.Str("x!_%"))
	mustKeep(t, true, "s NOT LIKE p ESCAPE '!'", cols, frame.Str("xy1"), frame.Str("x!_%"))
	mustKeep(t, true, "s LIKE p ESCAPE '!'", cols, frame.Str("x!1"), frame.Str("x!!1"))
	mustKeep(t, true, "s ILIKE p ESCAPE '!'", cols, frame.Str("X_1"), frame.Str("x!_%"))
	mustKeep(t, true, `s LIKE p ESCAPE '\\'`, cols, frame.Str("x_1"), frame.Str(`x\_%`))
	mustKeep(t, true, "s LIKE p ESCAPE '!' AND s LIKE 'x%'", cols, frame.Str("x_1"), frame.Str("x!_%"))
	for _, c := range []struct{ pat, code string }{{"x!y", "INVALID_FORMAT.ESC_IN_THE_MIDDLE"}, {"x!", "INVALID_FORMAT.ESC_AT_THE_END"}} {
		e, err := Compile("s LIKE p ESCAPE '!'")
		if err != nil {
			t.Fatal(err)
		}
		_, err = e.Eval([]frame.Value{frame.Str("xy"), frame.Str(c.pat)}, map[string]int{"s": 0, "p": 1})
		var ee *EvalError
		if !errors.As(err, &ee) || ee.Code != c.code {
			t.Errorf("%s: want a typed %s, got %v", c.pat, c.code, err)
		}
	}
	e, _ := Compile("s LIKE p ESCAPE '!'")
	if _, ok := e.Root(); ok == nil {
		t.Errorf("a per-row pattern must not be a pushdown node")
	}
}

func TestSubqueryRefusalNamesTheJoin(t *testing.T) {
	for _, expr := range []string{"i IN (SELECT 1)", "i NOT IN (SELECT 1)", "EXISTS (SELECT 1)", "NOT EXISTS (SELECT 1)", "i > ANY (SELECT 1)", "i = (SELECT 1)", "b AND EXISTS (SELECT 1)"} {
		_, err := Compile(expr)
		if err == nil || !errors.Is(err, errSubquery) {
			t.Errorf("%s: want the subquery refusal, got %v", expr, err)
		}
	}
	for _, want := range []string{"semi join", "anti join", "on the block", "UNSUPPORTED_FILTER"} {
		if !contains(errSubquery.Error(), want) {
			t.Errorf("the refusal should say %q: %v", want, errSubquery)
		}
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
