package predicate

import (
	"encoding/json"
	"errors"
	"os"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/xogtatech/snook-etl/internal/frame"
)

// javaValidEngineRefuses are the patterns Spark (java.util.regex) answers and
// this engine deliberately refuses, each with a typed UNSUPPORTED_FILTER. The
// list is asserted exactly: a refusal that stops being needed, or a new one,
// is a decision to take here and to document in javaregex.go and the
// envelope's filter-expression boundary, not an accident.
var javaValidEngineRefuses = []string{
	"$*", "(?)a", "(?<n>a)(b)\\2", "(?<n>a)\\1", "(?<n>a\\k<n>)", "(?=a)*", "(?U)\\w", "(?d)a.b", "(?i)(a)\\1",
	"(?i)\\p{Lower}", "(?i)\\p{Lu}", "(?i:\\p{Lu})", "(?m)^b", "(?m)a$", "(?u)(?i)é", "(?x) a b", "(a)(?<n>b)\\1",
	"(a)\\2", "(a\\1)", "[\\d-z]", "[\\ud83d]", "[\\w&&[^\\d]]", "[]a]", "[^]a]", "[a&&]", "[a-[b]]", "[a-c&&b]",
	"[a-c-e]", "[a-z&&[^aeiou]]", "\\01", "\\1(a)", "\\G", "\\N{LATIN SMALL LETTER A}", "\\R", "\\X", "\\b*", "\\cA",
	"\\h", "\\p{InGreek}", "\\p{IsAlphabetic}", "\\p{IsLatin}", "\\p{javaLowerCase}", "\\ud83d\\ude00", "\\v", "^*",
	"^[\\p{Lu}-z]", "{1}a",
}

// TestRLikeCorpusAgainstSpark replays testdata/rlike_corpus.json, the answers a
// live Spark gave (scripts/spark_rlike_corpus.py), over the Java regex corpus:
// lookaround, atomic groups and possessive quantifiers, POSIX-looking
// brackets, \p classes, backreferences, \b, inline flags, $ and . against
// every line terminator, and the patterns Java rejects.
func TestRLikeCorpusAgainstSpark(t *testing.T) {
	raw, err := os.ReadFile("testdata/rlike_corpus.json")
	if err != nil {
		t.Fatal(err)
	}
	var rows []struct {
		P, S  string
		Spark any
		Msg   string
	}
	if err := json.Unmarshal(raw, &rows); err != nil {
		t.Fatal(err)
	}
	if len(rows) < 300 {
		t.Fatalf("corpus has %d pairs", len(rows))
	}
	refusedValid := map[string]bool{}
	agree, rejected := 0, 0
	patterns := map[string]bool{}
	for _, r := range rows {
		patterns[r.P] = true
		re, cerr := rlikeRegexp(r.P)
		want, answered := r.Spark.(bool)
		switch {
		case answered && cerr == nil:
			got, err := re.match(r.S)
			if err != nil {
				t.Errorf("%q on %q: %v", r.P, r.S, err)
			} else if got != want {
				t.Errorf("%q on %q: Spark %v, engine %v", r.P, r.S, want, got)
			} else {
				agree++
			}
		case answered:
			refusedValid[r.P] = true
			if !strings.HasPrefix(cerr.Error(), "UNSUPPORTED_FILTER:") {
				t.Errorf("%q is valid Java; its refusal must be UNSUPPORTED_FILTER, got %v", r.P, cerr)
			}
		case cerr == nil:
			t.Errorf("%q: Spark rejects it (%s) but the engine accepts it", r.P, r.Msg)
		default:
			rejected++
			if !strings.HasPrefix(cerr.Error(), "INVALID_PARAMETER_VALUE:") && !strings.HasPrefix(cerr.Error(), "UNSUPPORTED_FILTER:") {
				t.Errorf("%q: refusal is not typed: %v", r.P, cerr)
			}
		}
	}
	var got []string
	for p := range refusedValid {
		got = append(got, p)
	}
	sort.Strings(got)
	want := append([]string(nil), javaValidEngineRefuses...)
	sort.Strings(want)
	if strings.Join(got, "\x00") != strings.Join(want, "\x00") {
		t.Errorf("valid Java the engine refuses changed:\n got %q\nwant %q", got, want)
	}
	if len(patterns) < 25 {
		t.Errorf("only %d distinct patterns", len(patterns))
	}
	t.Logf("%d pairs over %d patterns: %d agree with Spark, %d rejected by both, %d valid Java refused", len(rows), len(patterns), agree, rejected, len(refusedValid))
}

func rlikeRow(t *testing.T, expr string, subject string) (bool, error) {
	t.Helper()
	e, err := Compile(expr)
	if err != nil {
		t.Fatalf("%s: %v", expr, err)
	}
	return e.Eval([]frame.Value{frame.Str(subject)}, map[string]int{"s": 0})
}

func TestRLikeThroughSQL(t *testing.T) {
	for _, c := range []struct {
		expr, subject string
		want          bool
	}{
		{`s RLIKE 'a(?=1)'`, "a1", true},
		{`s RLIKE 'a(?=1)'`, "a2", false},
		{`s RLIKE '[[:alpha:]]'`, "xyz", false}, // the set : a l p h, as in Java
		{`s RLIKE '[[:alpha:]]'`, "a", true},
		{`s RLIKE '^abc$'`, "abc\n", true}, // Java: $ matches before a final terminator
		{`s RLIKE '^abc$'`, "abc\n\n", false},
		{`s RLIKE '^a.b$'`, "a\rb", false}, // Java: . excludes \r
		{`s RLIKE '\\d'`, "\u0663", false}, // Java: \d is ASCII
		{`s RLIKE '(?i)k'`, "\u212a", false},
		{`s NOT RLIKE '(?i)k'`, "\u212a", true},
		{`s RLIKE '(a)\\1'`, "aa", true},
		{`s REGEXP '^(?>a|ab)c'`, "abc", false},
	} {
		got, err := rlikeRow(t, c.expr, c.subject)
		if err != nil || got != c.want {
			t.Errorf("%s on %q: got %v, %v; want %v", c.expr, c.subject, got, err, c.want)
		}
	}
}

func TestRLikeRefusalsAreTyped(t *testing.T) {
	for pat, code := range map[string]string{
		"(":              "INVALID_PARAMETER_VALUE",
		"a**":            "INVALID_PARAMETER_VALUE",
		"(?P<n>a)":       "INVALID_PARAMETER_VALUE",
		"\\y":            "INVALID_PARAMETER_VALUE",
		"[z-a]":          "INVALID_PARAMETER_VALUE",
		"(?m)^a":         "UNSUPPORTED_FILTER",
		"[a&&b]":         "UNSUPPORTED_FILTER",
		"\\p{IsLatin}":   "UNSUPPORTED_FILTER",
		"a{1000000}":     "UNSUPPORTED_FILTER",
		"(?<=(a)\\1)b":   "UNSUPPORTED_FILTER",
		"(?i)(a)\\1":     "UNSUPPORTED_FILTER",
		"(?<n>a)\\1":     "UNSUPPORTED_FILTER",
		"\\ud83d\\ude00": "UNSUPPORTED_FILTER",
	} {
		_, err := rlikeRegexp(pat)
		var rx *rxError
		if !errors.As(err, &rx) || rx.code != code || !typedRefusal.MatchString(err.Error()) {
			t.Errorf("%q: want a typed %s, got %v", pat, code, err)
		}
	}
}

// A per-row pattern that is not valid raises a typed error at the row.
func TestRLikePerRowPatternErrors(t *testing.T) {
	e, err := Compile("s RLIKE p")
	if err != nil {
		t.Fatal(err)
	}
	idx := map[string]int{"s": 0, "p": 1}
	ok, err := e.Eval([]frame.Value{frame.Str("abc"), frame.Str("b+")}, idx)
	if err != nil || !ok {
		t.Fatalf("good pattern: %v %v", ok, err)
	}
	_, err = e.Eval([]frame.Value{frame.Str("abc"), frame.Str("(")}, idx)
	var ee *EvalError
	if !errors.As(err, &ee) || ee.Code != "INVALID_PARAMETER_VALUE" {
		t.Fatalf("want a typed INVALID_PARAMETER_VALUE, got %v", err)
	}
	_, err = e.Eval([]frame.Value{frame.Str("abc"), frame.Str("(?m)^a")}, idx)
	if !errors.As(err, &ee) || ee.Code != "UNSUPPORTED_FILTER" {
		t.Fatalf("want a typed UNSUPPORTED_FILTER, got %v", err)
	}
	for _, null := range [][]frame.Value{
		{frame.NullOf(frame.KindString), frame.Str("a")},
		{frame.Str("a"), frame.NullOf(frame.KindString)},
	} {
		if ok, err := e.Eval(null, idx); ok || err != nil {
			t.Errorf("a NULL side is UNKNOWN, not a match or an error: %v %v", ok, err)
		}
	}
}

// Catastrophic backtracking stops with a typed error instead of hanging.
func TestRLikeTimeout(t *testing.T) {
	old := rlikeTimeout
	rlikeTimeout = 100 * time.Millisecond
	defer func() { rlikeTimeout = old }()
	e, err := Compile(`s RLIKE '^(a+)+$'`)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	_, err = e.Eval([]frame.Value{frame.Str(strings.Repeat("a", 60) + "!")}, map[string]int{"s": 0})
	var ee *EvalError
	if !errors.As(err, &ee) || ee.Code != "REGEX_TIMEOUT" {
		t.Fatalf("want a typed REGEX_TIMEOUT, got %v", err)
	}
	if !strings.Contains(err.Error(), "`s RLIKE '^(a+)+$'`") {
		t.Errorf("error does not name the filter: %v", err)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Errorf("took %v", d)
	}
}

// One compiled filter is shared by the engine's readers.
func TestRLikeConcurrentUse(t *testing.T) {
	e, err := Compile(`s RLIKE '(?<=a)b\\d$' AND s3 RLIKE s4`)
	if err != nil {
		t.Fatal(err)
	}
	idx := map[string]int{"s": 0, "s3": 1, "s4": 2}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				ok, err := e.Eval([]frame.Value{frame.Str("ab1\n"), frame.Str("xy"), frame.Str("x.")}, idx)
				if err != nil || !ok {
					t.Errorf("got %v, %v", ok, err)
					return
				}
			}
		}()
	}
	wg.Wait()
}

func BenchmarkRLike(b *testing.B) {
	for name, expr := range map[string]string{
		"anchored":    `s RLIKE '^a[0-9]+$'`,
		"lookahead":   `s RLIKE 'a(?=1)'`,
		"alternation": `s RLIKE 'abc|xyz|a1'`,
	} {
		e, err := Compile(expr)
		if err != nil {
			b.Fatal(err)
		}
		row := []frame.Value{frame.Str("zzzzzzzzzzzzzzzza123")}
		idx := map[string]int{"s": 0}
		b.Run(name, func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				if _, err := e.Eval(row, idx); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
