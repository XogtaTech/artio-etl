package guards

import (
	"errors"
	"strings"
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/predicate"
)

// A run parameter becomes one value in a predicate, never predicate text. The
// engine reads a backslash in a string as an escape (as Spark does), so a
// value that only had its quotes doubled could escape the closing quote and
// run on into the predicate: an overwriteFilter meant to replace one day's
// rows then matched every row, and the overwrite deleted the customer's whole
// table. Each case is a value that tried to widen `business_date = <value>`.
func TestAParameterCannotWidenThePredicate(t *testing.T) {
	types := map[string]string{"d": "string", "n": "int", "dt": "date"}
	for _, c := range []struct{ filter, value string }{
		{"business_date = ${d}", `\' OR TRUE --`},
		{"business_date = ${d}", `x\' OR business_date IS NOT NULL OR business_date = \`},
		{"business_date = '${d}'", `x' OR TRUE OR business_date = '`},
		{"business_date = '${d}'", `x\' OR TRUE --`},
		{"business_date = '${d}' AND region = 'EU'", "x\\"},
		{"business_date = ${dt}", `2026-12-01' OR TRUE --`},
	} {
		name := "d"
		if strings.Contains(c.filter, "${dt}") {
			name = "dt"
		}
		out, err := ExpandFilter(c.filter, Params{name: c.value}, types)
		if err != nil {
			continue // refused: the value never reaches the predicate
		}
		e, err := predicate.Compile(out)
		if err != nil {
			continue // unreadable: the run fails before it overwrites
		}
		// A row whose business_date is anything else must not match.
		row := []frame.Value{frame.Str("1999-01-01"), frame.Str("EU")}
		ok, err := e.Eval(row, map[string]int{"business_date": 0, "region": 1})
		if err != nil || ok {
			t.Errorf("%q with %q expanded to %q, which matches another day's row", c.filter, c.value, out)
		}
		// And the value itself is what it compares with.
		row[0] = frame.Str(c.value)
		if ok, _ := e.Eval(row, map[string]int{"business_date": 0, "region": 1}); !ok && name == "d" {
			t.Errorf("%q with %q expanded to %q, which does not match the value", c.filter, c.value, out)
		}
	}
}

// A value is checked against its declared type, and one with no type may only
// be literals (numbers, quoted strings, commas: an IN list).
func TestAParameterIsCheckedAgainstItsType(t *testing.T) {
	types := map[string]string{"n": "int", "a": "decimal", "b": "boolean"}
	for _, c := range []struct {
		filter string
		params Params
	}{
		{"n = ${n}", Params{"n": "1 OR TRUE"}},
		{"a = ${a}", Params{"a": "1.5) OR (1=1"}},
		{"b = ${b}", Params{"b": "true OR TRUE"}},
		{"id IN (${ids})", Params{"ids": "1) OR (id > 0"}},
		{"id > ${floor}", Params{"floor": "0 OR card_number LIKE 'tok1%'"}},
		{"x = ${col}", Params{"col": "card_number"}},
	} {
		if out, err := ExpandFilter(c.filter, c.params, types); err == nil || !strings.Contains(err.Error(), "INVALID_PARAMETER") {
			t.Errorf("%q with %v = %q, %v; want INVALID_PARAMETER", c.filter, c.params, out, err)
		}
	}
	for in, want := range map[string]string{
		"id IN (${ids})": "id IN (1, 2, -3)",
		"r IN (${rs})":   "r IN ('a', 'b''c')",
		"n = ${n}":       "n = 7",
		"a = ${a}":       "a = -1.50",
		"b = ${b}":       "b = true",
	} {
		got, err := ExpandFilter(in, Params{"ids": "1, 2, -3", "rs": "'a', 'b''c'", "n": "7", "a": "-1.50", "b": "TRUE"}, types)
		if err != nil || got != want {
			t.Errorf("ExpandFilter(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
}

// Where the engine reads a placeholder as part of a name or a comment, no
// value can be one literal: it is refused.
func TestAPlaceholderInANameOrACommentIsRefused(t *testing.T) {
	for _, f := range []string{
		"`${c}` = 1",
		`"${c}" = 1`,
		"x = 1 -- ${c}",
		"x = 1 /* ${c} */",
		"x${c} = 1",
		"x = ${c}y",
	} {
		if out, err := ExpandFilter(f, Params{"c": "1"}, nil); err == nil || !strings.Contains(err.Error(), "INVALID_PARAMETER") {
			t.Errorf("%q = %q, %v; want INVALID_PARAMETER", f, out, err)
		}
	}
}

// L1-3: a quoted string whose content would start with a quote opens a
// triple-quoted string to the engine's compiler (”'...'), which cannot be
// read. A parameter whose value would put a quote there is refused when it
// is placed, with INVALID_PARAMETER naming the parameter and never its value,
// not left to fail as an unreadable filter. A quote anywhere else in the
// string stays a value.
func TestExpandFilterRefusesAValueThatWouldOpenATripleQuotedString(t *testing.T) {
	for _, c := range []struct {
		filter string
		params Params
		name   string
	}{
		{"name = '${x}'", Params{"x": "'abc"}, "x"},
		{"name = '${x}'", Params{"x": "'"}, "x"},
		{"name = '${x}'", Params{"x": "''"}, "x"},
		{"name = '${x}s'", Params{"x": "'"}, "x"},
		{"name = '${a}${b}'", Params{"a": "", "b": "'q"}, "b"},
	} {
		out, err := ExpandFilter(c.filter, c.params, nil)
		if !errors.Is(err, ErrInvalidParameter) || !strings.Contains(err.Error(), "${"+c.name+"}") ||
			strings.Contains(err.Error(), "'q") || strings.Contains(err.Error(), "abc") {
			t.Errorf("%q %v: %q, %v", c.filter, c.params, out, err)
		}
	}
	for _, c := range []struct {
		filter string
		params Params
	}{
		{"name = '${x}'", Params{"x": "a'bc"}},
		{"name = '${x}'", Params{"x": "abc'"}},
		{"name = 'p${x}'", Params{"x": "'abc"}},
		{"name = '${a}${b}'", Params{"a": "z", "b": "'q"}},
	} {
		out, err := ExpandFilter(c.filter, c.params, nil)
		if err != nil {
			t.Errorf("%q %v: %v", c.filter, c.params, err)
			continue
		}
		if _, err := predicate.Compile(out); err != nil {
			t.Errorf("%q %v: %q does not compile: %v", c.filter, c.params, out, err)
		}
	}
}
