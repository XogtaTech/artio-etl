// Package predicate evaluates the filter expressions a passthrough join
// declares, such as `cust_id is not null` or `amount_cents > 100`.
//
// This is deliberately a small, closed grammar rather than an embedded SQL
// parser. A filter is a comparison against a literal, or a null test, optionally
// joined by `and`/`or`. Anything else is rejected with a typed error instead of
// being guessed at — a filter that silently means something other than what it
// says would corrupt a result rather than fail a run.
//
// A comparison against null is never true, matching SQL's three-valued logic:
// `amount_cents > 100` does not admit a row whose amount is null, and neither
// does `amount_cents <= 100`. Only `is null` observes a null.
package predicate

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/xogtatech/etl-engine-go/internal/frame"
)

// Expr is a compiled predicate.
type Expr struct {
	or  bool // true when the terms are OR-ed rather than AND-ed
	all []term
}

type term struct {
	column string
	op     string
	lit    string
	isNum  bool
	num    float64
}

// Compile parses a filter expression.
func Compile(s string) (*Expr, error) {
	text := strings.TrimSpace(s)
	if text == "" {
		return nil, fmt.Errorf("EMPTY_FILTER: a filter cannot be blank")
	}
	lower := strings.ToLower(text)
	hasAnd := strings.Contains(lower, " and ")
	hasOr := strings.Contains(lower, " or ")
	if hasAnd && hasOr {
		// Deciding which connective wins would mean guessing at a precedence
		// this grammar does not define, and the wrong guess silently drops
		// rows. SQL's answer is precedence plus parentheses; rather than grow
		// a parser here, refuse and let the document carry each term as its
		// own filter.
		return nil, fmt.Errorf(
			"UNSUPPORTED_FILTER: %q mixes \"and\" and \"or\"; declare the terms as separate filters instead", text)
	}
	sep, or := " and ", false
	if hasOr {
		sep, or = " or ", true
	}

	e := &Expr{or: or}
	for _, part := range splitFold(text, sep) {
		t, err := compileTerm(strings.TrimSpace(part))
		if err != nil {
			return nil, err
		}
		e.all = append(e.all, t)
	}
	return e, nil
}

// splitFold splits on a separator case-insensitively.
func splitFold(s, sep string) []string {
	var out []string
	rest := s
	for {
		i := strings.Index(strings.ToLower(rest), sep)
		if i < 0 {
			out = append(out, rest)
			return out
		}
		out = append(out, rest[:i])
		rest = rest[i+len(sep):]
	}
}

func compileTerm(s string) (term, error) {
	lower := strings.ToLower(s)
	switch {
	case strings.HasSuffix(lower, " is not null"):
		return term{column: strings.TrimSpace(s[:len(s)-len(" is not null")]), op: "notnull"}, nil
	case strings.HasSuffix(lower, " is null"):
		return term{column: strings.TrimSpace(s[:len(s)-len(" is null")]), op: "null"}, nil
	}

	// Longest operators first so `>=` is not read as `>`.
	for _, op := range []string{">=", "<=", "<>", "!=", "=", ">", "<"} {
		if i := strings.Index(s, op); i > 0 {
			col := strings.TrimSpace(s[:i])
			raw := strings.TrimSpace(s[i+len(op):])
			t := term{column: col, op: normaliseOp(op), lit: unquote(raw)}
			if f, err := strconv.ParseFloat(raw, 64); err == nil {
				t.isNum, t.num = true, f
			}
			return t, nil
		}
	}
	return term{}, fmt.Errorf("UNSUPPORTED_FILTER: cannot parse %q", s)
}

func normaliseOp(op string) string {
	if op == "<>" {
		return "!="
	}
	return op
}

func unquote(s string) string {
	if len(s) >= 2 && (s[0] == '\'' || s[0] == '"') && s[len(s)-1] == s[0] {
		return s[1 : len(s)-1]
	}
	return s
}

// Columns lists the columns the expression reads, so a filter naming a column
// that does not exist fails before any row is examined.
func (e *Expr) Columns() []string {
	out := make([]string, 0, len(e.all))
	for _, t := range e.all {
		out = append(out, t.column)
	}
	return out
}

// Eval applies the predicate to one row.
func (e *Expr) Eval(row []frame.Value, index map[string]int) (bool, error) {
	result := !e.or // AND starts true, OR starts false
	for _, t := range e.all {
		i, ok := index[t.column]
		if !ok {
			return false, fmt.Errorf("COLUMN_NOT_FOUND: filter references unknown column %q", t.column)
		}
		got := evalTerm(t, row[i])
		if e.or {
			result = result || got
		} else {
			result = result && got
		}
	}
	return result, nil
}

func evalTerm(t term, v frame.Value) bool {
	switch t.op {
	case "null":
		return v.Null
	case "notnull":
		return !v.Null
	}
	// Three-valued logic: a comparison against null is never true.
	if v.Null {
		return false
	}
	if t.isNum {
		f, ok := v.AsFloat()
		if !ok {
			return false
		}
		switch t.op {
		case ">":
			return f > t.num
		case "<":
			return f < t.num
		case ">=":
			return f >= t.num
		case "<=":
			return f <= t.num
		case "=":
			return f == t.num
		case "!=":
			return f != t.num
		}
		return false
	}
	s := v.String()
	switch t.op {
	case "=":
		return s == t.lit
	case "!=":
		return s != t.lit
	case ">":
		return s > t.lit
	case "<":
		return s < t.lit
	case ">=":
		return s >= t.lit
	case "<=":
		return s <= t.lit
	}
	return false
}
