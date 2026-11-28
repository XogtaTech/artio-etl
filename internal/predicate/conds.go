package predicate

// Conditions the SQL parser cannot spell and the pre-pass (rewrite.go) hands
// over as marker calls: null-safe comparison and RLIKE. Neither has a
// FilterNode, so neither is ever pushed to a source: the default for a new
// node is that it stays in the engine.

import (
	"fmt"
	"strings"
	"sync"

	"github.com/ajitpratap0/GoSQLX/pkg/sql/ast"

	"github.com/xogtatech/artio-etl/internal/frame"
)

func compileMarker(v *ast.FunctionCall) (condition, error) {
	name := strings.ToLower(v.Name)
	if lm, ok := likeMarkers[name]; ok {
		return compileLikeMarker(v, lm.not, lm.fold)
	}
	if len(v.Arguments) != 2 {
		return nil, fmt.Errorf("UNSUPPORTED_FILTER: malformed %s", name)
	}
	switch name {
	case markerDistinct, markerNotDistinct:
		l, err := compileMarkerOperand(v.Arguments[0])
		if err != nil {
			return nil, err
		}
		r, err := compileMarkerOperand(v.Arguments[1])
		if err != nil {
			return nil, err
		}
		return &distinctCond{l: l, r: r, lf: formsFor(l), rf: formsFor(r), same: name == markerNotDistinct}, nil
	case markerRlike, markerNotRlike:
		l, err := compileValue(v.Arguments[0])
		if err != nil {
			return nil, err
		}
		r, err := compileValue(v.Arguments[1])
		if err != nil {
			return nil, err
		}
		c := &rlikeCond{subject: l, pat: r, negated: name == markerNotRlike}
		if text, ok := literalTextOf(r); ok {
			if c.re, err = rlikeRegexp(text); err != nil {
				return nil, err
			}
		}
		return c, nil
	}
	return nil, fmt.Errorf("UNSUPPORTED_FILTER: unknown marker %s", name)
}

// compileLikeMarker is `subject [NOT] LIKE|ILIKE pattern ESCAPE 'c'` where the
// pattern is not a literal (a literal pattern is folded into the text by the
// pre-pass). The pattern is compiled per distinct row value, like LIKE column.
func compileLikeMarker(v *ast.FunctionCall, negated, fold bool) (condition, error) {
	if len(v.Arguments) != 3 {
		return nil, fmt.Errorf("UNSUPPORTED_FILTER: malformed %s", v.Name)
	}
	subject, err := compileValue(v.Arguments[0])
	if err != nil {
		return nil, err
	}
	pat, err := compileValue(v.Arguments[1])
	if err != nil {
		return nil, err
	}
	escNode, err := compileValue(v.Arguments[2])
	if err != nil {
		return nil, err
	}
	escText, ok := literalTextOf(escNode)
	if !ok || len([]rune(escText)) != 1 {
		return nil, fmt.Errorf("UNSUPPORTED_FILTER: ESCAPE needs a one-character literal")
	}
	esc := []rune(escText)[0]
	if esc == '\\' {
		esc = 0
	}
	c := &likeCond{subject: subject, patNode: pat, negated: negated, fold: fold, esc: esc}
	if text, ok := literalTextOf(pat); ok {
		// not produced by the pre-pass, but cheap to get right
		if c.m, err = compileLike(text, fold, esc); err != nil {
			return nil, err
		}
		c.patNode, c.pattern = nil, ""
	}
	return c, nil
}

// condValue lets a condition stand as a value inside the operands of
// IS [NOT] DISTINCT FROM: `i = a IS DISTINCT FROM b` compares the boolean
// (i = a), which is TRUE, FALSE or NULL (UNKNOWN), with b.
type condValue struct{ c condition }

func (n *condValue) cols(out *[]string) { n.c.cols(out) }
func (n *condValue) value(row []frame.Value, index map[string]int) (frame.Value, error) {
	t, err := n.c.eval(row, index)
	if err != nil {
		return frame.Value{}, err
	}
	switch t {
	case tvTrue:
		return frame.Bool(true), nil
	case tvFalse:
		return frame.Bool(false), nil
	}
	return frame.NullOf(frame.KindBool), nil
}

// compileMarkerOperand compiles an operand of IS [NOT] DISTINCT FROM or <=>:
// a value, or what Spark's grammar allows in its place, a comparison (the
// operand is a whole valueExpression) or a parenthesised predicate.
func compileMarkerOperand(e ast.Expression) (valueNode, error) {
	switch v := e.(type) {
	case *ast.BinaryExpression:
		switch strings.ToUpper(v.Operator) {
		case "=", "!=", "<>", ">", ">=", "<", "<=":
			c, err := compileCond(e)
			if err != nil {
				return nil, err
			}
			return &condValue{c}, nil
		}
	case *ast.FunctionCall:
		if isMarker(v.Name) {
			name := strings.ToLower(v.Name)
			if name != markerDistinct && name != markerNotDistinct {
				return nil, fmt.Errorf("UNSUPPORTED_FILTER: IS [NOT] DISTINCT FROM and <=> compare values and comparisons; " +
					"LIKE, RLIKE and ESCAPE results cannot be their operands")
			}
			c, err := compileMarker(v)
			if err != nil {
				return nil, err
			}
			return &condValue{c}, nil
		}
	}
	return compileValue(e)
}

// ---- null-safe comparison ---------------------------------------------------

// distinctCond is `l <=> r` (same) or `l IS DISTINCT FROM r` (not same): two
// nulls are the same, one null is different, otherwise the values compare as =
// does. The answer is never UNKNOWN. Values that cannot be ordered at all
// (a string that is no number against a number) are different. A boolean
// against a number is not comparable at all, and Spark raises on it
// (DATATYPE_MISMATCH), so it is an error here too.
type distinctCond struct {
	l, r   valueNode
	lf, rf *strForms
	same   bool // true for <=> / IS NOT DISTINCT FROM
}

func (c *distinctCond) eval(row []frame.Value, index map[string]int) (truth, error) {
	a, err := c.l.value(row, index)
	if err != nil {
		return tvFalse, err
	}
	b, err := c.r.value(row, index)
	if err != nil {
		return tvFalse, err
	}
	return c.test(a, b)
}

// test is the comparison itself, on two operands already read.
func (c *distinctCond) test(a, b frame.Value) (truth, error) {
	if !a.Null && !b.Null && (a.Kind == frame.KindBool && isNumKind(b.Kind) || b.Kind == frame.KindBool && isNumKind(a.Kind)) {
		return tvFalse, evalErr("DATATYPE_MISMATCH", "IS [NOT] DISTINCT FROM / <=> cannot compare a boolean with a number; Spark raises here too")
	}
	var eq bool
	switch {
	case a.Null && b.Null:
		eq = true
	case a.Null || b.Null:
		eq = false
	default:
		eq = compareTruth(a, b, "=", c.lf, c.rf) == tvTrue
	}
	return truthOf(eq == c.same), nil
}
func (c *distinctCond) cols(out *[]string) { c.l.cols(out); c.r.cols(out) }

// ---- RLIKE ----------------------------------------------------------------------

// rlikeCond is `subject RLIKE pattern` (also REGEXP): true when the pattern
// matches anywhere in the subject, as Java's Matcher.find does. The pattern is
// a Java regular expression, translated and run by javaregex.go, which holds
// the list of what is accepted, what is refused and what still differs from
// Spark. A pattern that is not valid Java, or that the translator will not
// spell, is a typed error (INVALID_PARAMETER_VALUE, UNSUPPORTED_FILTER), at
// compile time for a literal and at the row for a per-row pattern.
type rlikeCond struct {
	subject valueNode
	pat     valueNode
	re      *javaRegex // non-nil for a literal pattern
	cache   patCache[*javaRegex]
	negated bool
}

func (c *rlikeCond) eval(row []frame.Value, index map[string]int) (truth, error) {
	v, err := c.subject.value(row, index)
	if err != nil {
		return tvFalse, err
	}
	re := c.re
	if re == nil {
		pv, err := c.pat.value(row, index)
		if err != nil {
			return tvFalse, err
		}
		if v.Null || pv.Null {
			return tvUnknown, nil
		}
		if re, err = c.cache.get(pv.String(), rlikeRegexp); err != nil {
			return tvFalse, asEvalErr(err)
		}
	} else if v.Null {
		return tvUnknown, nil
	}
	ok, err := re.match(v.String())
	if err != nil {
		return tvFalse, err
	}
	return truthOf(ok != c.negated), nil
}
func (c *rlikeCond) cols(out *[]string) { c.subject.cols(out); c.pat.cols(out) }

// patCache remembers the last compiled pattern of a per-row pattern, which is
// nearly always the same text row after row.
type patCache[T any] struct {
	mu   sync.Mutex
	text string
	v    T
	ok   bool
}

func (c *patCache[T]) get(text string, build func(string) (T, error)) (T, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ok && c.text == text {
		return c.v, nil
	}
	v, err := build(text)
	if err != nil {
		var zero T
		return zero, err
	}
	c.text, c.v, c.ok = text, v, true
	return v, nil
}

// ---- IN list typing -----------------------------------------------------------------

// checkInTypes refuses a list whose literal members (and a literal subject) do
// not share a type. Spark requires one type for the list after coercion and
// raises when a string member must be read as a number (`s IN ('a1', 5)`).
// A column or expression member is typed only against data, so it is not
// judged here.
func checkInTypes(subject valueNode, items []valueNode) error {
	class := func(n valueNode) string {
		lit, ok := n.(*litNode)
		if !ok || lit.v.Null {
			return ""
		}
		switch {
		case isNumKind(lit.v.Kind):
			return "number"
		case lit.v.Kind == frame.KindBool:
			return "boolean"
		case lit.v.Kind == frame.KindString:
			return "string"
		}
		return ""
	}
	seen := ""
	for _, n := range append([]valueNode{subject}, items...) {
		c := class(n)
		switch {
		case c == "":
		case seen == "":
			seen = c
		case seen != c:
			return fmt.Errorf("INVALID_FILTER: IN list members must share a type with the subject, "+
				"but this one mixes %s and %s literals; Spark raises on it (write them all as strings, or all as numbers)", seen, c)
		}
	}
	return nil
}
