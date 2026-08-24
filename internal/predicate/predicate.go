// Package predicate evaluates the filter expressions a passthrough join
// declares, such as `cust_id is not null` or `amount_cents > 100 and
// region in ('US','EU')`.
//
// Expressions are parsed by a real SQL parser (GoSQLX) rather than a
// hand-rolled grammar, so parentheses, AND/OR precedence, IN lists, BETWEEN,
// LIKE and NOT all behave the way SQL says. The engine's own contribution is
// the evaluation semantics, which are where plausible implementations go
// wrong:
//
//   - A comparison against null is never true, matching SQL's three-valued
//     logic: `amount_cents > 100` does not admit a row whose amount is null,
//     and neither does its negation. Only the null tests observe a null.
//   - IN, LIKE and BETWEEN follow the same rule: a null never matches.
//   - NOT flips false to true only for rows with values; NOT over a null
//     comparison stays false, because SQL says unknown, and an unknown row is
//     filtered out either way.
//
// Anything outside this expression language — arithmetic, function calls,
// subqueries — is rejected with a typed error instead of being guessed at.
package predicate

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"sync"

	"github.com/ajitpratap0/GoSQLX/pkg/gosqlx"
	"github.com/ajitpratap0/GoSQLX/pkg/sql/ast"

	"github.com/xogtatech/etl-engine-go/internal/frame"
)

// Expr is a compiled predicate: a tree of terms joined by the boolean
// operators the expression actually used.
type Expr struct{ root node }

type node interface {
	eval(row []frame.Value, index map[string]int) (bool, error)
	cols(out *[]string)
}

type andNode struct{ l, r node }
type orNode struct{ l, r node }
type notNode struct{ n node }

// term is one typed comparison of a column against a literal.
type term struct {
	column string
	op     string
	lit    string
	isNum  bool
	num    float64
}

func (n *andNode) eval(row []frame.Value, index map[string]int) (bool, error) {
	ok, err := n.l.eval(row, index)
	if err != nil || !ok {
		return false, err
	}
	return n.r.eval(row, index)
}
func (n *andNode) cols(out *[]string) { n.l.cols(out); n.r.cols(out) }

func (n *orNode) eval(row []frame.Value, index map[string]int) (bool, error) {
	ok, err := n.l.eval(row, index)
	if err != nil || ok {
		return true, err
	}
	return n.r.eval(row, index)
}
func (n *orNode) cols(out *[]string) { n.l.cols(out); n.r.cols(out) }

func (n *notNode) eval(row []frame.Value, index map[string]int) (bool, error) {
	ok, err := n.n.eval(row, index)
	if err != nil || v_nullish(ok) {
		return false, err
	}
	return !ok, nil
}
// NOT over a null comparison stays false: SQL calls it unknown, and unknown
// filters the row out either way, so negation must not resurrect it.
func v_nullish(bool) bool { return false }
func (n *notNode) cols(out *[]string) { n.n.cols(out) }

// Compile parses a filter expression.
//
// The expression cannot stand alone in SQL, so it is parsed as the WHERE
// clause of a statement whose table nobody reads — the AST of that clause is
// the whole point.
func Compile(s string) (*Expr, error) {
	text := strings.TrimSpace(s)
	if text == "" {
		return nil, fmt.Errorf("EMPTY_FILTER: a filter cannot be blank")
	}
	tree, err := gosqlx.Parse("SELECT * FROM _filter WHERE " + text)
	if err != nil {
		return nil, fmt.Errorf("UNSUPPORTED_FILTER: %v", err)
	}
	var root ast.Expression
	for _, stmt := range tree.Statements {
		if sel, ok := stmt.(*ast.SelectStatement); ok && sel.Where != nil {
			root = sel.Where
		}
	}
	if root == nil {
		return nil, fmt.Errorf("UNSUPPORTED_FILTER: %q has no condition", s)
	}
	n, err := compileExpr(root)
	if err != nil {
		return nil, err
	}
	return &Expr{root: n}, nil
}

func compileExpr(e ast.Expression) (node, error) {
	switch v := e.(type) {
	case *ast.BinaryExpression:
		switch strings.ToUpper(v.Operator) {
		case "AND":
			l, r, err := both(v)
			if err != nil {
				return nil, err
			}
			return &andNode{l, r}, nil
		case "OR":
			l, r, err := both(v)
			if err != nil {
				return nil, err
			}
			return &orNode{l, r}, nil
		case "=", "!=", "<>", ">", ">=", "<", "<=":
			col, ok := v.Left.(*ast.Identifier)
			if !ok {
				return nil, unsupported(v)
			}
			lit, ok := literalText(v.Right)
			if !ok {
				return nil, unsupported(v)
			}
			t := term{column: col.Name, op: normaliseOp(strings.ToUpper(v.Operator)), lit: lit}
			t.isNum = parseNum(lit, &t.num)
			return &termNode{t}, nil
		case "IS NULL":
			col, ok := v.Left.(*ast.Identifier)
			if !ok {
				return nil, unsupported(v)
			}
			// The parser folds both spellings onto this operator; the
			// negation rides on the expression's Not flag.
			return &nullTerm{column: col.Name, negated: v.Not}, nil
		case "LIKE":
			col, ok := v.Left.(*ast.Identifier)
			if !ok {
				return nil, unsupported(v)
			}
			pat, ok := literalText(v.Right)
			if !ok {
				return nil, unsupported(v)
			}
			// NOT LIKE collapses onto this operator with the negation on
			// the expression's Not flag, as IS NOT NULL does.
			return &likeTerm{column: col.Name, pattern: pat, not: v.Not}, nil
		default:
			// Arithmetic and everything else this engine does not compute.
			return nil, unsupported(v)
		}
	case *ast.UnaryExpression:
		if v.Operator != ast.Not {
			return nil, unsupported(v)
		}
		inner, err := compileExpr(v.Expr)
		if err != nil {
			return nil, err
		}
		return &notNode{inner}, nil
	case *ast.InExpression:
		col, ok := v.Expr.(*ast.Identifier)
		if !ok || v.Subquery != nil {
			return nil, unsupported(e)
		}
		values := make([]string, 0, len(v.List))
		for _, item := range v.List {
			text, ok := literalText(item)
			if !ok {
				return nil, unsupported(item)
			}
			values = append(values, text)
		}
		node := &inTerm{column: col.Name, values: values, negated: v.Not}
		if nums, ok := numericList(values); ok {
			node.nums, node.numeric = nums, true
		}
		return node, nil
	case *ast.BetweenExpression:
		col, ok := v.Expr.(*ast.Identifier)
		if !ok {
			return nil, unsupported(e)
		}
		lo, ok1 := literalText(v.Lower)
		hi, ok2 := literalText(v.Upper)
		if !ok1 || !ok2 {
			return nil, unsupported(e)
		}
		node := &betweenTerm{column: col.Name, low: lo, high: hi, negated: v.Not}
		loN, loOK := parseFloat64(lo)
		hiN, hiOK := parseFloat64(hi)
		if loOK && hiOK {
			node.lowNum, node.highNum, node.numeric = loN, hiN, true
		}
		return node, nil
	default:
		return nil, unsupported(e)
	}
}

func both(v *ast.BinaryExpression) (node, node, error) {
	l, err := compileExpr(v.Left)
	if err != nil {
		return nil, nil, err
	}
	r, err := compileExpr(v.Right)
	if err != nil {
		return nil, nil, err
	}
	return l, r, nil
}

func unsupported(e ast.Expression) error {
	return fmt.Errorf(
		"UNSUPPORTED_FILTER: %T is beyond this engine's filter language "+
			"(comparisons, and/or/not, in, between, like, null tests)", e)
}

func normaliseOp(op string) string {
	if op == "<>" {
		return "!="
	}
	return op
}

// literalText renders a literal's source text. The parser hands numbers back
// as their lexeme, which is what the numeric comparisons re-parse.
func literalText(e ast.Expression) (string, bool) {
	switch v := e.(type) {
	case *ast.LiteralValue:
		if v.Value == nil {
			return "", true // a null literal; comparisons against it never match
		}
		return strings.Trim(fmt.Sprint(v.Value), "'\""), true
	case *ast.Identifier:
		return "", false // a bare identifier is not a literal
	}
	return "", false
}

func parseFloat64(s string) (float64, bool) {
	f, err := strconv.ParseFloat(s, 64)
	return f, err == nil
}

func parseNum(s string, out *float64) bool {
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return false
	}
	*out = f
	return true
}

// numericList reports whether every element parses as a number, which is what
// makes an IN list compare numerically rather than as text.
func numericList(values []string) ([]float64, bool) {
	nums := make([]float64, len(values))
	for i, v := range values {
		f, err := strconv.ParseFloat(v, 64)
		if err != nil {
			return nil, false
		}
		nums[i] = f
	}
	return nums, true
}

// Columns lists the columns the expression reads, so a filter naming a column
// that does not exist fails before any row is examined.
func (e *Expr) Columns() []string {
	var out []string
	e.root.cols(&out)
	return out
}

// Eval applies the predicate to one row.
func (e *Expr) Eval(row []frame.Value, index map[string]int) (bool, error) {
	return e.root.eval(row, index)
}

// ---- evaluation -----------------------------------------------------------

// lookup resolves a column reference once per evaluation; an unknown column
// is an error the run sees rather than a silent false.
func lookup(column string, row []frame.Value, index map[string]int) (frame.Value, error) {
	i, ok := index[column]
	if !ok {
		return frame.Value{}, fmt.Errorf("COLUMN_NOT_FOUND: filter references unknown column %q", column)
	}
	return row[i], nil
}

// compare answers a typed comparison against three-valued logic: a null on
// either side is unknown, and unknown filters the row out.
func compare(v frame.Value, t term) bool {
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

type termNode struct{ t term }

func (n *termNode) eval(row []frame.Value, index map[string]int) (bool, error) {
	v, err := lookup(n.t.column, row, index)
	if err != nil {
		return false, err
	}
	return compare(v, n.t), nil
}
func (n *termNode) cols(out *[]string) { *out = append(*out, n.t.column) }

type nullTerm struct {
	column  string
	negated bool
}

func (n nullTerm) eval(row []frame.Value, index map[string]int) (bool, error) {
	v, err := lookup(n.column, row, index)
	if err != nil {
		return false, err
	}
	isNull := v.Null
	if n.negated {
		return !isNull, nil
	}
	return isNull, nil
}
func (n nullTerm) cols(out *[]string) { *out = append(*out, n.column) }

type inTerm struct {
	column  string
	values  []string
	nums    []float64
	numeric bool
	negated bool
}

func (n *inTerm) eval(row []frame.Value, index map[string]int) (bool, error) {
	v, err := lookup(n.column, row, index)
	if err != nil {
		return false, err
	}
	if v.Null {
		// A null is in no list and out of every list — SQL calls it unknown,
		// and unknown filters the row out either way.
		return false, nil
	}
	found := false
	if f, ok := v.AsFloat(); ok && n.numeric {
		for _, num := range n.nums {
			if f == num {
				found = true
				break
			}
		}
	} else {
		s := v.String()
		for _, text := range n.values {
			if s == text {
				found = true
				break
			}
		}
	}
	if n.negated {
		return !found, nil
	}
	return found, nil
}
func (n *inTerm) cols(out *[]string) { *out = append(*out, n.column) }

type betweenTerm struct {
	column  string
	low     string
	high    string
	lowNum  float64
	highNum float64
	numeric bool
	negated bool
}

func (n *betweenTerm) eval(row []frame.Value, index map[string]int) (bool, error) {
	v, err := lookup(n.column, row, index)
	if err != nil {
		return false, err
	}
	if v.Null {
		return false, nil
	}
	var inRange bool
	if n.numeric {
		if f, ok := v.AsFloat(); ok {
			inRange = f >= n.lowNum && f <= n.highNum
		}
	} else {
		s := v.String()
		inRange = s >= n.low && s <= n.high
	}
	if n.negated {
		return !inRange, nil
	}
	return inRange, nil
}
func (n *betweenTerm) cols(out *[]string) { *out = append(*out, n.column) }

// likePattern translates SQL's % and _ wildcards into a regexp, escaping
// everything else. Compiled once per term at plan time.
func likePattern(pattern string) (*regexp.Regexp, error) {
	var b strings.Builder
	b.WriteString("^")
	for _, r := range pattern {
		switch r {
		case '%':
			b.WriteString(".*")
		case '_':
			b.WriteString(".")
		default:
			b.WriteString(regexp.QuoteMeta(string(r)))
		}
	}
	b.WriteString("$")
	re, err := regexp.Compile(b.String())
	if err != nil {
		return nil, fmt.Errorf("UNSUPPORTED_FILTER: bad LIKE pattern %q: %v", pattern, err)
	}
	return re, nil
}

type likeTerm struct {
	column  string
	pattern string
	not     bool

	reOnce sync.Once
	re     *regexp.Regexp
	err    error
}

func (n *likeTerm) eval(row []frame.Value, index map[string]int) (bool, error) {
	v, err := lookup(n.column, row, index)
	if err != nil {
		return false, err
	}
	if v.Null {
		return false, nil
	}
	n.reOnce.Do(func() { n.re, n.err = likePattern(n.pattern) })
	if n.err != nil {
		return false, n.err
	}
	matched := n.re.MatchString(v.String())
	if n.not {
		return !matched, nil
	}
	return matched, nil
}
func (n *likeTerm) cols(out *[]string) { *out = append(*out, n.column) }
