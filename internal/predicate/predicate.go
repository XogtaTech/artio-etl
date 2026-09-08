// Package predicate evaluates the filter expressions a passthrough join
// declares, such as `cust_id is not null`, `amount_cents > 100`, or
// `year(order_date) = 2026 and region in ('US','EU')`.
//
// Expressions are parsed by a real SQL parser (GoSQLX) rather than a
// hand-rolled grammar, so parentheses, AND/OR precedence, IN lists, BETWEEN,
// LIKE and NOT all behave the way SQL says. Registered scalar functions may
// appear anywhere a column can — the filter borrows the transform registry's
// implementations, so upper(), year(), md5() and friends behave inside a
// filter exactly as they behave in a projection, null propagation included.
//
// The engine's own contribution is the evaluation semantics, which are where
// plausible implementations go wrong:
//
//   - A comparison against null is never true, matching SQL's three-valued
//     logic. The same holds under NOT: an unknown row filters out either way,
//     so negation never resurrects one.
//   - Only the null tests observe a null.
//   - Anything outside this language — arithmetic, aggregates, subqueries,
//     window calls — is rejected with a typed error naming what was seen.
package predicate

import (
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/ajitpratap0/GoSQLX/pkg/gosqlx"
	"github.com/ajitpratap0/GoSQLX/pkg/sql/ast"

	"github.com/xogtatech/snook-etl/internal/frame"
	"github.com/xogtatech/snook-etl/internal/transforms"
)

// Expr is a compiled predicate: a tree of conditions joined by the boolean
// operators the expression actually used.
type Expr struct{ root condition }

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

type condition interface {
	eval(row []frame.Value, index map[string]int) (bool, error)
	cols(out *[]string)
}

type andCond struct{ l, r condition }
type orCond struct{ l, r condition }
type notCond struct{ n condition }

func (c *andCond) eval(row []frame.Value, index map[string]int) (bool, error) {
	ok, err := c.l.eval(row, index)
	if err != nil || !ok {
		return false, err
	}
	return c.r.eval(row, index)
}
func (c *andCond) cols(out *[]string) { c.l.cols(out); c.r.cols(out) }

func (c *orCond) eval(row []frame.Value, index map[string]int) (bool, error) {
	ok, err := c.l.eval(row, index)
	if err != nil || ok {
		return true, err
	}
	return c.r.eval(row, index)
}
func (c *orCond) cols(out *[]string) { c.l.cols(out); c.r.cols(out) }

func (c *notCond) eval(row []frame.Value, index map[string]int) (bool, error) {
	ok, err := c.n.eval(row, index)
	if err != nil || !ok {
		// NOT over an unknown stays unknown: SQL's three-valued logic means
		// negation cannot resurrect a row that a null comparison filtered out.
		return false, err
	}
	return false, nil
}
func (c *notCond) cols(out *[]string) { c.n.cols(out) }

// Compile parses a filter expression.
//
// An expression cannot stand alone in SQL, so it is parsed as the WHERE clause
// of a statement whose table nobody reads — the AST of that clause is the
// whole point.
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
	n, err := compileCond(root)
	if err != nil {
		return nil, err
	}
	return &Expr{root: n}, nil
}

func compileCond(e ast.Expression) (condition, error) {
	switch v := e.(type) {
	case *ast.BinaryExpression:
		switch strings.ToUpper(v.Operator) {
		case "AND":
			l, r, err := bothSides(v, compileCond)
			if err != nil {
				return nil, err
			}
			return &andCond{l, r}, nil
		case "OR":
			l, r, err := bothSides(v, compileCond)
			if err != nil {
				return nil, err
			}
			return &orCond{l, r}, nil
		case "=", "!=", "<>", ">", ">=", "<", "<=":
			subject, err := compileValue(v.Left)
			if err != nil {
				return nil, err
			}
			lit, err := compileValue(v.Right)
			if err != nil {
				return nil, err
			}
			text, ok := literalTextOf(lit)
			if !ok {
				// Comparisons against another column are beyond the filter
				// language for now; the error says what was seen.
				return nil, fmt.Errorf(
					"UNSUPPORTED_FILTER: %T on the right of %q — comparisons are against literals", v.Right, v.Operator)
			}
			t := comparison{text: text}
			t.numeric = parseNum(text, &t.num)
			return &cmpCond{subject: subject, op: normaliseOp(strings.ToUpper(v.Operator)), cmp: t}, nil
		case "IS NULL":
			subject, err := compileValue(v.Left)
			if err != nil {
				return nil, err
			}
			// Both spellings arrive here; the negation rides on Not.
			return &nullCond{subject: subject, negated: v.Not}, nil
		case "LIKE":
			subject, err := compileValue(v.Left)
			if err != nil {
				return nil, err
			}
			pat, err := compileValue(v.Right)
			if err != nil {
				return nil, err
			}
			text, ok := literalTextOf(pat)
			if !ok {
				return nil, fmt.Errorf(
					"UNSUPPORTED_FILTER: LIKE needs a literal pattern, saw %T", v.Right)
			}
			re, err := likeRegexp(text)
			if err != nil {
				return nil, err
			}
			// The SQL pattern is kept verbatim: source pushdown translates
			// LIKE back into the dialect's own form.
			return &likeCond{
				subject: subject, re: re, pattern: text, negated: v.Not,
			}, nil
		default:
			return nil, unsupported(e)
		}
	case *ast.UnaryExpression:
		if v.Operator != ast.Not {
			return nil, unsupported(e)
		}
		inner, err := compileCond(v.Expr)
		if err != nil {
			return nil, err
		}
		return &notCond{inner}, nil
	case *ast.InExpression:
		subject, err := compileValue(v.Expr)
		if err != nil {
			return nil, err
		}
		if v.Subquery != nil {
			return nil, fmt.Errorf(
				"UNSUPPORTED_FILTER: IN (SELECT …) — subqueries cannot run inside this engine's filters")
		}
		items := make([]valueNode, 0, len(v.List))
		for _, item := range v.List {
			node, err := compileValue(item)
			if err != nil {
				return nil, err
			}
			items = append(items, node)
		}
		return &inCond{subject: subject, items: items, negated: v.Not}, nil
	case *ast.BetweenExpression:
		subject, err := compileValue(v.Expr)
		if err != nil {
			return nil, err
		}
		low, err := compileValue(v.Lower)
		if err != nil {
			return nil, err
		}
		high, err := compileValue(v.Upper)
		if err != nil {
			return nil, err
		}
		return &betweenCond{subject: subject, low: low, high: high, negated: v.Not}, nil
	default:
		return nil, unsupported(e)
	}
}

func bothSides(v *ast.BinaryExpression, fn func(ast.Expression) (condition, error)) (condition, condition, error) {
	l, err := fn(v.Left)
	if err != nil {
		return nil, nil, err
	}
	r, err := fn(v.Right)
	if err != nil {
		return nil, nil, err
	}
	return l, r, nil
}

func normaliseOp(op string) string {
	if op == "<>" {
		return "!="
	}
	return op
}

func unsupported(e ast.Expression) error {
	return fmt.Errorf(
		"UNSUPPORTED_FILTER: %T is beyond this engine's filter language "+
			"(comparisons, and/or/not, in, between, like, null tests, scalar functions)", e)
}

// ---- value nodes ----------------------------------------------------------
//
// A value node produces one frame value per row: a column reference, a
// literal, or a scalar function call over other value nodes. Conditions read
// their operands through this one interface, which is what lets a function
// call sit anywhere a column can.

type valueNode interface {
	value(row []frame.Value, index map[string]int) (frame.Value, error)
	cols(out *[]string)
}

type colNode struct{ name string }

func (n *colNode) value(row []frame.Value, index map[string]int) (frame.Value, error) {
	i, ok := index[n.name]
	if !ok {
		return frame.Value{}, fmt.Errorf(
			"COLUMN_NOT_FOUND: filter references unknown column %q", n.name)
	}
	return row[i], nil
}
func (n *colNode) cols(out *[]string) { *out = append(*out, n.name) }

type litNode struct{ v frame.Value }

func (n *litNode) value([]frame.Value, map[string]int) (frame.Value, error) { return n.v, nil }
func (n *litNode) cols(*[]string)                                           {}

// funcNode runs a registered scalar transform: SQL's first argument becomes
// the owning column, the rest are declared arguments — the same convention
// the projection path uses, so both agree on semantics and null handling.
type funcNode struct {
	fn   string
	args []valueNode
}

func (n *funcNode) value(row []frame.Value, index map[string]int) (frame.Value, error) {
	if len(n.args) == 0 {
		return frame.Value{}, fmt.Errorf(
			"ARGUMENT_COUNT: %s() in a filter needs at least the column it applies to", n.fn)
	}
	values := make([]frame.Value, len(n.args))
	for i, a := range n.args {
		v, err := a.value(row, index)
		if err != nil {
			return frame.Value{}, err
		}
		values[i] = v
	}
	call := transforms.Call{Fn: n.fn}
	for _, v := range values[1:] {
		call.Args = append(call.Args, nativeArg(v))
	}
	return transforms.Apply(call, values[0], row, index)
}
func (n *funcNode) cols(out *[]string) {
	for _, a := range n.args {
		a.cols(out)
	}
}

// nativeArg turns an evaluated value into a literal argument carrying a plain
// Go value, which is what the transform registry's literal resolution reads.
// A null arrives as nil, and the registry's null-aware functions see it.
func nativeArg(v frame.Value) transforms.Arg {
	if v.Null {
		return transforms.Arg{Kind: transforms.ArgLiteral, Value: nil}
	}
	switch v.Kind {
	case frame.KindInt:
		return transforms.Arg{Kind: transforms.ArgLiteral, Value: v.I}
	case frame.KindDecimal:
		// The rendered decimal, not the unscaled integer: a predicate
		// comparing against "123.45" must see that number, and the unscaled
		// 12345 would compare as a different one.
		return transforms.Arg{Kind: transforms.ArgLiteral, Value: v.String()}
	case frame.KindFloat:
		return transforms.Arg{Kind: transforms.ArgLiteral, Value: v.F}
	case frame.KindBool:
		return transforms.Arg{Kind: transforms.ArgLiteral, Value: v.B}
	default:
		return transforms.Arg{Kind: transforms.ArgLiteral, Value: v.S}
	}
}

func compileValue(e ast.Expression) (valueNode, error) {
	switch v := e.(type) {
	case *ast.Identifier:
		return &colNode{name: v.Name}, nil
	case *ast.LiteralValue:
		return &litNode{v: literalFromAST(v)}, nil
	case *ast.FunctionCall:
		name := strings.ToLower(v.Name)
		switch {
		case v.Over != nil:
			return nil, fmt.Errorf(
				"UNSUPPORTED_FILTER: %q is a window function; window functions cannot run inside a filter", v.Name)
		case v.Distinct:
			return nil, fmt.Errorf(
				"UNSUPPORTED_FILTER: DISTINCT has no meaning inside a filter expression")
		case !transforms.Known(name):
			return nil, fmt.Errorf(
				"UNKNOWN_TRANSFORM: %q is not a registered function", v.Name)
		case transforms.WindowKnown(name):
			return nil, fmt.Errorf(
				"UNSUPPORTED_FILTER: %q answers a position among peers; it cannot run inside a filter", v.Name)
		}
		args := make([]valueNode, 0, len(v.Arguments))
		for _, a := range v.Arguments {
			arg, err := compileValue(a)
			if err != nil {
				return nil, err
			}
			args = append(args, arg)
		}
		return &funcNode{fn: name, args: args}, nil
	case *ast.SubqueryExpression, *ast.AnyExpression, *ast.AllExpression:
		return nil, fmt.Errorf(
			"UNSUPPORTED_FILTER: subqueries cannot run inside this engine's filters")
	default:
		return nil, unsupported(e)
	}
}

// literalFromAST builds a typed frame value from the parser's own typing, so
// upper(5) and upper('5') stay different the way SQL says they are.
func literalFromAST(v *ast.LiteralValue) frame.Value {
	if v.Value == nil {
		return frame.NullOf(frame.KindString)
	}
	// The parser's own type names are short forms: int, float, bool,
	// string, null. Both they and the long SQL spellings are accepted.
	switch strings.ToUpper(strings.TrimSpace(v.Type)) {
	case "INT", "INTEGER", "BIGINT", "SMALLINT", "TINYINT":
		if i, err := strconv.ParseInt(strings.TrimSpace(fmt.Sprint(v.Value)), 10, 64); err == nil {
			return frame.Int(i)
		}
	case "FLOAT", "DOUBLE", "DECIMAL":
		if f, err := strconv.ParseFloat(strings.TrimSpace(fmt.Sprint(v.Value)), 64); err == nil {
			return frame.Float(f)
		}
	case "BOOL", "BOOLEAN":
		return frame.Bool(strings.EqualFold(fmt.Sprint(v.Value), "true"))
	}
	return frame.Str(fmt.Sprint(v.Value))
}

// ---- conditions over value nodes -----------------------------------------

type comparison struct {
	text    string
	num     float64
	numeric bool
}

type cmpCond struct {
	subject valueNode
	op      string
	cmp     comparison
}

func (c *cmpCond) eval(row []frame.Value, index map[string]int) (bool, error) {
	v, err := c.subject.value(row, index)
	if err != nil {
		return false, err
	}
	if v.Null {
		return false, nil // three-valued logic: unknown filters the row out
	}
	if c.cmp.numeric {
		f, ok := v.AsFloat()
		if !ok {
			return false, nil
		}
		switch c.op {
		case ">":
			return f > c.cmp.num, nil
		case "<":
			return f < c.cmp.num, nil
		case ">=":
			return f >= c.cmp.num, nil
		case "<=":
			return f <= c.cmp.num, nil
		case "=":
			return f == c.cmp.num, nil
		case "!=":
			return f != c.cmp.num, nil
		}
		return false, nil
	}
	s := v.String()
	switch c.op {
	case ">":
		return s > c.cmp.text, nil
	case "<":
		return s < c.cmp.text, nil
	case ">=":
		return s >= c.cmp.text, nil
	case "<=":
		return s <= c.cmp.text, nil
	case "=":
		return s == c.cmp.text, nil
	case "!=":
		return s != c.cmp.text, nil
	}
	return false, nil
}
func (c *cmpCond) cols(out *[]string) { c.subject.cols(out) }

type nullCond struct {
	subject valueNode
	negated bool
}

func (c *nullCond) eval(row []frame.Value, index map[string]int) (bool, error) {
	v, err := c.subject.value(row, index)
	if err != nil {
		return false, err
	}
	isNull := v.Null
	if c.negated {
		return !isNull, nil
	}
	return isNull, nil
}
func (c *nullCond) cols(out *[]string) { c.subject.cols(out) }

type likeCond struct {
	subject valueNode
	re      *regexp.Regexp
	pattern string // the SQL form, kept verbatim for pushdown translators
	negated bool
}

func (c *likeCond) eval(row []frame.Value, index map[string]int) (bool, error) {
	v, err := c.subject.value(row, index)
	if err != nil {
		return false, err
	}
	if v.Null {
		return false, nil
	}
	matched := c.re.MatchString(v.String())
	if c.negated {
		return !matched, nil
	}
	return matched, nil
}
func (c *likeCond) cols(out *[]string) { c.subject.cols(out) }

type inCond struct {
	subject valueNode
	items   []valueNode
	negated bool
}

func (c *inCond) eval(row []frame.Value, index map[string]int) (bool, error) {
	v, err := c.subject.value(row, index)
	if err != nil {
		return false, err
	}
	if v.Null {
		// A null is in no list and out of every list — SQL calls it unknown,
		// and unknown filters the row out either way.
		return false, nil
	}
	subjFloat, subjNumeric := v.AsFloat()
	found := false
	for _, item := range c.items {
		itemV, err := item.value(row, index)
		if err != nil {
			return false, err
		}
		if itemV.Null {
			continue
		}
		if subjNumeric {
			if itemF, ok := itemV.AsFloat(); ok && itemF == subjFloat {
				found = true
				break
			}
			continue
		}
		if itemV.String() == v.String() {
			found = true
			break
		}
	}
	if c.negated {
		return !found, nil
	}
	return found, nil
}
func (c *inCond) cols(out *[]string) {
	c.subject.cols(out)
	for _, item := range c.items {
		item.cols(out)
	}
}

type betweenCond struct {
	subject valueNode
	low     valueNode
	high    valueNode
	negated bool
}

func (c *betweenCond) eval(row []frame.Value, index map[string]int) (bool, error) {
	v, err := c.subject.value(row, index)
	if err != nil {
		return false, err
	}
	if v.Null {
		return false, nil
	}
	low, err := c.low.value(row, index)
	if err != nil {
		return false, err
	}
	high, err := c.high.value(row, index)
	if err != nil {
		return false, err
	}
	if v.Null || low.Null || high.Null {
		return false, nil
	}
	var inRange bool
	if lf, ok := v.AsFloat(); ok {
		loF, loOK := low.AsFloat()
		hiF, hiOK := high.AsFloat()
		if loOK && hiOK {
			inRange = lf >= loF && lf <= hiF
		}
	} else {
		s := v.String()
		inRange = s >= low.String() && s <= high.String()
	}
	if c.negated {
		return !inRange, nil
	}
	return inRange, nil
}
func (c *betweenCond) cols(out *[]string) {
	c.subject.cols(out)
	c.low.cols(out)
	c.high.cols(out)
}

// ---- helpers --------------------------------------------------------------

func likeRegexp(pattern string) (*regexp.Regexp, error) {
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

func parseNum(s string, out *float64) bool {
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return false
	}
	*out = f
	return true
}

func literalTextOf(n valueNode) (string, bool) {
	lit, ok := n.(*litNode)
	if !ok || lit.v.Null {
		return "", false
	}
	return lit.v.String(), true
}

// ---- translation surface ---------------------------------------------------
//
// Source pushdown needs to walk the compiled tree: JDBC wants a WHERE clause,
// Iceberg wants its own expression objects. The node types below expose the
// tree read-only — constructible only through Compile, so what a translator
// sees is always something this package accepted.

type NodeKind int

const (
	NodeAnd NodeKind = iota
	NodeOr
	NodeNot
	NodeCompare
	NodeNullTest
	NodeInList
	NodeBetween
	NodeLikeMatch
)

// FilterNode is one node of a compiled filter tree.
type FilterNode interface{ isFilterNode() }

type AndNode struct{ Left, Right FilterNode }
type OrNode struct{ Left, Right FilterNode }
type NotNode struct{ Child FilterNode }
type CompareNode struct {
	Column string
	Op     string // = != > >= < <=
	Lit    string
	IsNum  bool
}
type NullNode struct {
	Column  string
	Negated bool
}
type InNode struct {
	Column  string
	Values  []string
	Negated bool
}
type BetweenNode struct {
	Column, Low, High string
	Negated           bool
}
type LikeNode struct {
	Column, Pattern string
	Negated         bool
}

// Read-only markers: translators type-switch over these shapes but cannot
// construct trees outside this package.
func (*AndNode) isFilterNode()     {}
func (*OrNode) isFilterNode()      {}
func (*NotNode) isFilterNode()     {}
func (*CompareNode) isFilterNode() {}
func (*NullNode) isFilterNode()    {}
func (*InNode) isFilterNode()      {}
func (*BetweenNode) isFilterNode() {}
func (*LikeNode) isFilterNode()    {}

func (*andCond) isFilterNode()     {}
func (*orCond) isFilterNode()      {}
func (*notCond) isFilterNode()     {}
func (*cmpCond) isFilterNode()     {}
func (*nullCond) isFilterNode()    {}
func (*inCond) isFilterNode()      {}
func (*betweenCond) isFilterNode() {}
func (*likeCond) isFilterNode()    {}

// Root exposes the compiled tree for source-pushdown translators.
func (e *Expr) Root() (FilterNode, error) {
	n, ok := asFilterNode(e.root)
	if !ok {
		return nil, fmt.Errorf(
			"UNSUPPORTED_FILTER: part of this expression cannot be translated to source pushdown")
	}
	return n, nil
}

// asFilterNode maps the internal condition tree onto the exported shapes.
func asFilterNode(c condition) (FilterNode, bool) {
	switch t := c.(type) {
	case *andCond:
		l, ok1 := asFilterNode(t.l)
		r, ok2 := asFilterNode(t.r)
		if !ok1 || !ok2 {
			return nil, false
		}
		return &AndNode{l, r}, true
	case *orCond:
		l, ok1 := asFilterNode(t.l)
		r, ok2 := asFilterNode(t.r)
		if !ok1 || !ok2 {
			return nil, false
		}
		return &OrNode{l, r}, true
	case *notCond:
		child, ok := asFilterNode(t.n)
		if !ok {
			return nil, false
		}
		return &NotNode{child}, true
	case *cmpCond:
		col, ok := subjectColumn(t.subject)
		if !ok {
			return nil, false
		}
		return &CompareNode{
			Column: col,
			Op:     t.op,
			Lit:    t.cmp.text,
			IsNum:  t.cmp.numeric,
		}, true
	case *nullCond:
		col, ok := subjectColumn(t.subject)
		if !ok {
			return nil, false
		}
		return &NullNode{Column: col, Negated: t.negated}, true
	case *inCond:
		col, ok := subjectColumn(t.subject)
		if !ok {
			return nil, false
		}
		values := make([]string, 0, len(t.items))
		for _, item := range t.items {
			text, ok := literalTextOf(item)
			if !ok {
				return nil, false
			}
			values = append(values, text)
		}
		sort.Strings(values)
		return &InNode{Column: col, Values: values, Negated: t.negated}, true
	case *betweenCond:
		col, ok := subjectColumn(t.subject)
		if !ok {
			return nil, false
		}
		lo, ok1 := literalTextOf(t.low)
		hi, ok2 := literalTextOf(t.high)
		if !ok1 || !ok2 {
			return nil, false
		}
		return &BetweenNode{Column: col, Low: lo, High: hi, Negated: t.negated}, true
	case *likeCond:
		col, ok := subjectColumn(t.subject)
		if !ok || t.re == nil {
			return nil, false
		}
		return &LikeNode{Column: col, Pattern: t.pattern, Negated: t.negated}, true
	}
	return nil, false
}

func subjectColumn(v valueNode) (string, bool) {
	c, ok := v.(*colNode)
	if !ok {
		return "", false
	}
	return c.name, true
}
