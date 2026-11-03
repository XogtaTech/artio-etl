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
//   - Values compare the way Spark compares them: numbers as numbers (decimals
//     exactly, never through a double), a string against a number as a number,
//     a date or timestamp against a string as instants, and `x = NULL` is
//     UNKNOWN. See values.go.
//   - Arithmetic (+ - * / %), CASE, CAST and registered scalar functions may
//     appear anywhere a column can.
//   - IS [NOT] DISTINCT FROM and <=> (null-safe comparison, grouped as Spark's
//     grammar groups them), [NOT] RLIKE and REGEXP (Java regular expressions,
//     javaregex.go), LIKE ... ESCAPE 'c' with a literal or a per-row pattern,
//     and the backslash escapes of a string literal (read as Spark's lexer
//     reads them) are handled by a tokenizer-aware pre-pass (rewrite.go) and
//     evaluated by their own conditions; none of the first four is ever
//     pushed to a source.
//   - Anything outside this language — aggregates, subqueries, window calls —
//     is rejected with a typed UNSUPPORTED_FILTER error naming what was seen;
//     a filter subquery is expressed in this contract as a semi or anti join.
//
// The language is a strict SUBSET of Spark SQL in ANSI mode: whatever Spark
// rejects, this package rejects with a typed error, at compile time where the
// text decides it (a bare NULL filter, an IN list mixing literal types, CAST to
// a bare VARCHAR) and as an EvalError where the data does (DIVIDE_BY_ZERO,
// ARITHMETIC_OVERFLOW, CAST_INVALID_INPUT, CAST_OVERFLOW,
// NUMERIC_VALUE_OUT_OF_RANGE), so a document that runs here always runs on
// Spark. The three-way inventory test enforces it against a live Spark.
package predicate

import (
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"

	"github.com/ajitpratap0/GoSQLX/pkg/gosqlx"
	"github.com/ajitpratap0/GoSQLX/pkg/sql/ast"

	"github.com/xogtatech/snook-etl/internal/decimal"
	"github.com/xogtatech/snook-etl/internal/frame"
	"github.com/xogtatech/snook-etl/internal/transforms"
)

// Expr is a compiled predicate: a tree of conditions joined by the boolean
// operators the expression actually used.
type Expr struct {
	root condition
	text string // the filter as written, for error messages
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
	t, err := e.root.eval(row, index)
	if err != nil {
		return false, e.annotate(err)
	}
	return t == tvTrue, nil
}

// truth is SQL's three-valued logic: a comparison with a null is neither true
// nor false but unknown, and a row is kept only when the whole filter is true.
type truth uint8

const (
	tvFalse truth = iota
	tvTrue
	tvUnknown
)

func truthOf(b bool) truth {
	if b {
		return tvTrue
	}
	return tvFalse
}

func (t truth) not() truth {
	switch t {
	case tvTrue:
		return tvFalse
	case tvFalse:
		return tvTrue
	}
	return tvUnknown
}

func (t truth) and(o truth) truth {
	if t == tvFalse || o == tvFalse {
		return tvFalse
	}
	if t == tvUnknown || o == tvUnknown {
		return tvUnknown
	}
	return tvTrue
}

func (t truth) or(o truth) truth {
	if t == tvTrue || o == tvTrue {
		return tvTrue
	}
	if t == tvUnknown || o == tvUnknown {
		return tvUnknown
	}
	return tvFalse
}

type condition interface {
	eval(row []frame.Value, index map[string]int) (truth, error)
	cols(out *[]string)
}

type andCond struct{ l, r condition }
type orCond struct{ l, r condition }
type notCond struct{ n condition }

func (c *andCond) eval(row []frame.Value, index map[string]int) (truth, error) {
	l, err := c.l.eval(row, index)
	if err != nil || l == tvFalse {
		return tvFalse, err
	}
	r, err := c.r.eval(row, index)
	if err != nil {
		return tvFalse, err
	}
	return l.and(r), nil
}
func (c *andCond) cols(out *[]string) { c.l.cols(out); c.r.cols(out) }

func (c *orCond) eval(row []frame.Value, index map[string]int) (truth, error) {
	l, err := c.l.eval(row, index)
	if err != nil || l == tvTrue {
		return l, err
	}
	r, err := c.r.eval(row, index)
	if err != nil {
		return tvFalse, err
	}
	return l.or(r), nil
}
func (c *orCond) cols(out *[]string) { c.l.cols(out); c.r.cols(out) }

// NOT over an unknown stays unknown: SQL's three-valued logic means negation
// cannot resurrect a row that a null comparison filtered out.
func (c *notCond) eval(row []frame.Value, index map[string]int) (truth, error) {
	t, err := c.n.eval(row, index)
	if err != nil {
		return tvFalse, err
	}
	return t.not(), nil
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
	parseText, err := rewriteSQL(text)
	if err != nil {
		return nil, err
	}
	tree, err := gosqlx.Parse("SELECT * FROM _filter WHERE " + parseText)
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
	if err := requireBoolean(n); err != nil {
		return nil, err
	}
	return &Expr{root: n, text: strings.TrimSpace(s)}, nil
}

// requireBoolean refuses a whole filter that is not a boolean, as Spark does
// (DATATYPE_MISMATCH.FILTER_NOT_BOOLEAN): a bare NULL, or a CAST to anything
// but BOOLEAN. A boolean column or function stands alone; its type is only
// known against data. A NULL is fine as an operand of AND, OR and NOT, which
// Spark accepts, so it is only refused here and in a CASE WHEN.
func requireBoolean(c condition) error {
	if b, ok := c.(*boolCond); ok {
		switch v := b.v.(type) {
		case *litNode:
			if v.v.Null {
				return fmt.Errorf("INVALID_FILTER: DATATYPE_MISMATCH.FILTER_NOT_BOOLEAN: a bare NULL is not a boolean filter; Spark refuses it")
			}
		case *castNode:
			if v.spec.to != "boolean" {
				return fmt.Errorf("INVALID_FILTER: DATATYPE_MISMATCH.FILTER_NOT_BOOLEAN: CAST to %s is not a boolean filter; Spark refuses it", strings.ToUpper(v.spec.to))
			}
		}
	}
	return nil
}

func compileCond(e ast.Expression) (condition, error) { return compileCondN(e, false) }

// compileOperand compiles an operand of AND, OR or NOT, where Spark accepts a
// bare NULL (it is typed boolean there).
func compileOperand(e ast.Expression) (condition, error) { return compileCondN(e, true) }

func compileCondN(e ast.Expression, nullOK bool) (condition, error) {
	switch v := e.(type) {
	case *ast.SubqueryExpression, *ast.AnyExpression, *ast.AllExpression, *ast.ExistsExpression:
		return nil, errSubquery
	case *ast.BinaryExpression:
		op := strings.ToUpper(v.Operator)
		switch op {
		case "AND":
			l, r, err := bothSides(v, compileOperand)
			if err != nil {
				return nil, err
			}
			return &andCond{l, r}, nil
		case "OR":
			l, r, err := bothSides(v, compileOperand)
			if err != nil {
				return nil, err
			}
			return &orCond{l, r}, nil
		case "=", "!=", "<>", ">", ">=", "<", "<=":
			l, err := compileValue(v.Left)
			if err != nil {
				return nil, err
			}
			r, err := compileValue(v.Right)
			if err != nil {
				return nil, err
			}
			return newCompare(l, r, normaliseOp(op)), nil
		case "IS NULL":
			subject, err := compileValue(v.Left)
			if err != nil {
				return nil, err
			}
			// Both spellings arrive here; the negation rides on Not.
			return &nullCond{subject: subject, negated: v.Not}, nil
		case "LIKE", "ILIKE":
			subject, err := compileValue(v.Left)
			if err != nil {
				return nil, err
			}
			pat, err := compileValue(v.Right)
			if err != nil {
				return nil, err
			}
			fold := op == "ILIKE"
			text, ok := literalTextOf(pat)
			if !ok {
				// A pattern that varies per row (a column, a function) or is
				// NULL: compiled per distinct value at run time. Never pushed
				// to a source, which has no such shape.
				return &likeCond{subject: subject, patNode: pat, negated: v.Not, fold: fold}, nil
			}
			re, err := likeRegexp(text, fold)
			if err != nil {
				return nil, err
			}
			// The SQL pattern is kept verbatim: source pushdown translates
			// LIKE back into the dialect's own form.
			return &likeCond{
				subject: subject, re: re, pattern: text, negated: v.Not, fold: fold,
			}, nil
		default:
			// the parser reads NOT EXISTS (SELECT …) as a binary expression
			if strings.Contains(op, "EXISTS") || isSubquery(v.Left) || isSubquery(v.Right) {
				return nil, errSubquery
			}
			return nil, unsupported(e)
		}
	case *ast.UnaryExpression:
		if v.Operator != ast.Not {
			return nil, unsupported(e)
		}
		inner, err := compileOperand(v.Expr)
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
			return nil, errSubquery
		}
		items := make([]valueNode, 0, len(v.List))
		forms := make([]*strForms, 0, len(v.List))
		for _, item := range v.List {
			node, err := compileValue(item)
			if err != nil {
				return nil, err
			}
			items = append(items, node)
			forms = append(forms, formsFor(node))
		}
		if err := checkInTypes(subject, items); err != nil {
			return nil, err
		}
		return &inCond{subject: subject, items: items, forms: forms, negated: v.Not}, nil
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
		return &betweenCond{
			subject: subject, low: low, high: high, negated: v.Not,
			lowForms: formsFor(low), highForms: formsFor(high),
		}, nil
	case *ast.LiteralValue:
		lit := literalFromAST(v)
		if lit.Null && !nullOK {
			return nil, fmt.Errorf("INVALID_FILTER: DATATYPE_MISMATCH.FILTER_NOT_BOOLEAN: a bare NULL is not a condition; Spark refuses it")
		}
		if !lit.Null && lit.Kind != frame.KindBool {
			return nil, fmt.Errorf("INVALID_FILTER: DATATYPE_MISMATCH.FILTER_NOT_BOOLEAN: %v is not a condition; Spark refuses it", v.Value)
		}
		return &boolCond{v: &litNode{v: lit}}, nil
	case *ast.FunctionCall:
		if isMarker(v.Name) {
			return compileMarker(v)
		}
		n, err := compileValue(e)
		if err != nil {
			return nil, err
		}
		return &boolCond{v: n}, nil
	case *ast.Identifier, *ast.CaseExpression, *ast.CastExpression:
		// A boolean column, function or CASE standing as the condition.
		n, err := compileValue(e)
		if err != nil {
			return nil, err
		}
		return &boolCond{v: n}, nil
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

func mirrorOp(op string) string {
	switch op {
	case "<":
		return ">"
	case ">":
		return "<"
	case "<=":
		return ">="
	case ">=":
		return "<="
	}
	return op
}

// newCompare builds a comparison, with a lone literal moved to the right so
// `5 < i` and `i > 5` are one shape to every consumer.
func newCompare(l, r valueNode, op string) *cmpCond {
	_, lLit := l.(*litNode)
	_, rLit := r.(*litNode)
	if lLit && !rLit {
		l, r, op = r, l, mirrorOp(op)
	}
	return &cmpCond{l: l, r: r, op: op, lf: formsFor(l), rf: formsFor(r)}
}

// formsFor pre-parses a string literal; nil for anything that varies per row.
func formsFor(n valueNode) *strForms {
	if lit, ok := n.(*litNode); ok && !lit.v.Null && lit.v.Kind == frame.KindString {
		return formsOf(lit.v.S)
	}
	return nil
}

func unsupported(e ast.Expression) error {
	return fmt.Errorf(
		"UNSUPPORTED_FILTER: %T is beyond this engine's filter language "+
			"(comparisons, arithmetic, and/or/not, in, between, like, null tests, "+
			"case, cast, scalar functions)", e)
}

// ---- value nodes ----------------------------------------------------------
//
// A value node produces one frame value per row: a column reference, a
// literal, arithmetic, a CASE, or a scalar function call over other value
// nodes. Conditions read their operands through this one interface, which is
// what lets a function call sit anywhere a column can.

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

// arithNode is + - * / % over numbers, or || over text.
type arithNode struct {
	op   string
	l, r valueNode
}

func (n *arithNode) value(row []frame.Value, index map[string]int) (frame.Value, error) {
	a, err := n.l.value(row, index)
	if err != nil {
		return frame.Value{}, err
	}
	b, err := n.r.value(row, index)
	if err != nil {
		return frame.Value{}, err
	}
	if a.Null || b.Null {
		return frame.NullOf(frame.KindFloat), nil
	}
	if n.op == "||" {
		return frame.Str(a.String() + b.String()), nil
	}
	return arith(n.op, a, b)
}
func (n *arithNode) cols(out *[]string) { n.l.cols(out); n.r.cols(out) }

type negNode struct{ x valueNode }

func (n *negNode) value(row []frame.Value, index map[string]int) (frame.Value, error) {
	v, err := n.x.value(row, index)
	if err != nil || v.Null {
		return v, err
	}
	return negateValue(v)
}
func (n *negNode) cols(out *[]string) { n.x.cols(out) }

// caseNode is CASE WHEN … THEN … [ELSE …] END, searched or simple. Without an
// ELSE a case that matches nothing is null.
type caseNode struct {
	operand valueNode // nil for the searched form
	whens   []caseWhen
	els     valueNode
}

type caseWhen struct {
	cond  condition // searched form
	match valueNode // simple form
	then  valueNode
}

func (n *caseNode) value(row []frame.Value, index map[string]int) (frame.Value, error) {
	var subject frame.Value
	if n.operand != nil {
		var err error
		if subject, err = n.operand.value(row, index); err != nil {
			return frame.Value{}, err
		}
	}
	for _, w := range n.whens {
		var hit bool
		if n.operand == nil {
			t, err := w.cond.eval(row, index)
			if err != nil {
				return frame.Value{}, err
			}
			hit = t == tvTrue
		} else {
			m, err := w.match.value(row, index)
			if err != nil {
				return frame.Value{}, err
			}
			hit = compareTruth(subject, m, "=", nil, nil) == tvTrue
		}
		if hit {
			return w.then.value(row, index)
		}
	}
	if n.els != nil {
		return n.els.value(row, index)
	}
	return frame.NullOf(frame.KindString), nil
}
func (n *caseNode) cols(out *[]string) {
	if n.operand != nil {
		n.operand.cols(out)
	}
	for _, w := range n.whens {
		if w.cond != nil {
			w.cond.cols(out)
		}
		if w.match != nil {
			w.match.cols(out)
		}
		w.then.cols(out)
	}
	if n.els != nil {
		n.els.cols(out)
	}
}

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
	if n.fn == "cast" && len(values) > 1 && !values[0].Null && values[0].Kind == frame.KindDecimal &&
		(values[1].S == "double" || values[1].S == "float") {
		// The registry's numeric functions refuse a decimal on purpose; a cast
		// to a double is the deliberate way across, and is approximate by name.
		values[0] = frame.Float(decimal.Float(values[0].I, values[0].Scale))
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

// aggregateNames are the functions that need a group, not a row.
var aggregateNames = map[string]bool{
	"count": true, "sum": true, "avg": true, "min": true, "max": true,
	"stddev": true, "stddev_samp": true, "stddev_pop": true, "variance": true,
	"var_samp": true, "var_pop": true, "collect_list": true, "collect_set": true,
	"first": true, "last": true, "any_value": true, "approx_count_distinct": true,
	"count_distinct": true, "median": true, "mode": true, "string_agg": true,
	"array_agg": true, "bool_and": true, "bool_or": true,
}

func compileValue(e ast.Expression) (valueNode, error) {
	switch v := e.(type) {
	case *ast.Identifier:
		return &colNode{name: v.Name}, nil
	case *ast.LiteralValue:
		return &litNode{v: literalFromAST(v)}, nil
	case *ast.UnaryExpression:
		switch v.Operator {
		case ast.Minus, ast.Plus:
			inner, err := compileValue(v.Expr)
			if err != nil {
				return nil, err
			}
			if v.Operator == ast.Plus {
				return inner, nil
			}
			// A negative literal is a literal, so it stays a shape every
			// translator and fast path already knows.
			if lit, ok := inner.(*litNode); ok && !lit.v.Null && isNumKind(lit.v.Kind) {
				neg, err := negateValue(lit.v)
				if err != nil {
					return nil, err
				}
				return &litNode{v: neg}, nil
			}
			return &negNode{x: inner}, nil
		}
		return nil, unsupported(e)
	case *ast.BinaryExpression:
		switch v.Operator {
		case "+", "-", "*", "/", "%", "||":
			l, err := compileValue(v.Left)
			if err != nil {
				return nil, err
			}
			r, err := compileValue(v.Right)
			if err != nil {
				return nil, err
			}
			return &arithNode{op: v.Operator, l: l, r: r}, nil
		}
		return nil, unsupported(e)
	case *ast.CaseExpression:
		n := &caseNode{}
		if v.Value != nil {
			op, err := compileValue(v.Value)
			if err != nil {
				return nil, err
			}
			n.operand = op
		}
		for _, w := range v.WhenClauses {
			cw := caseWhen{}
			var err error
			if n.operand == nil {
				cw.cond, err = compileCond(w.Condition)
			} else {
				cw.match, err = compileValue(w.Condition)
			}
			if err != nil {
				return nil, err
			}
			if cw.then, err = compileValue(w.Result); err != nil {
				return nil, err
			}
			n.whens = append(n.whens, cw)
		}
		if v.ElseClause != nil {
			els, err := compileValue(v.ElseClause)
			if err != nil {
				return nil, err
			}
			n.els = els
		}
		return n, nil
	case *ast.CastExpression:
		spec, err := parseCastType(v.Type)
		if err != nil {
			return nil, err
		}
		inner, err := compileValue(v.Expr)
		if err != nil {
			return nil, err
		}
		return &castNode{inner: inner, spec: spec}, nil
	case *ast.FunctionCall:
		name := strings.ToLower(v.Name)
		switch {
		case isMarker(name):
			return nil, fmt.Errorf("UNSUPPORTED_FILTER: IS [NOT] DISTINCT FROM, <=> and [NOT] RLIKE are conditions; " +
				"they can be combined with AND, OR and NOT but not used as a value")
		case v.Over != nil:
			return nil, fmt.Errorf(
				"UNSUPPORTED_FILTER: %q is a window function; window functions cannot run inside a filter", v.Name)
		case v.Distinct:
			return nil, fmt.Errorf(
				"UNSUPPORTED_FILTER: DISTINCT has no meaning inside a filter expression")
		case aggregateNames[name] && !transforms.Known(name):
			return nil, fmt.Errorf(
				"UNSUPPORTED_FILTER: %q is an aggregate; aggregates cannot run inside a row filter", v.Name)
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
	case *ast.SubqueryExpression, *ast.AnyExpression, *ast.AllExpression, *ast.ExistsExpression:
		return nil, errSubquery
	default:
		return nil, unsupported(e)
	}
}

func isSubquery(e ast.Expression) bool {
	switch e.(type) {
	case *ast.SubqueryExpression, *ast.AnyExpression, *ast.AllExpression, *ast.ExistsExpression:
		return true
	}
	return false
}

// errSubquery is the refusal of IN (SELECT …), EXISTS, ANY and friends. Spark
// accepts them, so this is a gap of the filter language, closed in the
// contract instead: a subquery filter is a join, and the join block has the
// two types that are exactly the subquery predicates.
var errSubquery = errors.New("UNSUPPORTED_FILTER: a subquery cannot run inside a filter expression: " +
	"a filter subquery is expressed in this contract as a semi join (keep the rows that have a match: IN, EXISTS, = ANY) " +
	"or an anti join (keep the rows that have none: NOT IN, NOT EXISTS) on the block")

// literalFromAST builds a typed frame value from the parser's own typing, so
// upper(5) and upper('5') stay different the way SQL says they are. Numbers
// are typed as Spark types them: an integer is a bigint, a literal with a
// point is an exact decimal, an exponent makes it a double.
func literalFromAST(v *ast.LiteralValue) frame.Value {
	if v.Value == nil {
		return frame.NullOf(frame.KindString)
	}
	text := strings.TrimSpace(fmt.Sprint(v.Value))
	// The parser's own type names are short forms: int, float, bool,
	// string, null. Both they and the long SQL spellings are accepted.
	switch strings.ToUpper(strings.TrimSpace(v.Type)) {
	case "INT", "INTEGER", "BIGINT", "SMALLINT", "TINYINT", "FLOAT", "DOUBLE", "DECIMAL":
		if n := numberLiteral(text); n.Kind != frame.KindString {
			return n
		}
	case "BOOL", "BOOLEAN":
		return frame.Bool(strings.EqualFold(text, "true"))
	case "NULL":
		return frame.NullOf(frame.KindString)
	}
	return frame.Str(fmt.Sprint(v.Value))
}

// ---- conditions over value nodes -----------------------------------------

// cmpCond compares two values. lf and rf are the pre-parsed readings of a
// string literal on that side.
type cmpCond struct {
	l, r   valueNode
	op     string
	lf, rf *strForms
}

func (c *cmpCond) eval(row []frame.Value, index map[string]int) (truth, error) {
	a, err := c.l.value(row, index)
	if err != nil {
		return tvFalse, err
	}
	b, err := c.r.value(row, index)
	if err != nil {
		return tvFalse, err
	}
	return compareTruth(a, b, c.op, c.lf, c.rf), nil
}
func (c *cmpCond) cols(out *[]string) { c.l.cols(out); c.r.cols(out) }

// boolCond is a value standing as a condition: a boolean column, a boolean
// function, the literal TRUE or NULL.
type boolCond struct{ v valueNode }

func (c *boolCond) eval(row []frame.Value, index map[string]int) (truth, error) {
	v, err := c.v.value(row, index)
	if err != nil {
		return tvFalse, err
	}
	return boolTruth(v)
}
func (c *boolCond) cols(out *[]string) { c.v.cols(out) }

func boolTruth(v frame.Value) (truth, error) {
	if v.Null {
		return tvUnknown, nil
	}
	switch v.Kind {
	case frame.KindBool:
		return truthOf(v.B), nil
	case frame.KindString:
		if b, ok := parseBoolText(v.S); ok {
			return truthOf(b), nil
		}
		return tvUnknown, nil
	}
	return tvFalse, fmt.Errorf("ARGUMENT_TYPE: a %v value is not a condition; compare it to something", v.Kind)
}

type nullCond struct {
	subject valueNode
	negated bool
}

func (c *nullCond) eval(row []frame.Value, index map[string]int) (truth, error) {
	v, err := c.subject.value(row, index)
	if err != nil {
		return tvFalse, err
	}
	isNull := v.Null
	if c.negated {
		return truthOf(!isNull), nil
	}
	return truthOf(isNull), nil
}
func (c *nullCond) cols(out *[]string) { c.subject.cols(out) }

type likeCond struct {
	subject valueNode
	patNode valueNode // non-nil when the pattern varies per row; re is then nil
	cache   patCache[*regexp.Regexp]
	re      *regexp.Regexp
	pattern string // the SQL form, kept verbatim for pushdown translators
	negated bool
	fold    bool // ILIKE
	esc     rune // the ESCAPE character of a per-row pattern; 0 is the default backslash
}

func (c *likeCond) eval(row []frame.Value, index map[string]int) (truth, error) {
	v, err := c.subject.value(row, index)
	if err != nil {
		return tvFalse, err
	}
	if c.re != nil {
		return c.test(v), nil
	}
	pv, err := c.patNode.value(row, index)
	if err != nil {
		return tvFalse, err
	}
	if v.Null || pv.Null {
		return tvUnknown, nil
	}
	re, err := c.cache.get(pv.String(), func(p string) (*regexp.Regexp, error) { return likeRegexpEsc(p, c.fold, c.esc) })
	if err != nil {
		return tvFalse, asEvalErr(err)
	}
	return truthOf(re.MatchString(v.String()) != c.negated), nil
}

func (c *likeCond) test(v frame.Value) truth {
	if v.Null {
		return tvUnknown
	}
	matched := c.re.MatchString(v.String())
	if c.negated {
		return truthOf(!matched)
	}
	return truthOf(matched)
}
func (c *likeCond) cols(out *[]string) {
	c.subject.cols(out)
	if c.patNode != nil {
		c.patNode.cols(out)
	}
}

type inCond struct {
	subject valueNode
	items   []valueNode
	forms   []*strForms
	negated bool
}

func (c *inCond) eval(row []frame.Value, index map[string]int) (truth, error) {
	v, err := c.subject.value(row, index)
	if err != nil {
		return tvFalse, err
	}
	if v.Null {
		// A null is in no list and out of every list: unknown.
		return tvUnknown, nil
	}
	items := make([]frame.Value, len(c.items))
	for i, item := range c.items {
		if items[i], err = item.value(row, index); err != nil {
			return tvFalse, err
		}
	}
	return inTruth(v, items, c.forms, c.negated), nil
}

// inTruth is `v IN (items)` as the disjunction of equalities it is: true when
// any equals, unknown when none does but one was null or incomparable. Each
// comparison coerces the way = does (a string against a number is the number);
// a list that mixes literal types is refused at compile time.
func inTruth(v frame.Value, items []frame.Value, forms []*strForms, negated bool) truth {
	if v.Null {
		return tvUnknown
	}
	result := tvFalse
	for i, it := range items {
		var f *strForms
		if forms != nil {
			f = forms[i]
		}
		eq := compareTruth(v, it, "=", nil, f)
		if eq == tvTrue {
			result = tvTrue
			break
		}
		if eq == tvUnknown {
			result = tvUnknown
		}
	}
	if negated {
		return result.not()
	}
	return result
}
func (c *inCond) cols(out *[]string) {
	c.subject.cols(out)
	for _, item := range c.items {
		item.cols(out)
	}
}

type betweenCond struct {
	subject   valueNode
	low       valueNode
	high      valueNode
	negated   bool
	lowForms  *strForms
	highForms *strForms
}

func (c *betweenCond) eval(row []frame.Value, index map[string]int) (truth, error) {
	v, err := c.subject.value(row, index)
	if err != nil {
		return tvFalse, err
	}
	low, err := c.low.value(row, index)
	if err != nil {
		return tvFalse, err
	}
	high, err := c.high.value(row, index)
	if err != nil {
		return tvFalse, err
	}
	return c.test(v, low, high), nil
}

// test is x >= low AND x <= high under three-valued logic, which is what
// BETWEEN means: reversed bounds select nothing, and a null bound leaves a
// row unknown only if the other bound does not already exclude it.
func (c *betweenCond) test(v, low, high frame.Value) truth {
	t := compareTruth(v, low, ">=", nil, c.lowForms).and(compareTruth(v, high, "<=", nil, c.highForms))
	if c.negated {
		return t.not()
	}
	return t
}
func (c *betweenCond) cols(out *[]string) {
	c.subject.cols(out)
	c.low.cols(out)
	c.high.cols(out)
}

// ---- helpers --------------------------------------------------------------

// likeRegexp compiles a SQL LIKE pattern with Spark's default escape. `%` is
// any run, `_` any one character, and backslash escapes the next character
// (only %, _ or a backslash, as in Spark). LIKE is case-sensitive, ILIKE is not,
// and either matches across newlines.
func likeRegexp(pattern string, fold bool) (*regexp.Regexp, error) {
	return likeRegexpEsc(pattern, fold, 0)
}

// likeRegexpEsc is likeRegexp with ESCAPE esc (0 means the backslash). The
// escape may precede only %, _ or itself and may not end the pattern; Spark
// raises on anything else, so it is an error here.
func likeRegexpEsc(pattern string, fold bool, esc rune) (*regexp.Regexp, error) {
	if esc == 0 {
		esc = '\\'
	}
	var b strings.Builder
	b.WriteString("(?s")
	if fold {
		b.WriteString("i")
	}
	b.WriteString(")^")
	runes := []rune(pattern)
	for i := 0; i < len(runes); i++ {
		switch r := runes[i]; {
		case r == esc:
			if i+1 >= len(runes) {
				return nil, fmt.Errorf("INVALID_FORMAT.ESC_AT_THE_END: the escape character ends the LIKE pattern %q", pattern)
			}
			i++
			if n := runes[i]; n != '%' && n != '_' && n != esc {
				return nil, fmt.Errorf("INVALID_FORMAT.ESC_IN_THE_MIDDLE: the escape character cannot precede %q in the LIKE pattern %q", string(n), pattern)
			}
			b.WriteString(regexp.QuoteMeta(string(runes[i])))
		case r == '%':
			b.WriteString(".*")
		case r == '_':
			b.WriteString(".")
		default:
			b.WriteString(regexp.QuoteMeta(string(r)))
		}
	}
	b.WriteString("$")
	re, err := regexp.Compile(b.String())
	if err != nil {
		return nil, fmt.Errorf("INVALID_PARAMETER_VALUE: bad LIKE pattern %q: %v", pattern, err)
	}
	return re, nil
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
//
// Only the plain shapes are exported: a column against literals. Everything
// else — arithmetic, functions, CASE, column-to-column comparisons, a null
// literal, ILIKE — has no FilterNode, so Root reports it untranslatable and
// the caller keeps that part of the filter in the engine.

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

// LitKind is the type a literal was written with. It travels with the text so
// a translator can tell the number 5 from the string '5', and an exact decimal
// from a double, without guessing from the digits.
type LitKind int

const (
	LitString LitKind = iota
	LitInt
	LitDecimal
	LitFloat
	LitBool
)

// IsNumeric reports whether the literal was written as a number.
func (k LitKind) IsNumeric() bool { return k == LitInt || k == LitDecimal || k == LitFloat }

func litKindOf(v frame.Value) (LitKind, bool) {
	if v.Null {
		return 0, false
	}
	switch v.Kind {
	case frame.KindString:
		return LitString, true
	case frame.KindInt:
		return LitInt, true
	case frame.KindDecimal:
		return LitDecimal, true
	case frame.KindFloat:
		return LitFloat, true
	case frame.KindBool:
		return LitBool, true
	}
	return 0, false
}

// FilterNode is one node of a compiled filter tree.
type FilterNode interface{ isFilterNode() }

type AndNode struct{ Left, Right FilterNode }
type OrNode struct{ Left, Right FilterNode }
type NotNode struct{ Child FilterNode }
type CompareNode struct {
	Column  string
	Op      string // = != > >= < <=
	Lit     string
	IsNum   bool
	LitKind LitKind
}
type NullNode struct {
	Column  string
	Negated bool
}
type InNode struct {
	Column  string
	Values  []string
	Kinds   []LitKind // parallel to Values
	Negated bool
}
type BetweenNode struct {
	Column, Low, High string
	LowKind, HighKind LitKind
	Negated           bool
}
type LikeNode struct {
	Column, Pattern string
	Negated         bool
	// Escaped: the pattern uses the backslash escape, whose meaning differs
	// between databases (and is absent from some), so it is not portable.
	Escaped bool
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
		col, ok := subjectColumn(t.l)
		lit, isLit := t.r.(*litNode)
		if !ok || !isLit {
			return nil, false
		}
		kind, ok := litKindOf(lit.v)
		if !ok {
			return nil, false
		}
		return &CompareNode{
			Column: col, Op: t.op, Lit: lit.v.String(), IsNum: kind.IsNumeric(), LitKind: kind,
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
		type item struct {
			text string
			kind LitKind
		}
		items := make([]item, 0, len(t.items))
		for _, it := range t.items {
			lit, isLit := it.(*litNode)
			if !isLit {
				return nil, false
			}
			kind, ok := litKindOf(lit.v)
			if !ok {
				return nil, false // a NULL in the list: only the engine knows what it does
			}
			items = append(items, item{lit.v.String(), kind})
		}
		sort.SliceStable(items, func(i, j int) bool { return items[i].text < items[j].text })
		n := &InNode{Column: col, Negated: t.negated}
		for _, it := range items {
			n.Values = append(n.Values, it.text)
			n.Kinds = append(n.Kinds, it.kind)
		}
		return n, true
	case *betweenCond:
		col, ok := subjectColumn(t.subject)
		if !ok {
			return nil, false
		}
		lo, ok1 := t.low.(*litNode)
		hi, ok2 := t.high.(*litNode)
		if !ok1 || !ok2 {
			return nil, false
		}
		lk, ok1 := litKindOf(lo.v)
		hk, ok2 := litKindOf(hi.v)
		if !ok1 || !ok2 {
			return nil, false
		}
		return &BetweenNode{
			Column: col, Low: lo.v.String(), High: hi.v.String(),
			LowKind: lk, HighKind: hk, Negated: t.negated,
		}, true
	case *likeCond:
		col, ok := subjectColumn(t.subject)
		if !ok || t.re == nil || t.fold {
			return nil, false
		}
		return &LikeNode{
			Column: col, Pattern: t.pattern, Negated: t.negated,
			Escaped: strings.Contains(t.pattern, `\`),
		}, true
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

// ConjunctExprs splits the expression at its top-level ANDs into standalone
// expressions, each of which a source may translate or leave to the engine on
// its own. The conjunction of the parts is the whole.
func (e *Expr) ConjunctExprs() []*Expr {
	var out []*Expr
	var walk func(c condition)
	walk = func(c condition) {
		if a, ok := c.(*andCond); ok {
			walk(a.l)
			walk(a.r)
			return
		}
		out = append(out, &Expr{root: c, text: e.text})
	}
	walk(e.root)
	return out
}
