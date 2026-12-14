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
	"fmt"
	"strings"

	"github.com/ajitpratap0/GoSQLX/pkg/gosqlx"
	"github.com/ajitpratap0/GoSQLX/pkg/sql/ast"

	"github.com/xogtatech/artio-etl/internal/frame"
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
			lm, err := compileLike(text, fold, 0)
			if err != nil {
				return nil, err
			}
			// The SQL pattern is kept verbatim: source pushdown translates
			// LIKE back into the dialect's own form.
			return &likeCond{
				subject: subject, m: lm, pattern: text, negated: v.Not, fold: fold,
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
