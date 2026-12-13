package predicate

import (
	"errors"
	"fmt"
	"strings"

	"github.com/ajitpratap0/GoSQLX/pkg/sql/ast"

	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/transforms"
)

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
		f, _ := values[0].AsApproximate()
		values[0] = frame.Float(f)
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
		case aggregateNames[name] && (!transforms.Known(name) || transforms.WindowKnown(name)):
			return nil, fmt.Errorf(
				"UNSUPPORTED_FILTER: %q is an aggregate; aggregates cannot run inside a row filter", v.Name)
		case !transforms.Known(name):
			if why, ok := transforms.Refused(name); ok {
				return nil, fmt.Errorf("UNKNOWN_TRANSFORM: %s is not supported: %s", v.Name, why)
			}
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
