package predicate

import (
	"fmt"
	"sort"
	"strings"

	"github.com/xogtatech/artio-etl/internal/frame"
)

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
		if !ok || t.m == nil || t.fold {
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
