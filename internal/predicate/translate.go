package predicate



// The pushdown surface: operations over a compiled filter tree that source
// translators need. Splitting routes conjuncts independently; column and
// intolerance classification decide WHERE each conjunct can go; rendering
// produces the text a source re-compiles.

import (
	"fmt"
	"strings"
)

// Conjuncts splits the expression at its top-level ANDs. A filter declared as
// `a > 1 AND b = 2` yields two independent conditions, which lets the planner
// route each to its own destination instead of refusing because the parts
// belong to different tables.
func (e *Expr) Conjuncts() []FilterNode {
	return conjunctsOf(e.root)
}

func conjunctsOf(c condition) []FilterNode {
	n, ok := asFilterNode(c)
	if !ok {
		return nil
	}
	if a, isAnd := n.(*AndNode); isAnd {
		out := append(conjunctsOfNode(a.Left), conjunctsOfNode(a.Right)...)
		return out
	}
	return []FilterNode{n}
}

func conjunctsOfNode(n FilterNode) []FilterNode {
	if a, isAnd := n.(*AndNode); isAnd {
		return append(conjunctsOfNode(a.Left), conjunctsOfNode(a.Right)...)
	}
	return []FilterNode{n}
}

// ColumnsOf lists the columns one filter-tree node reads.
func ColumnsOf(n FilterNode) []string {
	var out []string
	collectColumns(n, &out)
	return out
}

func collectColumns(n FilterNode, out *[]string) {
	switch t := n.(type) {
	case *AndNode:
		collectColumns(t.Left, out)
		collectColumns(t.Right, out)
	case *OrNode:
		collectColumns(t.Left, out)
		collectColumns(t.Right, out)
	case *NotNode:
		collectColumns(t.Child, out)
	case *CompareNode:
		*out = append(*out, t.Column)
	case *NullNode:
		*out = append(*out, t.Column)
	case *InNode:
		*out = append(*out, t.Column)
	case *BetweenNode:
		*out = append(*out, t.Column)
	case *LikeNode:
		*out = append(*out, t.Column)
	}
}

// RenderNode renders one filter-tree node back to SQL text, so a routed
// conjunct can travel as text and be recompiled by the source.
func RenderNode(n FilterNode) (string, error) {
	return renderNode(n)
}

// IsNullIntolerant reports whether a null operand makes this expression
// UNKNOWN — and therefore whether evaluating it over null-padded rows always
// filters them. Comparisons, IN, LIKE and BETWEEN are intolerant; the null
// tests exist precisely to observe nulls; OR tolerates unless every branch
// is intolerant; NOT inherits.
//
// This is what lets a predicate reach the far side of an outer join: padded
// rows would fail it anyway, so pruning them early changes nothing.
func IsNullIntolerant(n FilterNode) bool {
	switch t := n.(type) {
	case *AndNode:
		return IsNullIntolerant(t.Left) && IsNullIntolerant(t.Right)
	case *OrNode:
		// An OR survives when either branch is satisfied; a satisfied branch
		// proves nothing about null behaviour. Conservative by design.
		return false
	case *NotNode:
		return IsNullIntolerant(t.Child)
	case *NullNode:
		return false
	case *CompareNode, *InNode, *BetweenNode, *LikeNode:
		return true
	}
	return false
}

var _ = fmt.Sprintf
var _ = strings.TrimSpace
