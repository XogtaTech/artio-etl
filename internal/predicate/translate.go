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
//
// Only the conjuncts that have a translatable shape are returned: a part with
// arithmetic, a function or a column-to-column comparison is not here, because
// a router cannot move what it cannot name. Dropping one is sound for every
// caller, since the filter itself still applies in full where it was declared;
// the parts returned are only ever a way to prune earlier.
func (e *Expr) Conjuncts() []FilterNode {
	var out []FilterNode
	for _, part := range e.ConjunctExprs() {
		if n, ok := asFilterNode(part.root); ok {
			out = append(out, n)
		}
	}
	return out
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
	return renderNode(n, true)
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
