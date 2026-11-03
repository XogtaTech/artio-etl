package predicate

import "strconv"

// Filter simplification, following Catalyst's BooleanSimplification and
// SimplifyBinaryComparison.
//
// Two things justify the rewrite in a filter context specifically. First, De
// Morgan and operator negation hold under SQL's three-valued logic: NOT(a > 5)
// and a <= 5 both answer UNKNOWN for a null a, so neither changes which rows
// survive. Second — and this is the one that looks wrong until it is stated —
// a filter keeps a row only when the predicate answers TRUE, so FALSE and
// UNKNOWN are indistinguishable to it. That is what lets an unsatisfiable
// conjunction be reported as AlwaysFalse even though `a = 1 AND a = 2` is
// strictly UNKNOWN rather than FALSE when a is null.

// Tri is what a filter answers before any row is read.
type Tri int

const (
	// Unknown: the filter depends on the row, which is the usual answer.
	Unknown Tri = iota
	// AlwaysTrue: every row passes, so the filter can be dropped.
	AlwaysTrue
	// AlwaysFalse: no row can pass, so the read can be skipped entirely.
	AlwaysFalse
)

// Simplify rewrites a filter into an equivalent one that translators can push
// more of, and reports when the whole filter is decidable without a row.
//
// The returned node is meaningful only when the answer is Unknown; the other
// two answers describe the filter completely.
func Simplify(n FilterNode) (FilterNode, Tri) {
	if n == nil {
		return nil, AlwaysTrue
	}
	switch t := n.(type) {
	case *NotNode:
		return Simplify(negate(t.Child))
	case *AndNode:
		l, lt := Simplify(t.Left)
		r, rt := Simplify(t.Right)
		if lt == AlwaysFalse || rt == AlwaysFalse {
			return nil, AlwaysFalse
		}
		if lt == AlwaysTrue {
			return r, rt
		}
		if rt == AlwaysTrue {
			return l, lt
		}
		combined := &AndNode{Left: l, Right: r}
		if unsatisfiable(andConjuncts(combined)) {
			return nil, AlwaysFalse
		}
		return combined, Unknown
	case *OrNode:
		l, lt := Simplify(t.Left)
		r, rt := Simplify(t.Right)
		if lt == AlwaysTrue || rt == AlwaysTrue {
			return nil, AlwaysTrue
		}
		if lt == AlwaysFalse {
			return r, rt
		}
		if rt == AlwaysFalse {
			return l, lt
		}
		return &OrNode{Left: l, Right: r}, Unknown
	}
	return n, Unknown
}

// negate pushes a NOT inward, which is what turns it into something a
// translator can render: a negated leaf is a comparison with a flipped
// operator or a leaf's own Negated flag, where NOT wrapped around a subtree
// often is not renderable at all.
func negate(n FilterNode) FilterNode {
	switch t := n.(type) {
	case *NotNode:
		return t.Child // double negation
	case *AndNode:
		return &OrNode{Left: negate(t.Left), Right: negate(t.Right)}
	case *OrNode:
		return &AndNode{Left: negate(t.Left), Right: negate(t.Right)}
	case *CompareNode:
		c := *t
		c.Op = flipOp(t.Op)
		return &c
	case *NullNode:
		return &NullNode{Column: t.Column, Negated: !t.Negated}
	case *InNode:
		return &InNode{Column: t.Column, Values: t.Values, Kinds: t.Kinds, Negated: !t.Negated}
	case *BetweenNode:
		c := *t
		c.Negated = !t.Negated
		return &c
	case *LikeNode:
		c := *t
		c.Negated = !t.Negated
		return &c
	}
	return &NotNode{Child: n}
}

func flipOp(op string) string {
	switch op {
	case "=":
		return "!="
	case "!=":
		return "="
	case ">":
		return "<="
	case ">=":
		return "<"
	case "<":
		return ">="
	case "<=":
		return ">"
	}
	return op
}

// andConjuncts flattens a FilterNode tree at its top-level ANDs. The package's
// own conjunctsOf walks the internal condition tree; this walks the exported
// view, which is what Simplify rebuilds.
func andConjuncts(n FilterNode) []FilterNode {
	if a, ok := n.(*AndNode); ok {
		return append(andConjuncts(a.Left), andConjuncts(a.Right)...)
	}
	return []FilterNode{n}
}

// unsatisfiable reports whether a conjunction cannot be satisfied by any row.
//
// Only the contradictions this tree can prove from literals: two different
// equalities on one column, an equality and its own negation, a null test
// against its opposite, and numeric ranges that do not meet. Anything it
// cannot prove it leaves alone, because a wrong answer here skips a read.
func unsatisfiable(conjuncts []FilterNode) bool {
	type bounds struct {
		eq        *eqLit
		neq       map[eqLit]bool
		lo, hi    *float64
		loEq      bool
		hiEq      bool
		isNull    bool
		isNotNull bool
	}
	byCol := map[string]*bounds{}
	get := func(c string) *bounds {
		b, ok := byCol[c]
		if !ok {
			b = &bounds{neq: map[eqLit]bool{}}
			byCol[c] = b
		}
		return b
	}

	for _, n := range conjuncts {
		switch t := n.(type) {
		case *NullNode:
			b := get(t.Column)
			if t.Negated {
				b.isNotNull = true
			} else {
				b.isNull = true
			}
		case *CompareNode:
			b := get(t.Column)
			l := eqLit{t.LitKind, t.Lit}
			switch t.Op {
			case "=":
				if b.eq != nil && differentLiterals(*b.eq, l) {
					return true // a = 1 AND a = 2
				}
				b.eq = &l
			case "!=":
				b.neq[l] = true
			}
			if !t.IsNum {
				continue
			}
			f, err := strconv.ParseFloat(t.Lit, 64)
			if err != nil {
				continue
			}
			switch t.Op {
			case ">", ">=":
				if b.lo == nil || f > *b.lo {
					v := f
					b.lo, b.loEq = &v, t.Op == ">="
				}
			case "<", "<=":
				if b.hi == nil || f < *b.hi {
					v := f
					b.hi, b.hiEq = &v, t.Op == "<="
				}
			}
		}
	}

	for _, b := range byCol {
		if b.isNull && b.isNotNull {
			return true // a IS NULL AND a IS NOT NULL
		}
		if b.eq != nil && b.neq[*b.eq] {
			return true // a = 1 AND a != 1
		}
		if b.lo != nil && b.hi != nil {
			if *b.lo > *b.hi {
				return true // a > 5 AND a < 3
			}
			// Equal bounds meet only when both are inclusive.
			if *b.lo == *b.hi && !(b.loEq && b.hiEq) {
				return true // a > 5 AND a < 5, or a >= 5 AND a < 5
			}
		}
	}
	return false
}

// eqLit is a literal an equality compares against.
type eqLit struct {
	kind LitKind
	text string
}

// differentLiterals reports whether no value can equal both literals. The
// column's type is not known here, and the type decides what equal means: a
// timestamp column equals both '2026-05-01' and '2026-05-01 00:00:00'. So two
// numbers differ when their values do, two strings differ only when neither
// could be read as another type, and anything mixed is left alone.
func differentLiterals(x, y eqLit) bool {
	switch {
	case x.kind.IsNumeric() && y.kind.IsNumeric():
		fx, e1 := strconv.ParseFloat(x.text, 64)
		fy, e2 := strconv.ParseFloat(y.text, 64)
		return e1 == nil && e2 == nil && fx != fy
	case x.kind == LitString && y.kind == LitString:
		return x.text != y.text && plainText(x.text) && plainText(y.text)
	}
	return false
}

// plainText: a string no other column type would read as itself.
func plainText(s string) bool {
	if _, ok := parseTimestamp(s); ok {
		return false
	}
	if _, ok := parseDate(s); ok {
		return false
	}
	if _, ok := parseFloatText(s); ok {
		return false
	}
	_, isBool := parseBoolText(s)
	return !isBool
}
