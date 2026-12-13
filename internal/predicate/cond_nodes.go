package predicate

import (
	"fmt"

	"github.com/xogtatech/artio-etl/internal/frame"
)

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
	cache   patCache[*likeMatcher]
	m       *likeMatcher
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
	if c.m != nil {
		return c.test(v), nil
	}
	pv, err := c.patNode.value(row, index)
	if err != nil {
		return tvFalse, err
	}
	if v.Null || pv.Null {
		return tvUnknown, nil
	}
	lm, err := c.cache.get(pv.String(), func(p string) (*likeMatcher, error) { return compileLike(p, c.fold, c.esc) })
	if err != nil {
		return tvFalse, asEvalErr(err)
	}
	return truthOf(lm.match(v.String()) != c.negated), nil
}

func (c *likeCond) test(v frame.Value) truth {
	if v.Null {
		return tvUnknown
	}
	matched := c.m.match(v.String())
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

func literalTextOf(n valueNode) (string, bool) {
	lit, ok := n.(*litNode)
	if !ok || lit.v.Null {
		return "", false
	}
	return lit.v.String(), true
}
