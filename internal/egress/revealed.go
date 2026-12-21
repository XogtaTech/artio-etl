package egress

import (
	"fmt"
	"strings"

	"github.com/xogtatech/artio-etl/internal/contract"
)

// generated are the names a generator gives its columns when the document
// names none: every name the function can give, since whether a column
// holds an array or a map is not declared.
var generated = map[string][]string{
	"explode":          {"col", "key", "value"},
	"explode_outer":    {"col", "key", "value"},
	"posexplode":       {"pos", "col", "key", "value"},
	"posexplode_outer": {"pos", "col", "key", "value"},
}

// Which output columns carry revealed values.
//
// A revealed column is clear from the read on, so everything computed from
// it is clear too. The tracking follows the document, not the data, and errs
// towards "revealed": a column is revealed when
//
//   - its block reveals it, or it reads the same source column as one the
//     block reveals (the source column is clear once read);
//   - a transform takes a revealed column as an argument;
//   - a generator expands a revealed column (every generated column);
//   - a join passes it through from either side, a USING key is revealed on
//     either side, or an alias renames a revealed column (both names count);
//   - a grouping keys on it, or aggregates it (any aggregate, count
//     included).
//
// Filters, HAVING, window ordering and partitioning, semi or anti join keys
// and the like decide which rows survive, how many and in what order, and
// carry no value of the column, so they do not make a column revealed. They
// are an oracle on the clear value all the same, and decides.go refuses a
// revealed column in any of them for a protected destination.
//
// Names are compared case-insensitively. When a generated column's name
// cannot be worked out, every column of the block counts as revealed.

// Column is one revealed output column and the reveal it carries.
type Column struct {
	Name string `json:"name"`
	// From is the revealed column it was computed from, when that is not
	// the column itself.
	From       string `json:"from,omitempty"`
	Class      string `json:"class"`
	Protection string `json:"protection"`
	// Every is set when the column is the wildcard: every column of Node.
	Every bool   `json:"every,omitempty"`
	Node  string `json:"node,omitempty"`
}

func (c Column) String() string {
	if c.Every {
		return fmt.Sprintf("every column of %q (%s, revealed from %s in %q, expanded by a generator whose columns cannot be named)",
			c.Node, c.Class, c.Protection, c.From)
	}
	if c.From != "" && !strings.EqualFold(c.From, c.Name) {
		return fmt.Sprintf("%q (%s, revealed from %s, computed from %q)", c.Name, c.Class, c.Protection, c.From)
	}
	return fmt.Sprintf("%q (%s, revealed from %s)", c.Name, c.Class, c.Protection)
}

// origin is what a revealed column was revealed from.
type origin struct {
	column, class, protection string
}

// node is the revealed columns of one node, by lower-cased name.
type node struct {
	name  string
	cols  map[string]origin
	shown map[string]string // lower-cased -> declared spelling
	order []string
	// every is set when every column of the node is revealed.
	every *origin
}

func newNode(name string) *node {
	return &node{name: name, cols: map[string]origin{}, shown: map[string]string{}}
}

func (n *node) add(name string, o origin) {
	k := strings.ToLower(name)
	if _, ok := n.cols[k]; ok {
		return
	}
	n.cols[k] = o
	n.shown[k] = name
	n.order = append(n.order, k)
}

func (n *node) get(name string) (origin, bool) {
	if n == nil {
		return origin{}, false
	}
	if n.every != nil {
		return *n.every, true
	}
	o, ok := n.cols[strings.ToLower(name)]
	return o, ok
}

func (n *node) list() []Column {
	if n == nil {
		return nil
	}
	if n.every != nil {
		return []Column{{Every: true, Node: n.name, From: n.every.column, Class: n.every.class, Protection: n.every.protection}}
	}
	out := make([]Column, 0, len(n.order))
	for _, k := range n.order {
		o := n.cols[k]
		out = append(out, Column{Name: n.shown[k], From: o.column, Class: o.class, Protection: o.protection})
	}
	return out
}

// Nodes are the revealed columns of every block and join.
type Nodes map[string]*node

// Columns lists a node's revealed columns, in the order they were found.
func (n Nodes) Columns(name string) []Column { return n[name].list() }

// Revealed works out which output columns of every block and join carry
// revealed values.
func Revealed(doc *contract.Document) Nodes {
	nodes := Nodes{}
	for _, b := range doc.Pipeline.Blocks {
		nodes[b.Name] = revealedBlock(b)
	}
	// Joins are declared in dependency order: a join reads blocks or the
	// joins before it.
	for _, j := range doc.Pipeline.Joins {
		nodes[j.Name] = revealedJoin(j, nodes[j.Left], nodes[j.Right])
	}
	return nodes
}

func revealedBlock(b contract.Block) *node {
	n, _ := revealedBlockScope(b)
	return n
}

// revealedBlockScope is the block's revealed output, and every name a
// position inside the block (a filter, a window, the generator, a quality
// rule) can use for a revealed value: the source names, every computed or
// renamed output, kept or not, and the generated columns.
func revealedBlockScope(b contract.Block) (n, scope *node) {
	n = newNode(b.Name)
	scope = newNode(b.Name)
	// The source columns the block reveals: clear once read, whichever
	// column of the block reads them.
	src := map[string]origin{}
	for _, c := range b.Columns {
		if c.Reveal != nil {
			src[strings.ToLower(c.Name)] = origin{column: c.Name, class: c.Reveal.Class, protection: c.Reveal.Protection}
		}
	}
	if len(src) == 0 {
		return n, scope
	}
	kept := false
	for _, c := range b.Columns {
		kept = kept || c.Keep
	}
	// A transform may name a column of the block by its source name or its
	// output name; both are looked up.
	byOutput := map[string]origin{}
	taint := func(c contract.Column) (origin, bool) {
		if o, ok := src[strings.ToLower(c.Name)]; ok {
			return o, true
		}
		if c.Transform == nil {
			return origin{}, false
		}
		for _, a := range c.Transform.Args {
			if a.Kind != "column" {
				continue
			}
			ref, _ := a.Value.(string)
			if o, ok := src[strings.ToLower(ref)]; ok {
				return o, true
			}
			if o, ok := byOutput[strings.ToLower(ref)]; ok {
				return o, true
			}
		}
		return origin{}, false
	}
	// Twice, so a transform naming a later column's output is seen.
	for pass := 0; pass < 2; pass++ {
		for _, c := range b.Columns {
			if o, ok := taint(c); ok {
				byOutput[strings.ToLower(c.Output())] = o
			}
		}
	}
	for _, c := range b.Columns {
		if o, ok := src[strings.ToLower(c.Name)]; ok {
			scope.add(c.Name, o)
		}
	}
	for _, c := range b.Columns {
		if o, ok := byOutput[strings.ToLower(c.Output())]; ok {
			scope.add(c.Output(), o)
		}
	}
	for _, c := range b.Columns {
		if !c.Keep && kept {
			continue
		}
		if o, ok := byOutput[strings.ToLower(c.Output())]; ok {
			n.add(c.Output(), o)
		}
	}
	if g := b.Generator; g != nil {
		o, ok := n.get(g.Column)
		if !ok {
			o, ok = byOutput[strings.ToLower(g.Column)]
		}
		if ok {
			names := g.As
			if len(names) == 0 {
				names = generated[g.Fn]
			}
			if len(names) == 0 {
				// inline names its columns after the struct's fields, which
				// the document does not declare.
				n.every = &o
				scope.every = &o
				return n, scope
			}
			for _, name := range names {
				n.add(name, o)
				scope.add(name, o)
			}
		}
	}
	return n, scope
}

func revealedJoin(j contract.Join, left, right *node) *node {
	n := newNode(j.Name)
	every := func(o *origin) bool {
		if o != nil {
			n.every = o
			return true
		}
		return false
	}
	twoSided := j.Right != "" && j.Type != "semi" && j.Type != "anti"
	if j.Grouping() {
		// Only the keys and the aggregates leave a grouping.
		in := newNode(j.Name)
		if left != nil && left.every != nil {
			in.every = left.every
		} else if twoSided && right != nil && right.every != nil {
			in.every = right.every
		}
		if in.every == nil {
			copyInto(in, left)
			if twoSided {
				copyInto(in, right)
			}
		}
		for _, k := range j.GroupBy {
			if o, ok := in.get(k); ok {
				n.add(k, o)
			}
		}
		for _, a := range j.Aggregates {
			o, ok := in.get(a.Column)
			if !ok {
				for _, arg := range a.Args {
					if ref, isCol := arg.Value.(string); arg.Kind == "column" && isCol {
						if o, ok = in.get(ref); ok {
							break
						}
					}
				}
			}
			if ok {
				n.add(a.OutputName(), o)
			}
		}
		return n
	}
	if left != nil && every(left.every) {
		return n
	}
	if twoSided && right != nil && every(right.every) {
		return n
	}
	copyInto(n, left)
	if twoSided {
		copyInto(n, right)
		// A USING key leaves the join once, with the left side's value,
		// which equals the right side's wherever the rows matched.
		for _, k := range j.Using {
			if o, ok := right.get(k); ok {
				n.add(k, o)
			}
		}
	}
	// An alias renames; both names are kept, which can only over-count.
	for _, a := range j.Aliases {
		if o, ok := n.get(a.Column); ok {
			n.add(a.As, o)
		}
	}
	return n
}

func copyInto(dst, src *node) {
	if src == nil {
		return
	}
	for _, k := range src.order {
		dst.add(src.shown[k], src.cols[k])
	}
}
