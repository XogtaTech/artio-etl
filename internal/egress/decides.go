package egress

import (
	"fmt"
	"regexp"
	"strings"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/predicate"
	"github.com/xogtatech/artio-etl/internal/quality"
)

// Revealed columns that decide rows.
//
// A destination that receives no revealed column can still learn a clear
// value from which rows it receives, how many, or in what order: a filter on
// a card number that keeps the rows of one issuer, a semi join on it, a rank
// ordered by it, a count of groups keyed on it. Each of those runs in the
// engine, on the clear value. So a revealed column (as Revealed follows it:
// its source name, a rename, anything computed from it, a join's pass
// through) in any of these positions is recorded against every destination
// downstream, and a protected destination is refused, naming the column and
// the position:
//
//   - a block's filter, the window partitionBy or orderBy of any of its
//     columns, its generator (how many rows a value expands to), and its
//     quality gate's rules unless the gate only warns (a rule that
//     quarantines decides which rows leave; one that fails decides whether
//     any do);
//   - a join's USING key (inner, outer, semi or anti alike), filter, GROUP
//     BY key, DISTINCT aggregate and HAVING;
//   - a target's own quality rules;
//   - a when guard that counts the rows of a node a revealed column decided.
//
// The positions are read from the document, never from data. A predicate is
// read by the engine's own compiler (predicate.Compile, which every filter,
// HAVING and quality rule runs through), and its uses are the columns that
// compile evaluates: a comment, a string literal, a quoted identifier with
// its doubled quotes, a backslash escape and a qualified name are read
// exactly as the run reads them, never by a pattern that could pair a quote
// differently. Names are compared without case. A predicate the engine
// cannot compile is not guessed at: every revealed column in reach counts,
// and the position says so. A permitted destination is unaffected.

// Use is a revealed column in a position that decides which rows a
// destination receives, how many, or in what order.
type Use struct {
	// Column is the name the position uses.
	Column string `json:"column"`
	// From is the revealed column it was computed from, when that is not
	// the column itself.
	From       string `json:"from,omitempty"`
	Class      string `json:"class"`
	Protection string `json:"protection"`
	// Position names what the column decides there: filter, having, join
	// key, group by, distinct, window partitionBy, window orderBy,
	// generator, quality rule or when guard.
	Position string `json:"position"`
	// Pointer is the position in the document.
	Pointer string `json:"pointer"`
}

func (u Use) String() string {
	from := ""
	if u.From != "" && !strings.EqualFold(u.From, u.Column) {
		from = fmt.Sprintf(", computed from %q", u.From)
	}
	return fmt.Sprintf("%q (%s, revealed from %s%s) in the %s at %s", u.Column, u.Class, u.Protection, from, u.Position, u.Pointer)
}

func use(name string, o origin, position, ptr string) Use {
	return Use{Column: name, From: o.column, Class: o.class, Protection: o.protection, Position: position, Pointer: ptr}
}

// placeholder is a run parameter's ${name}. Its value is not known here: it
// is read as a NULL literal, and the run, which substitutes a block filter's
// placeholders as text, answers egress again for the filter it compiles
// (runner.Run).
var placeholder = regexp.MustCompile(`\$\{[A-Za-z_][A-Za-z0-9_]*\}`)

// mentioned lists the revealed names of scope that the engine evaluates when
// it compiles text. why is set, and every revealed name of scope listed, when
// the engine cannot compile it.
func mentioned(text string, scope *node) (names []usedName, why string) {
	if scope == nil {
		return nil, ""
	}
	e, err := predicate.Compile(placeholder.ReplaceAllString(text, "NULL"))
	if err != nil {
		why, _, _ = strings.Cut(err.Error(), "\n")
		return everyRevealed(scope), strings.TrimSpace(why)
	}
	seen := map[string]bool{}
	for _, c := range e.Columns() {
		k := strings.ToLower(c)
		if seen[k] {
			continue
		}
		seen[k] = true
		if o, ok := scope.get(c); ok {
			names = append(names, usedName{c, o})
		}
	}
	return names, ""
}

// everyRevealed is every revealed name of scope.
func everyRevealed(scope *node) []usedName {
	if scope.every != nil {
		return []usedName{{scope.every.column, *scope.every}}
	}
	out := make([]usedName, 0, len(scope.order))
	for _, k := range scope.order {
		out = append(out, usedName{scope.shown[k], scope.cols[k]})
	}
	return out
}

// mentions are the uses text makes at position.
func mentions(text string, scope *node, position, ptr string) []Use {
	names, why := mentioned(text, scope)
	if why != "" {
		position += fmt.Sprintf(", which the engine cannot read (%s), so every revealed column in reach counts,", why)
	}
	out := make([]Use, 0, len(names))
	for _, m := range names {
		out = append(out, use(m.name, m.o, position, ptr))
	}
	return out
}

type usedName struct {
	name string
	o    origin
}

// union is a node holding every revealed column of the nodes given.
func union(name string, ns ...*node) *node {
	u := newNode(name)
	for _, n := range ns {
		if n == nil {
			continue
		}
		if n.every != nil && u.every == nil {
			u.every = n.every
		}
		copyInto(u, n)
	}
	return u
}

// gates reports whether a quality gate's rules decide rows: every policy
// does but warn.
func gates(q *quality.Spec) bool { return q != nil && q.OnFailure != "warn" }

func qualityUses(q *quality.Spec, scope *node, ptr string) []Use {
	if !gates(q) {
		return nil
	}
	var out []Use
	for i, r := range q.Columns {
		if o, ok := scope.get(r.Column); ok {
			out = append(out, use(r.Column, o, "quality rule", fmt.Sprintf("%s/quality/columns/%d/column", ptr, i)))
		}
	}
	for i, r := range q.Rows {
		out = append(out, mentions(r.Expression, scope, "quality rule", fmt.Sprintf("%s/quality/rows/%d", ptr, i))...)
	}
	return out
}

// Decisions are the uses that decide each node's rows, its own and every
// one upstream of it.
type Decisions map[string][]Use

// guarded records a when guard counting the rows of a node a revealed column
// decided: whether the guarded work runs is decided by it too.
func guarded(d Decisions, kind, dataframe, ptr string) []Use {
	if kind != "rowCount" {
		return nil
	}
	var out []Use
	for _, u := range d[dataframe] {
		u.Position = fmt.Sprintf("when guard, through the rows of %q that its %s at %s decides", dataframe, u.Position, u.Pointer)
		u.Pointer = ptr
		out = append(out, u)
	}
	return out
}

// Decided works out, for every block and join, which revealed columns decide
// its rows.
func Decided(doc *contract.Document) Decisions {
	out := Decisions{}
	nodes := Nodes{}
	for i, b := range doc.Pipeline.Blocks {
		n, scope := revealedBlockScope(b)
		nodes[b.Name] = n
		ptr := fmt.Sprintf("/pipeline/blocks/%d", i)
		var uses []Use
		for j, f := range b.Filters {
			uses = append(uses, mentions(f, scope, "filter", fmt.Sprintf("%s/filters/%d", ptr, j))...)
		}
		for j, c := range b.Columns {
			if c.Transform == nil || c.Transform.Window == nil {
				continue
			}
			w := c.Transform.Window
			wptr := fmt.Sprintf("%s/columns/%d/transform/window", ptr, j)
			for k, p := range w.PartitionBy {
				if o, ok := scope.get(p); ok {
					uses = append(uses, use(p, o, "window partitionBy", fmt.Sprintf("%s/partitionBy/%d", wptr, k)))
				}
			}
			for k, ord := range w.OrderBy {
				if o, ok := scope.get(ord.Column); ok {
					uses = append(uses, use(ord.Column, o, "window orderBy", fmt.Sprintf("%s/orderBy/%d", wptr, k)))
				}
			}
		}
		if g := b.Generator; g != nil {
			if o, ok := scope.get(g.Column); ok {
				uses = append(uses, use(g.Column, o, "generator", ptr+"/generator/column"))
			}
		}
		uses = append(uses, qualityUses(b.Quality, scope, ptr)...)
		if b.When != nil {
			uses = append(uses, guarded(out, b.When.Kind, b.When.Dataframe, ptr+"/when")...)
		}
		out[b.Name] = uses
	}
	for i, j := range doc.Pipeline.Joins {
		left, right := nodes[j.Left], nodes[j.Right]
		n := revealedJoin(j, left, right)
		nodes[j.Name] = n
		in := union(j.Name, left, right)
		ptr := fmt.Sprintf("/pipeline/joins/%d", i)
		var uses []Use
		uses = append(uses, out[j.Left]...)
		if j.Right != "" {
			uses = append(uses, out[j.Right]...)
		}
		for k, key := range j.Using {
			if o, ok := in.get(key); ok {
				uses = append(uses, use(key, o, "join key", fmt.Sprintf("%s/using/%d", ptr, k)))
			}
		}
		// A filter may name an alias the join gives, as well as its inputs.
		filterScope := union(j.Name, in, n)
		for k, f := range j.Filters {
			uses = append(uses, mentions(f, filterScope, "filter", fmt.Sprintf("%s/filters/%d", ptr, k))...)
		}
		for k, key := range j.GroupBy {
			if o, ok := in.get(key); ok {
				uses = append(uses, use(key, o, "group by", fmt.Sprintf("%s/groupBy/%d", ptr, k)))
			}
		}
		for k, a := range j.Aggregates {
			if !a.Distinct {
				continue
			}
			if o, ok := in.get(a.Column); ok {
				uses = append(uses, use(a.Column, o, "distinct", fmt.Sprintf("%s/aggregates/%d", ptr, k)))
			}
		}
		for k, h := range j.Having {
			uses = append(uses, mentions(h, filterScope, "having", fmt.Sprintf("%s/having/%d", ptr, k))...)
		}
		if j.When != nil {
			uses = append(uses, guarded(out, j.When.Kind, j.When.Dataframe, ptr+"/when")...)
		}
		out[j.Name] = uses
	}
	return out
}

// targetUses are the uses that decide a target's rows: its block's, its own
// quality rules', and its when guard's.
func targetUses(d Decisions, nodes Nodes, t contract.Target, ptr string) []Use {
	uses := append([]Use(nil), d[t.Block]...)
	uses = append(uses, qualityUses(t.Quality, nodes[t.Block], ptr)...)
	if t.When != nil {
		uses = append(uses, guarded(d, t.When.Kind, t.When.Dataframe, ptr+"/when")...)
	}
	return uses
}
