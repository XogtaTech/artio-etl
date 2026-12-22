package plan

import (
	"fmt"
	"runtime"
	"strings"

	"github.com/xogtatech/artio-etl/internal/execute"

	"github.com/xogtatech/artio-etl/internal/aggregate"
	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/guards"
	"github.com/xogtatech/artio-etl/internal/joins"
	"github.com/xogtatech/artio-etl/internal/predicate"
)

// plan decides, before a row is read, which nodes have to be materialised.
//
// A stream can be handed to exactly one consumer and only where that consumer
// can take one, so the decision cannot be made as the run goes: by the time a
// second consumer appears the first has already drained it. Deciding up front
// also means a pipeline that cannot stream fails no differently from before —
// it simply runs the path it always ran.
//
// A node must be materialised when:
//
//   - a rowCount guard names it, because a guard is evaluated before the node
//     is consumed and a stream does not know its own size until afterwards;
//   - more than one thing reads it;
//   - nothing reads it, since an unconsumed stream leaves a database cursor
//     open and draining it is the simplest way to be sure it closes;
//   - it feeds a join type that has no streaming form, or a target with a
//     quality gate, or a dry run — all of which need the whole thing;
//   - it is a join that groups, because an aggregate cannot emit its first row
//     until it has seen the last one.
//
// The plan also carries every node's schema, derived from the document before
// anything is opened.
//
// A pipeline is a declaration, so its shape is knowable without its data: a
// block's columns are declared, and a join's output follows from its inputs and
// its type. Deriving it up front is worth more than the convenience — a target
// that streams has to commit to a CSV header or a Parquet schema before the
// first batch, and an ambiguous join column or a transform that does not exist
// becomes an error before a database is touched rather than part-way through
// reading it.
type Plan struct {
	Materialise map[string]bool
	// window names the blocks whose projection carries a window function;
	// they read whole-frame, after their source is fully collected.
	Window map[string]bool
	// gen holds the resolved generator of every block that declares one.
	Gen map[string]*execute.GenPlan
	// pushed holds filters collected from downstream joins and passthroughs
	// that reference only one source block's columns — pushed into that
	// block's read so unread rows cost nothing. Keyed by block name.
	Pushed map[string][]string
	// engineOnly holds the conjuncts of downstream filters that reference one
	// block's own plain columns but cannot be written as source filter text
	// (CASE, arithmetic, IS DISTINCT FROM, RLIKE...). They are handed to the
	// scan as compiled predicates: a reader that evaluates in its selection
	// pass (the Iceberg fast reader) runs them there, so late materialisation
	// decodes the other columns only for the rows that pass everything; any
	// other source ignores them, and the node that declared the filter still
	// applies it.
	EngineOnly map[string][]*predicate.Expr
	// scanApplied marks, per join and filter string, the filters whose every
	// conjunct was routed into the left block's read (pushed as source text
	// or handed over as an engine-only predicate). When that read reports it
	// evaluated everything it was given (sources.Streamed.FiltersApplied),
	// a passthrough node need not evaluate those filters again: the rows it
	// receives have passed them. Keyed by join name, indexed as j.Filters.
	ScanApplied map[string][]bool
	// early holds, for a window block read only by one passthrough node, the
	// conjuncts of that node's filters. The ones that name only the block's
	// window columns and its columns passed through untouched can be asked
	// before the block computes its other columns, on rows that will not
	// survive anyway; the node still applies them all.
	Early  map[string][]*predicate.Expr
	Schema map[string][]frame.Field
	// aggIn holds, for a grouping node that can aggregate as a stream, the
	// schema of the rows it groups (the join's output, before the grouping).
	// A node named here is still materialised — its result is the groups — but
	// its input is never held. See execute.StreamAggregate.
	AggIn map[string][]frame.Field
	// streaming is how many joins will run as streams. A chain of streaming
	// joins is already a concurrent pipeline — every stage runs at the same
	// time on a different batch — so the workers *inside* each join stack on
	// top of that, and giving each one a core apiece oversubscribes the machine
	// by the number of stages. See WorkersPerJoin.
	Streaming int
}

// fieldOrigin traces one exposed column back to the block that produced it
// and the name it carries there.
type fieldOrigin struct {
	exposed    string
	block      string
	sourceName string
	side       string // this column's side within the join it last passed through
	// derived marks a column whose value is computed in the block — a
	// transform or a window over the source column — so a predicate on it
	// cannot be pushed to the source under the source column's name. A
	// filter `recency_rank = 1` on a rank over updated_at reached an Iceberg
	// scan as `updated_at = 1` and read nothing, silently.
	derived bool
	// shared marks a column whose path from its block to the current node
	// passes through a node with more than one consumer (a block that feeds a
	// target as well as a join, a self-join, a join read twice). A predicate
	// pushed into that block's read would prune the rows every other consumer
	// sees too: an inner join's inferred `key IS NOT NULL` silently dropped
	// the null-keyed rows of a target reading the same block. Such a column
	// is filtered where it is declared, never at the scan.
	shared bool
}

// FuseEngineFilters switches routing a downstream filter's engine-only
// conjuncts into the scan. The tests turn it off for the reference run.
var FuseEngineFilters = true

// nullKeyPrunable reports the sides of a join whose null-keyed rows cannot
// reach the output, and which may therefore be left unread.
//
// This is deliberately not pushSides, and the difference is not cosmetic. For a
// left join pushSides answers {left}, while the side that can be pruned is
// {right}: a null-keyed left row still reaches the output, padded, so dropping
// it at the scan would lose a row that a row count would then never account
// for. Anti is inverted the same way, and semi prunes both where pushSides
// prunes one.
//
// Measured against Spark 4.2 for every join type before this was written:
//
//	           left null key kept   right null key kept
//	inner            no                   no
//	left             YES                  no
//	right            no                   YES
//	full             YES                  YES
//	semi             no                   no
//	anti             YES                  no
func nullKeyPrunable(t string) map[string]bool {
	switch t {
	case "inner", "semi":
		return map[string]bool{"left": true, "right": true}
	case "left", "anti":
		return map[string]bool{"right": true}
	case "right":
		return map[string]bool{"left": true}
	}
	// A full join pads both sides, so neither can be pruned. Cross and
	// passthrough have no keys to infer from.
	return nil
}

func hasClause(clauses []string, want string) bool {
	for _, c := range clauses {
		if c == want {
			return true
		}
	}
	return false
}

// pushSides names the sides of a join whose rows are preserved. A predicate
// pushes only to a preserved side: pre-pruning an unpreserved side would
// change which null-padded rows survive the join.
func pushSides(t string) map[string]bool {
	switch t {
	case "inner", "cross", "passthrough":
		return map[string]bool{"left": true, "right": true}
	case "left", "semi", "anti":
		return map[string]bool{"left": true}
	case "right":
		return map[string]bool{"right": true}
	}
	return nil // full joins preserve neither side exclusively
}

func Build(doc *contract.Document, dryRun bool) (Plan, error) {
	p := Plan{
		Materialise: map[string]bool{}, Window: map[string]bool{}, Gen: map[string]*execute.GenPlan{},
		Pushed: map[string][]string{}, Schema: map[string][]frame.Field{}, AggIn: map[string][]frame.Field{},
		Early: map[string][]*predicate.Expr{}, EngineOnly: map[string][]*predicate.Expr{},
		ScanApplied: map[string][]bool{},
	}
	blockByName := map[string]contract.Block{}
	for _, b := range doc.Pipeline.Blocks {
		blockByName[b.Name] = b
	}
	uses := map[string]int{}
	// consumers counts every reader of every node up front, because whether a
	// downstream predicate may be pushed into a block's read depends on who
	// else reads that block, and a target or a later join that reads it is
	// declared after the join doing the pushing.
	consumers := map[string]int{}
	for _, j := range doc.Pipeline.Joins {
		consumers[j.Left]++
		if j.Right != "" {
			consumers[j.Right]++
		}
	}
	for _, t := range doc.Pipeline.Targets {
		consumers[t.Block]++
	}

	// belowBlock reports whether a predicate a reader of the block declared,
	// over the block's source columns cols, may be applied to the block's
	// read instead. Not below a limit, which counts the rows as they are
	// before the reader's filter; and below a window only when it names
	// nothing but columns every window of the block partitions by, since a
	// row it drops is then out of whole partitions and no other row's answer
	// moves. Catalyst pushes through Window and Limit by the same rules.
	belowBlock := func(name string, cols ...string) bool {
		b, known := blockByName[name]
		if !known {
			return true
		}
		if b.Limit != nil {
			return false
		}
		for _, c := range b.Columns {
			if c.Transform == nil || c.Transform.Window == nil {
				continue
			}
			for _, col := range cols {
				partitions := false
				for _, by := range c.Transform.Window.PartitionBy {
					if strings.EqualFold(by, col) {
						partitions = true
					}
				}
				if !partitions {
					return false
				}
			}
		}
		return true
	}

	counted := func(g *guards.Guard) {
		if g != nil && g.Kind == "rowCount" {
			p.Materialise[g.Dataframe] = true
		}
	}

	// fieldOrigins tracks which source block each column of every node came
	// from — the bookkeeping that lets a downstream predicate find its way
	// back to one block's scan.
	nodeOrigin := map[string][]fieldOrigin{}
	names := nameCheck{dropped: droppedColumns(doc)}
	for _, b := range doc.Pipeline.Blocks {
		counted(b.When)
		if b.Quality != nil && !GateStreams(b.Quality) {
			p.Materialise[b.Name] = true
		}
		// A generator is resolved first, because it decides which of the
		// block's filters are the source's and which run after the expansion,
		// and what the block's output schema is.
		gp, err := execute.PlanGenerator(b)
		if err != nil {
			return p, err
		}
		if gp != nil {
			p.Gen[b.Name] = gp
		}
		// A block filter references the source's columns by declared name;
		// a typo is a refusal before anything opens.
		for fi, filterText := range b.Filters {
			e, err := predicate.Compile(filterText)
			if err != nil {
				return p, fmt.Errorf("%s: filter %d: %w", b.Name, fi, err)
			}
			declared := map[string]bool{}
			for _, c := range b.Columns {
				declared[strings.ToLower(c.Name)] = true
			}
			if gp != nil {
				// A filter naming a generated column was validated by the
				// generator's plan, against the columns that survive.
				for _, g := range gp.Gen {
					declared[strings.ToLower(g.Name)] = true
				}
			}
			for _, name := range e.Columns() {
				if !declared[strings.ToLower(name)] {
					return p, fmt.Errorf(
						"COLUMN_NOT_FOUND: %s: filter references unknown column %q",
						b.Name, name)
				}
			}
		}
		for _, c := range b.Columns {
			if c.Transform == nil || c.Transform.Window == nil {
				continue
			}
			// A window function needs the whole partition in hand before its
			// first answer exists, so its block reads whole-frame.
			p.Window[b.Name] = true
		}
		fields, err := execute.ProjectedFields(b.Columns)
		if err != nil {
			return p, fmt.Errorf("%s: %w", b.Name, err)
		}
		var origins []fieldOrigin
		kept := execute.KeptColumns(b.Columns)
		for i := range fields {
			origins = append(origins, fieldOrigin{
				exposed: fields[i].Name, block: b.Name, sourceName: fields[i].Name,
				// A revealed column holds a token at the source and the
				// clear value from the read on, so a predicate on it is
				// never pushed to the source either.
				derived: i < len(kept) && (kept[i].Transform != nil || kept[i].Reveal != nil),
				shared:  consumers[b.Name] > 1,
			})
		}
		if gp != nil {
			// The generated columns have no column at the source, so a
			// predicate on one stays in the engine; the columns that repeat
			// are the source's own and a predicate on them commutes with the
			// expansion, so those can still be pushed.
			var out []fieldOrigin
			for _, i := range gp.Keep {
				out = append(out, origins[i])
			}
			for _, g := range gp.Gen {
				out = append(out, fieldOrigin{
					exposed: g.Name, block: b.Name, sourceName: g.Name, derived: true,
					shared: consumers[b.Name] > 1,
				})
			}
			origins, fields = out, gp.Fields
		}
		nodeOrigin[b.Name] = origins
		p.Schema[b.Name] = fields
	}
	for ji, j := range doc.Pipeline.Joins {
		counted(j.When)
		uses[j.Left]++
		if j.Right != "" {
			uses[j.Right]++
		}
		if !StreamableJoin(j.Type) {
			p.Materialise[j.Left] = true
			if j.Right != "" {
				p.Materialise[j.Right] = true
			}
		}
		if j.Grouping() {
			// An aggregate cannot emit its first row until it has seen the
			// last, so a grouped join is held whole. Its schema is derivable
			// all the same — the join's output, with the grouping's applied on
			// top — and deriving it is what makes an aggregate naming a column
			// that does not exist a refusal rather than a failure after the
			// join has already run.
			p.Materialise[j.Name] = true
		}
		left, ok := p.Schema[j.Left]
		if !ok {
			return p, fmt.Errorf("UNKNOWN_INPUT: %q reads %q, which is not produced", j.Name, j.Left)
		}
		var right []frame.Field
		if j.Right != "" {
			if right, ok = p.Schema[j.Right]; !ok {
				return p, fmt.Errorf(
					"UNKNOWN_INPUT: %q reads %q, which is not produced", j.Name, j.Right)
			}
		}
		aliases := map[string]string{}
		for _, a := range j.Aliases {
			aliases[a.Column] = a.As
		}
		fields, err := joins.OutputFields(left, right, joins.Spec{
			Type: joins.Type(j.Type), LeftKeys: j.Using, RightKeys: j.Using, Aliases: aliases,
		})
		if err != nil {
			return p, fmt.Errorf("%s: %w", j.Name, err)
		}
		// The node's filters run on the join's output, before any grouping.
		jptr := fmt.Sprintf("/pipeline/joins/%d", ji)
		for fi, text := range j.Filters {
			if err := names.predicate(j.Name, fmt.Sprintf("%s/filters/%d", jptr, fi), text, fields); err != nil {
				return p, err
			}
		}

		if j.Grouping() {
			specs := make([]aggregate.Spec, len(j.Aggregates))
			for i, a := range j.Aggregates {
				specs[i] = execute.AggregateSpec(a)
			}
			// The node's filters run between the join and the grouping, and
			// HAVING runs after it. Neither changes the shape, so neither
			// appears here.
			if execute.StreamAggregates && StreamableJoin(j.Type) && aggregate.StreamingEligible(fields, j.GroupBy, specs) {
				p.AggIn[j.Name] = fields
			}
			if fields, err = aggregate.OutputFields(fields, j.GroupBy, specs); err != nil {
				return p, fmt.Errorf("%s: %w", j.Name, err)
			}
			// HAVING reads the grouped output.
			for hi, text := range j.Having {
				if err := names.predicate(j.Name, fmt.Sprintf("%s/having/%d", jptr, hi), text, fields); err != nil {
					return p, err
				}
			}
		}
		p.Schema[j.Name] = fields

		// Origins chain through joins: every column carries the block it came
		// from and the side of THIS join it sat on. Downstream filters trace
		// through these to find the one scan that can evaluate them.
		leftChain := nodeOrigin[j.Left]
		var rightChain []fieldOrigin
		if j.Right != "" {
			rightChain = nodeOrigin[j.Right]
		}
		// A column stays shared once any node on its path has another
		// consumer: this join's input being read elsewhere too counts as much
		// as the block's.
		combined := make([]fieldOrigin, 0, len(leftChain)+len(rightChain))
		for _, o := range leftChain {
			combined = append(combined, fieldOrigin{exposed: o.exposed, block: o.block,
				sourceName: o.sourceName, side: "left", derived: o.derived,
				shared: o.shared || consumers[j.Left] > 1})
		}
		for _, o := range rightChain {
			combined = append(combined, fieldOrigin{exposed: o.exposed, block: o.block,
				sourceName: o.sourceName, side: "right", derived: o.derived,
				shared: o.shared || consumers[j.Right] > 1})
		}
		for i := range combined {
			if as, renamed := aliases[combined[i].exposed]; renamed {
				combined[i].exposed = as
			}
		}
		nodeOrigin[j.Name] = combined

		// Constraint inference, Catalyst's InferFiltersFromConstraints applied
		// to the one constraint this contract can always prove: an equi-join
		// key that is null matches nothing. On the sides whose unmatched rows
		// cannot reach the output, those rows need never be read at all, so the
		// constraint becomes a WHERE clause on the source rather than a filter
		// after the transfer.
		//
		// Unlike the filter routing below, this needs no declared filter and
		// applies to a grouping node too: the join happens before the grouping
		// either way.
		if prunable := nullKeyPrunable(j.Type); len(prunable) > 0 {
			for _, k := range j.Using {
				for _, o := range combined {
					if o.sourceName != k && o.exposed != k {
						continue
					}
					if !prunable[o.side] || o.derived || o.shared {
						// A derived key may be non-null where its source is
						// null (coalesce), so the source cannot be pruned. A
						// shared block's null-keyed rows still belong to its
						// other consumers, so it cannot be pruned either.
						continue
					}
					if !belowBlock(o.block, o.sourceName) {
						continue
					}
					clause := o.sourceName + " IS NOT NULL"
					if !hasClause(p.Pushed[o.block], clause) {
						p.Pushed[o.block] = append(p.Pushed[o.block], clause)
					}
				}
			}
		}

		// Route each declared filter's conjuncts independently — Catalyst's
		// conjunct splitting. A conjunct goes to the scan that owns its one
		// referenced column when that side is preserved; an intolerant
		// conjunct (comparison, IN, LIKE, BETWEEN — anything that filters
		// null-padded rows anyway) pushes through any join type. A conjunct
		// on a join key also infers its twin on the far side: equality on
		// cust_id prunes both scans at once.
		if len(j.Filters) > 0 && !j.Grouping() {
			sides := pushSides(j.Type)
			byExposed := map[string]fieldOrigin{}
			for _, o := range combined {
				byExposed[o.exposed] = o
			}
			keySides := map[string][]string{} // join key -> sides it lives on
			for _, k := range j.Using {
				for _, o := range combined {
					if o.sourceName == k || o.exposed == k {
						keySides[k] = append(keySides[k], o.side)
						break
					}
				}
			}

			// routed counts, per filter string, the conjuncts the two loops
			// below hand to the left block's read; total is how many there are.
			routed := make([]int, len(j.Filters))
			total := make([]int, len(j.Filters))
			for fi, filterText := range j.Filters {
				e, err := predicate.Compile(filterText)
				if err != nil {
					continue // compiled again when the run builds source filters
				}
				total[fi] = len(e.ConjunctExprs())
				for _, conjunct := range e.Conjuncts() {
					cols := predicate.ColumnsOf(conjunct)
					if len(cols) == 0 {
						continue
					}

					intolerant := predicate.IsNullIntolerant(conjunct)
					blk := ""
					singleSide := true
					resolvable := true
					sidesSeen := map[string]bool{}
					for _, cn := range cols {
						o, found := byExposed[cn]
						if !found || o.derived || o.shared {
							// A computed column has no source column to
							// filter on, and a shared block's rows are not
							// this join's alone to drop; the predicate runs
							// in the engine.
							resolvable = false
							break
						}
						sidesSeen[o.side] = true
						if blk != "" && blk != o.block {
							singleSide = false
						}
						blk = o.block
					}
					if !resolvable || !singleSide || len(sidesSeen) != 1 {
						continue // spans sides or unresolvable names: local only
					}
					var side string
					for s := range sidesSeen {
						side = s
					}
					// Null-TOLERANT predicates cannot prune a side this join
					// null-pads — padded rows pass them, so early pruning
					// would change which rows survive. Intolerant predicates
					// (comparisons, IN, LIKE, BETWEEN) fail padded rows
					// anyway and push through any join type.
					if !intolerant && !sides[side] {
						continue
					}
					named := make([]string, len(cols))
					for i, cn := range cols {
						named[i] = byExposed[cn].sourceName
					}
					if !belowBlock(blk, named...) {
						continue
					}
					// Simplified before rendering: a NOT wrapped around a
					// subtree often cannot be rendered at all, where the same
					// filter with the NOT pushed to its leaves is a comparison
					// with a flipped operator and pushes cleanly.
					simplified, tri := predicate.Simplify(conjunct)
					if tri != predicate.Unknown {
						// Decidable without a row. Nothing useful to push: the
						// local filter already drops everything or nothing.
						continue
					}
					text, rerr := predicate.RenderNode(simplified)
					if rerr != nil {
						continue
					}
					p.Pushed[blk] = append(p.Pushed[blk], text)
					if blk == j.Left {
						routed[fi]++
					}

					// Join-key inference: a filter on a key column implies the
					// same constraint on the other side, pruning that scan too.
					if len(cols) == 1 {
						if keySides[cols[0]] != nil && strings.HasPrefix(text, cols[0]) {
							for _, o := range combined {
								if o.side != side && (o.sourceName == cols[0]) {
									if !o.shared && belowBlock(o.block, o.sourceName) {
										p.Pushed[o.block] = append(p.Pushed[o.block], text)
									}
									break
								}
							}
						}
					}
				}
			}

			// The conjuncts that cannot be written as source text (CASE,
			// arithmetic, IS DISTINCT FROM, RLIKE, a function call) never
			// reached the loop above. The scan can still evaluate them itself
			// where it selects rows, so a reader that materialises columns
			// late decodes them for the survivors of everything, not of the
			// pushed part only. Only a preserved side takes one (their
			// null behaviour is not known to be tolerant or not), only a
			// block whose rows may be dropped freely (no gate that counts
			// rejects, no limit, no window over the peers), and only over the
			// block's own plain columns.
			for fi, filterText := range j.Filters {
				e, err := predicate.Compile(filterText)
				if err != nil {
					continue
				}
				for _, part := range e.ConjunctExprs() {
					if _, textual := part.SourceText(); textual {
						continue
					}
					cols := part.Columns()
					if len(cols) == 0 {
						continue
					}
					blk, side, ok := "", "", true
					for _, cn := range cols {
						o, found := byExposed[cn]
						if !found || o.derived || o.shared || (blk != "" && (blk != o.block || side != o.side)) {
							ok = false
							break
						}
						blk, side = o.block, o.side
					}
					sb, known := blockByName[blk]
					if !ok || !known || !sides[side] || sb.Quality != nil || sb.Limit != nil || p.Window[blk] {
						continue
					}
					// The scan resolves a name against the source's own columns
					// first, so only a column exposed under its source name (no
					// alias, no transform) is certain to mean the same there.
					unambiguous := true
					for _, cn := range cols {
						found := false
						for _, c := range execute.KeptColumns(sb.Columns) {
							if c.Output() == cn {
								found = c.Alias == "" && c.Transform == nil
								break
							}
						}
						if !found {
							unambiguous = false
							break
						}
					}
					if !unambiguous {
						continue
					}
					if FuseEngineFilters {
						p.EngineOnly[blk] = append(p.EngineOnly[blk], part)
						if blk == j.Left {
							routed[fi]++
						}
					}
				}
			}
			if j.Type == "passthrough" && FuseEngineFilters {
				applied := make([]bool, len(j.Filters))
				for fi := range j.Filters {
					applied[fi] = total[fi] > 0 && routed[fi] == total[fi]
				}
				p.ScanApplied[j.Name] = applied
			}
		}
	}
	for ti, t := range doc.Pipeline.Targets {
		counted(t.When)
		if fields, ok := p.Schema[t.Block]; ok {
			if err := names.quality("the target of "+t.Block, fmt.Sprintf("/pipeline/targets/%d", ti), t.Quality, fields); err != nil {
				return p, err
			}
		}
		uses[t.Block]++
		if t.Quality != nil || dryRun {
			p.Materialise[t.Block] = true
		}
		// What the target asked for, answered here because here is where the
		// schemas are and here is before anything opens. A pipeline that
		// cannot keep its promise is refused without reading a row.
		if len(t.Guarantees) > 0 {
			if err := CheckGuarantees(t, p.Schema[t.Block]); err != nil {
				return p, err
			}
		}
		if err := CheckDelivery(t, p.Schema[t.Block]); err != nil {
			return p, err
		}
	}

	for name, n := range uses {
		if n > 1 {
			p.Materialise[name] = true
		}
	}
	for _, b := range doc.Pipeline.Blocks {
		if uses[b.Name] == 0 {
			p.Materialise[b.Name] = true
		}
	}
	for _, j := range doc.Pipeline.Joins {
		if j.Type != "passthrough" || j.Grouping() || !p.Window[j.Left] || uses[j.Left] != 1 || p.Materialise[j.Left] {
			continue
		}
		for _, text := range j.Filters {
			if e, err := predicate.Compile(text); err == nil {
				p.Early[j.Left] = append(p.Early[j.Left], e.ConjunctExprs()...)
			}
		}
	}
	for _, j := range doc.Pipeline.Joins {
		if uses[j.Name] == 0 {
			p.Materialise[j.Name] = true
		}
	}
	for _, j := range doc.Pipeline.Joins {
		if !p.Materialise[j.Name] && StreamableJoin(j.Type) && j.Type != "passthrough" {
			p.Streaming++
		}
	}
	return p, nil
}

// MinJoinWorkers is the floor on a streaming join's probe workers.
//
// Two, not one, and the difference is the whole point. Measured on the star
// pipeline below, going from one worker to two is worth 2.7x; going from two to
// sixteen is worth nothing at all. The curve has a knee at two and is flat
// after it, so the only way to get this wrong is to land on one.
//
// Which is exactly what dividing the cores by the joins does as soon as there
// are more joins than half the cores: seven streaming joins on twelve cores is
// 12/7 = 1 in integer arithmetic, and that pipeline ran in 23.1s instead of
// 8.5s. The floor is what stops an arithmetic detail from costing a third of
// the run.
const MinJoinWorkers = 2

// WorkersPerJoin divides the machine between the joins that will run at once.
//
// A seven-join pipeline is seven stages deep, and streaming means all seven are
// working on different batches simultaneously, so the workers inside each join
// stack on top of that. Dividing keeps the total near one worker per core.
//
// Over-provisioning is cheap and under-provisioning is not, which is why the
// floor wins ties. Sixteen workers a join — ninety-six in total on twelve cores
// — costs nothing in wall clock and about 25% more resident memory, because
// every worker in flight is holding a batch. One worker a join costs a third of
// the run. Given a choice between the two mistakes, make the memory one.
func WorkersPerJoin(stages int) int {
	cores := runtime.GOMAXPROCS(0)
	if stages < 1 {
		stages = 1
	}
	w := cores / stages
	if w < MinJoinWorkers {
		w = MinJoinWorkers
	}
	if w > cores {
		w = cores
	}
	return w
}

// StreamableJoin reports whether a join type has a streaming form. Passthrough
// is one input renamed, which streams trivially; the rest is the probe-driven
// set the joins package answers for.
func StreamableJoin(t string) bool {
	return t == "passthrough" || joins.CanStream(joins.Type(t))
}
