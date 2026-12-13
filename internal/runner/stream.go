package runner

import (
	"fmt"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/xogtatech/artio-etl/internal/aggregate"
	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/guards"
	"github.com/xogtatech/artio-etl/internal/joins"
	"github.com/xogtatech/artio-etl/internal/predicate"
	"github.com/xogtatech/artio-etl/internal/progress"
	"github.com/xogtatech/artio-etl/internal/transforms"
)

// node is a named intermediate in a run: a block's output or a join's.
//
// It is either a materialised frame or a stream that can be consumed once. The
// distinction is decided before the run starts, by plan(), because a stream can
// only be handed to one consumer and only where that consumer can take one.
type node struct {
	fields []frame.Field
	frame  *frame.Frame
	stream frame.Stream
	taken  bool
	rows   int

	// observe is told about each batch as it passes, for a watcher outside the
	// run. Nil for a run nobody is watching, which is the common case and
	// costs one comparison per batch.
	observe func(rows int, bytes int64)
	// finished is called once this node's stream is exhausted, which is what
	// tells a watcher the difference between "nothing yet" and "no more".
	finished func()
}

func materialised(f *frame.Frame) *node {
	return &node{fields: f.Fields, frame: f, rows: f.NumRows()}
}

// watch attaches an observer, reporting what the node already holds.
//
// A materialised node has counted its rows before anyone could be watching, so
// the whole amount is reported at once rather than lost; a streaming node has
// counted nothing yet and reports as it goes.
func (n *node) watch(observe func(rows int, bytes int64), finished func()) {
	n.observe, n.finished = observe, finished
	if n.frame != nil {
		if n.rows > 0 {
			observe(n.rows, n.frame.Bytes())
		}
		// A materialised node is already whole; there is no later moment at
		// which it becomes complete.
		finished()
	}
}

// streaming wraps a stream so the node counts its rows as they pass. That is
// what lets a node that was never materialised still report a row count on the
// result, without the count being the reason it had to be materialised.
func streaming(fields []frame.Field, s frame.Stream) *node {
	n := &node{fields: fields}
	n.stream = func(yield func(*frame.Frame, error) bool) {
		// Whatever ends this stream — exhaustion, an error, or a consumer that
		// stopped ranging — the node is finished, and a watcher left showing
		// it mid-flight would be showing something untrue.
		defer func() {
			if n.finished != nil {
				n.finished()
			}
		}()
		for batch, err := range s {
			if err != nil {
				yield(nil, err)
				return
			}
			n.rows += batch.NumRows()
			if n.observe != nil {
				n.observe(batch.NumRows(), batch.Bytes())
			}
			if !yield(batch, nil) {
				return
			}
		}
	}
	return n
}

// streams reports whether this node has not been materialised.
func (n *node) streams() bool { return n.frame == nil }

// take returns the node's batches. A materialised node can be taken any number
// of times; a streaming one exactly once, and taking it twice is a planning
// bug rather than a user error.
func (n *node) take() (frame.Stream, error) {
	if n.frame != nil {
		return frame.Of(n.frame), nil
	}
	if n.taken {
		return nil, fmt.Errorf(
			"INTERNAL: a streamed node was consumed twice; it should have been materialised")
	}
	n.taken = true
	return n.stream, nil
}

// collect materialises the node, caching the result.
func (n *node) collect() (*frame.Frame, error) {
	if n.frame != nil {
		return n.frame, nil
	}
	s, err := n.take()
	if err != nil {
		return nil, err
	}
	f, err := frame.Collect(s)
	if err != nil {
		return nil, err
	}
	if f == nil {
		// An empty stream is still a result with a schema.
		f = frame.New(n.fields)
	}
	n.frame = f
	return f, nil
}

// drain runs an unconsumed stream to completion and throws away what it
// produces.
//
// The plan's consumption guarantees are static, but guards are evaluated at
// run time: a join or target whose `when` is off can leave its producer's
// stream unranged, and a stream that nobody ranges over never returns — a
// database cursor stays open until the process exits. Draining releases it,
// and as a side effect gives the node an honest row count instead of the
// fabricated zero it would otherwise report.
func (n *node) drain() error {
	if n.frame != nil || n.taken || n.stream == nil {
		return nil
	}
	n.taken = true
	for _, err := range n.stream {
		if err != nil {
			return err
		}
	}
	return nil
}

// projection is a block's declared columns, resolved against a schema once so
// that every batch does not repeat the work.
type projection struct {
	fields []frame.Field
	kept   []contract.Column
	index  map[string]int
	src    []int
}

// keptColumns is the columns a block exposes, in order: the ones marked keep,
// or all of them when none is.
func keptColumns(cols []contract.Column) []contract.Column {
	kept := make([]contract.Column, 0, len(cols))
	for _, c := range cols {
		if c.Keep {
			kept = append(kept, c)
		}
	}
	if len(kept) == 0 {
		kept = cols
	}
	return kept
}

func newProjection(in []frame.Field, cols []contract.Column) (*projection, error) {
	index := map[string]int{}
	for i, fl := range in {
		index[fl.Name] = i
	}
	kept := keptColumns(cols)

	fields, err := projectedFields(cols)
	if err != nil {
		return nil, err
	}
	p := &projection{kept: kept, index: index, fields: fields, src: make([]int, len(kept))}
	for i, c := range kept {
		j, ok := index[c.Name]
		if !ok {
			return nil, fmt.Errorf("COLUMN_NOT_FOUND: %q is not in the source", c.Name)
		}
		p.src[i] = j
	}
	return p, nil
}

// apply projects one batch.
//
// A column carrying a window function is computed first, across the whole
// batch-frame — its value depends on the row's position among peers, so it
// cannot be answered row by row like every other column. The planner only
// hands this path whole frames when a window is present; per-batch calls see
// batches small enough to make the position question meaningless.
func (p *projection) apply(in *frame.Frame) (*frame.Frame, error) {
	return p.applyWith(in, 1)
}

// applyWith projects one batch, evaluating its transformed columns on up to
// workers goroutines. The columns of a block are independent of one another —
// a transform reads the block's source columns, never a column produced by
// another transform of the same block — so they can run in any order and the
// result is assembled by position.
//
// Column by column, not row by row. A column with no transform is the source's
// column, shared without a copy; a transformed column is one call that
// evaluates its function over the whole column into storage allocated once
// (transforms.EvalColumn). No row is built.
func (p *projection) applyWith(in *frame.Frame, workers int) (*frame.Frame, error) {
	return p.applyWindowed(in, nil, workers)
}

// applyWindowed is applyWith for a frame that already carries the answers of
// the block's window columns: winAt maps a kept column's position to the
// column of in that holds its value, and such a column is taken from there
// instead of being computed. This is what lets a block with a window function
// compute the windows once over the whole frame and then run everything else a
// morsel at a time.
func (p *projection) applyWindowed(in *frame.Frame, winAt map[int]int, workers int) (*frame.Frame, error) {
	cols := make([]*frame.Column, len(p.kept))
	errs := make([]error, len(p.kept))
	var todo, windows []int
	for i, c := range p.kept {
		switch {
		case c.Transform == nil:
			cols[i] = in.Col(p.src[i]).View()
		case c.Transform.Window != nil:
			if at, ok := winAt[i]; ok {
				cols[i] = in.Col(at).View()
				continue
			}
			windows = append(windows, i)
		default:
			todo = append(todo, i)
		}
	}
	one := func(i int) {
		c := p.kept[i]
		src := in.Col(p.src[i])
		if c.Transform.Window != nil {
			out, err := transforms.ComputeWindowColumn(transforms.Call{
				Fn:   c.Transform.Fn,
				Args: literalArgs(c.Transform.Args),
			}, windowOf(c.Transform.Window), p.src[i], in, p.index, p.fields[i])
			if err != nil {
				errs[i] = err
				return
			}
			cols[i] = out
			return
		}
		call := transforms.Call{Fn: c.Transform.Fn, OwnerName: c.Name, Args: literalArgs(c.Transform.Args)}
		cols[i], errs[i] = transforms.EvalColumn(call, src, in, p.index, p.fields[i])
	}
	// A window column is computed over the whole frame by its own code, which
	// may use every core itself, so it is not run alongside the scalar columns.
	for _, i := range windows {
		one(i)
		if errs[i] != nil {
			return nil, errs[i]
		}
	}
	if workers <= 1 || len(todo) <= 1 {
		for _, i := range todo {
			one(i)
			if errs[i] != nil {
				return nil, errs[i]
			}
		}
	} else {
		var wg sync.WaitGroup
		next := make(chan int)
		for w := 0; w < min(workers, len(todo)); w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := range next {
					one(i)
				}
			}()
		}
		for _, i := range todo {
			next <- i
		}
		close(next)
		wg.Wait()
		for _, i := range todo {
			if errs[i] != nil {
				return nil, errs[i]
			}
		}
	}
	return frame.NewFromColumns(p.fields, cols), nil
}

// projectedFields is a block's output schema, from its declared columns alone.
//
// Nothing here consults a source, and it does not have to: the declared type
// wins over whatever a driver or an Arrow schema reports — that rule is what
// makes the two engines agree about a column whose database type is vague — so
// the shape of a block's output is a property of the document.
func projectedFields(cols []contract.Column) ([]frame.Field, error) {
	kept := make([]contract.Column, 0, len(cols))
	for _, c := range cols {
		if c.Keep {
			kept = append(kept, c)
		}
	}
	if len(kept) == 0 {
		kept = cols
	}
	fields := make([]frame.Field, len(kept))
	declared := map[string]frame.Field{}
	for _, c := range cols {
		if _, ok := declared[c.Name]; !ok {
			declared[c.Name] = frame.FieldFromContract(c.Name, c.Type)
		}
	}
	schema := func(name string) (frame.Field, bool) {
		f, ok := declared[name]
		return f, ok
	}
	for i, c := range kept {
		input := frame.FieldFromContract(c.Output(), c.Type)
		if c.Transform == nil {
			if input.Kind == frame.KindDecimal {
				fields[i] = frame.DecimalField(c.Output(), input.Precision(), input.Scale())
				continue
			}
			fields[i] = frame.Field{Name: c.Output(), Kind: input.Kind, Elem: input.Elem, Child: input.Child}
			continue
		}
		// The declared shape of a transformed column comes from the function
		// and its arguments, not from the column it reads: a cast to
		// decimal(12,2) of a double has the target's precision, split of a
		// string is a list, coalesce of a bigint is a bigint.
		out, err := transforms.FieldForOwner(c.Transform.Fn, c.Name, input, literalArgs(c.Transform.Args), schema)
		if err != nil {
			return nil, err
		}
		out.Name = c.Output()
		if out.Kind == frame.KindDecimal {
			out = frame.DecimalField(c.Output(), out.Precision(), out.Scale())
		}
		fields[i] = out
	}
	return fields, nil
}

// projectStream applies a block's columns to every batch.
//
// A block that computes something runs on a pool: batches are grouped into
// morsels, each morsel is projected by one worker, and the results come out in
// input order. A block that only renames and drops columns shares the source's
// storage and costs nothing worth parallelising, so it stays on one goroutine.
func projectStream(
	in []frame.Field, s frame.Stream, cols []contract.Column,
) ([]frame.Field, frame.Stream, error) {
	p, err := newProjection(in, cols)
	if err != nil {
		return nil, nil, err
	}
	workers := 1
	for _, c := range p.kept {
		if c.Transform != nil && c.Transform.Window == nil {
			workers = projectWorkers()
			break
		}
	}
	return p.fields, parallelMap(s, workers, p.apply), nil
}

// filterStream applies a node's filters to every batch.
//
// The expressions are compiled and their columns checked once, before a row is
// read, so a filter naming a column that does not exist fails the run rather
// than the tenth batch.
func filterStream(fields []frame.Field, s frame.Stream, filters []string) (frame.Stream, error) {
	keep, err := filterFunc(fields, filters)
	if err != nil || keep == nil {
		return s, err
	}
	// Each morsel is filtered by one worker of the pool, the same grain the
	// projection ahead of it runs at, and the survivors come out in input order.
	return parallelMap(s, projectWorkers(), keep), nil
}

// filterFunc compiles a node's filters against its schema once and returns the
// function that applies them to one batch, or nil when there are none.
func filterFunc(fields []frame.Field, filters []string) (func(*frame.Frame) (*frame.Frame, error), error) {
	if len(filters) == 0 {
		return nil, nil
	}
	index := map[string]int{}
	for i, fl := range fields {
		index[fl.Name] = i
	}
	exprs := make([]*predicate.Expr, len(filters))
	for i, raw := range filters {
		e, err := predicate.Compile(raw)
		if err != nil {
			return nil, err
		}
		for _, c := range e.Columns() {
			if _, ok := index[c]; !ok {
				return nil, fmt.Errorf("COLUMN_NOT_FOUND: filter references unknown column %q", c)
			}
		}
		exprs[i] = e
	}
	return func(batch *frame.Frame) (*frame.Frame, error) {
		return selectRows(batch, exprs, index)
	}, nil
}

// selectRows keeps the rows of f that satisfy every expression: over whole
// columns and a gather when the expressions have that shape, which the daily
// filters do, and row by row otherwise. Both give the same rows in the same
// order; predicate's own tests hold the two to that.
func selectRows(f *frame.Frame, exprs []*predicate.Expr, index map[string]int) (*frame.Frame, error) {
	return predicate.KeepRows(f, exprs, index)
}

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
type plan struct {
	materialise map[string]bool
	// window names the blocks whose projection carries a window function;
	// they read whole-frame, after their source is fully collected.
	window map[string]bool
	// gen holds the resolved generator of every block that declares one.
	gen map[string]*genPlan
	// pushed holds filters collected from downstream joins and passthroughs
	// that reference only one source block's columns — pushed into that
	// block's read so unread rows cost nothing. Keyed by block name.
	pushed map[string][]string
	// engineOnly holds the conjuncts of downstream filters that reference one
	// block's own plain columns but cannot be written as source filter text
	// (CASE, arithmetic, IS DISTINCT FROM, RLIKE...). They are handed to the
	// scan as compiled predicates: a reader that evaluates in its selection
	// pass (the Iceberg fast reader) runs them there, so late materialisation
	// decodes the other columns only for the rows that pass everything; any
	// other source ignores them, and the node that declared the filter still
	// applies it.
	engineOnly map[string][]*predicate.Expr
	// scanApplied marks, per join and filter string, the filters whose every
	// conjunct was routed into the left block's read (pushed as source text
	// or handed over as an engine-only predicate). When that read reports it
	// evaluated everything it was given (sources.Streamed.FiltersApplied),
	// a passthrough node need not evaluate those filters again: the rows it
	// receives have passed them. Keyed by join name, indexed as j.Filters.
	scanApplied map[string][]bool
	// early holds, for a window block read only by one passthrough node, the
	// conjuncts of that node's filters. The ones that name only the block's
	// window columns and its columns passed through untouched can be asked
	// before the block computes its other columns, on rows that will not
	// survive anyway; the node still applies them all.
	early  map[string][]*predicate.Expr
	schema map[string][]frame.Field
	// aggIn holds, for a grouping node that can aggregate as a stream, the
	// schema of the rows it groups (the join's output, before the grouping).
	// A node named here is still materialised — its result is the groups — but
	// its input is never held. See streamAggregate.
	aggIn map[string][]frame.Field
	// streaming is how many joins will run as streams. A chain of streaming
	// joins is already a concurrent pipeline — every stage runs at the same
	// time on a different batch — so the workers *inside* each join stack on
	// top of that, and giving each one a core apiece oversubscribes the machine
	// by the number of stages. See workersPerJoin.
	streaming int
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

// fuseEngineFilters switches routing a downstream filter's engine-only
// conjuncts into the scan. The tests turn it off for the reference run.
var fuseEngineFilters = true

// pushSides names the sides of a join whose rows are preserved. A predicate
// pushes only to a preserved side: pre-pruning an unpreserved side would
// change which null-padded rows survive the join.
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

func planRun(doc *contract.Document, dryRun bool) (plan, error) {
	p := plan{
		materialise: map[string]bool{}, window: map[string]bool{}, gen: map[string]*genPlan{},
		pushed: map[string][]string{}, schema: map[string][]frame.Field{}, aggIn: map[string][]frame.Field{},
		early: map[string][]*predicate.Expr{}, engineOnly: map[string][]*predicate.Expr{},
		scanApplied: map[string][]bool{},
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
			p.materialise[g.Dataframe] = true
		}
	}

	// fieldOrigins tracks which source block each column of every node came
	// from — the bookkeeping that lets a downstream predicate find its way
	// back to one block's scan.
	nodeOrigin := map[string][]fieldOrigin{}
	for _, b := range doc.Pipeline.Blocks {
		counted(b.When)
		if b.Quality != nil && !gateStreams(b.Quality) {
			p.materialise[b.Name] = true
		}
		// A generator is resolved first, because it decides which of the
		// block's filters are the source's and which run after the expansion,
		// and what the block's output schema is.
		gp, err := planGenerator(b)
		if err != nil {
			return p, err
		}
		if gp != nil {
			p.gen[b.Name] = gp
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
				for _, g := range gp.gen {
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
			p.window[b.Name] = true
		}
		fields, err := projectedFields(b.Columns)
		if err != nil {
			return p, fmt.Errorf("%s: %w", b.Name, err)
		}
		var origins []fieldOrigin
		kept := keptColumns(b.Columns)
		for i := range fields {
			origins = append(origins, fieldOrigin{
				exposed: fields[i].Name, block: b.Name, sourceName: fields[i].Name,
				derived: i < len(kept) && kept[i].Transform != nil,
				shared:  consumers[b.Name] > 1,
			})
		}
		if gp != nil {
			// The generated columns have no column at the source, so a
			// predicate on one stays in the engine; the columns that repeat
			// are the source's own and a predicate on them commutes with the
			// expansion, so those can still be pushed.
			var out []fieldOrigin
			for _, i := range gp.keep {
				out = append(out, origins[i])
			}
			for _, g := range gp.gen {
				out = append(out, fieldOrigin{
					exposed: g.Name, block: b.Name, sourceName: g.Name, derived: true,
					shared: consumers[b.Name] > 1,
				})
			}
			origins, fields = out, gp.fields
		}
		nodeOrigin[b.Name] = origins
		p.schema[b.Name] = fields
	}
	for _, j := range doc.Pipeline.Joins {
		counted(j.When)
		uses[j.Left]++
		if j.Right != "" {
			uses[j.Right]++
		}
		if !streamableJoin(j.Type) {
			p.materialise[j.Left] = true
			if j.Right != "" {
				p.materialise[j.Right] = true
			}
		}
		if j.Grouping() {
			// An aggregate cannot emit its first row until it has seen the
			// last, so a grouped join is held whole. Its schema is derivable
			// all the same — the join's output, with the grouping's applied on
			// top — and deriving it is what makes an aggregate naming a column
			// that does not exist a refusal rather than a failure after the
			// join has already run.
			p.materialise[j.Name] = true
		}
		left, ok := p.schema[j.Left]
		if !ok {
			return p, fmt.Errorf("UNKNOWN_INPUT: %q reads %q, which is not produced", j.Name, j.Left)
		}
		var right []frame.Field
		if j.Right != "" {
			if right, ok = p.schema[j.Right]; !ok {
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

		if j.Grouping() {
			specs := make([]aggregate.Spec, len(j.Aggregates))
			for i, a := range j.Aggregates {
				specs[i] = aggregateSpec(a)
			}
			// The node's filters run between the join and the grouping, and
			// HAVING runs after it. Neither changes the shape, so neither
			// appears here.
			if streamAggregates && streamableJoin(j.Type) && aggregate.StreamingEligible(fields, j.GroupBy, specs) {
				p.aggIn[j.Name] = fields
			}
			if fields, err = aggregate.OutputFields(fields, j.GroupBy, specs); err != nil {
				return p, fmt.Errorf("%s: %w", j.Name, err)
			}
		}
		p.schema[j.Name] = fields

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
					if !hasClause(p.pushed[o.block], clause) {
						p.pushed[o.block] = append(p.pushed[o.block], clause)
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
					p.pushed[blk] = append(p.pushed[blk], text)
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
										p.pushed[o.block] = append(p.pushed[o.block], text)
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
					if !ok || !known || !sides[side] || sb.Quality != nil || sb.Limit != nil || p.window[blk] {
						continue
					}
					// The scan resolves a name against the source's own columns
					// first, so only a column exposed under its source name (no
					// alias, no transform) is certain to mean the same there.
					unambiguous := true
					for _, cn := range cols {
						found := false
						for _, c := range keptColumns(sb.Columns) {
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
					if fuseEngineFilters {
						p.engineOnly[blk] = append(p.engineOnly[blk], part)
						if blk == j.Left {
							routed[fi]++
						}
					}
				}
			}
			if j.Type == "passthrough" && fuseEngineFilters {
				applied := make([]bool, len(j.Filters))
				for fi := range j.Filters {
					applied[fi] = total[fi] > 0 && routed[fi] == total[fi]
				}
				p.scanApplied[j.Name] = applied
			}
		}
	}
	for _, t := range doc.Pipeline.Targets {
		counted(t.When)
		uses[t.Block]++
		if t.Quality != nil || dryRun {
			p.materialise[t.Block] = true
		}
		// What the target asked for, answered here because here is where the
		// schemas are and here is before anything opens. A pipeline that
		// cannot keep its promise is refused without reading a row.
		if len(t.Guarantees) > 0 {
			if err := checkGuarantees(t, p.schema[t.Block]); err != nil {
				return p, err
			}
		}
	}

	for name, n := range uses {
		if n > 1 {
			p.materialise[name] = true
		}
	}
	for _, b := range doc.Pipeline.Blocks {
		if uses[b.Name] == 0 {
			p.materialise[b.Name] = true
		}
	}
	for _, j := range doc.Pipeline.Joins {
		if j.Type != "passthrough" || j.Grouping() || !p.window[j.Left] || uses[j.Left] != 1 || p.materialise[j.Left] {
			continue
		}
		for _, text := range j.Filters {
			if e, err := predicate.Compile(text); err == nil {
				p.early[j.Left] = append(p.early[j.Left], e.ConjunctExprs()...)
			}
		}
	}
	for _, j := range doc.Pipeline.Joins {
		if uses[j.Name] == 0 {
			p.materialise[j.Name] = true
		}
	}
	for _, j := range doc.Pipeline.Joins {
		if !p.materialise[j.Name] && streamableJoin(j.Type) && j.Type != "passthrough" {
			p.streaming++
		}
	}
	return p, nil
}

// minJoinWorkers is the floor on a streaming join's probe workers.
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
const minJoinWorkers = 2

// workersPerJoin divides the machine between the joins that will run at once.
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
func workersPerJoin(stages int) int {
	cores := runtime.GOMAXPROCS(0)
	if stages < 1 {
		stages = 1
	}
	w := cores / stages
	if w < minJoinWorkers {
		w = minJoinWorkers
	}
	if w > cores {
		w = cores
	}
	return w
}

// streamableJoin reports whether a join type has a streaming form. Passthrough
// is one input renamed, which streams trivially; the rest is the probe-driven
// set the joins package answers for.
func streamableJoin(t string) bool {
	return t == "passthrough" || joins.CanStream(joins.Type(t))
}

// passthroughStream renames a node's columns without copying its rows. A frame
// clone shares its columns and clips them, so this is a handful of slice
// headers per batch rather than a copy of the data.
func passthroughStream(s frame.Stream, fields []frame.Field) frame.Stream {
	return func(yield func(*frame.Frame, error) bool) {
		for batch, err := range s {
			if err != nil {
				yield(nil, err)
				return
			}
			if !yield(batch.Clone(fields), nil) {
				return
			}
		}
	}
}

// windowOf converts the contract's declared OVER clause into the transform
// package's own shape — the two are kept separate so the filter evaluator can
// use window ordering without importing the document schema.
func windowOf(w *contract.Window) transforms.Window {
	if w == nil {
		return transforms.Window{}
	}
	out := transforms.Window{PartitionBy: w.PartitionBy}
	for _, o := range w.OrderBy {
		out.OrderBy = append(out.OrderBy, transforms.WindowOrder{Column: o.Column, Desc: o.Desc})
	}
	return out
}

// literalArgs converts declared transform arguments for the window path,
// which builds its Call once rather than per row.
// aggregateArgs carries a declared aggregate argument through to the grouping,
// mirroring literalArgs below. The two packages keep their own argument types
// so neither depends on the document schema.
// aggregateSpec carries a declared aggregate across to the package that
// executes it, every field of it: a field dropped here would be a flag the
// document set and the engine never saw.
func aggregateSpec(a contract.Aggregate) aggregate.Spec {
	return aggregate.Spec{
		Column: a.Column, Fn: a.Fn, Alias: a.Alias, Args: aggregateArgs(a.Args),
		Distinct: a.Distinct, WithinGroup: a.WithinGroup,
	}
}

func aggregateArgs(args []contract.Arg) []aggregate.Arg {
	if len(args) == 0 {
		return nil
	}
	out := make([]aggregate.Arg, len(args))
	for i, a := range args {
		out[i] = aggregate.Arg{Kind: aggregate.ArgKind(a.Kind), Value: a.Value}
	}
	return out
}

func literalArgs(args []contract.Arg) []transforms.Arg {
	if len(args) == 0 {
		return nil
	}
	out := make([]transforms.Arg, len(args))
	for i, a := range args {
		out[i] = transforms.Arg{Kind: transforms.ArgKind(a.Kind), Value: a.Value}
	}
	return out
}

// watch wires a node to the run's progress collector, if there is one.
//
// Declaring the node as well as counting it is deliberate: a watcher should
// see the whole shape of the pipeline from its first snapshot, including the
// nodes that have not produced a row yet and the ones that never will.
func watch(p *progress.Collector, name string, n *node) {
	if p == nil {
		return
	}
	p.Declare(name)
	n.watch(
		func(rows int, bytes int64) { p.Add(name, rows, bytes) },
		func() { p.Close(name) },
	)
}

// observed wraps a stream so a watcher is told about each batch as it passes.
//
// This sits at the source rather than on the node the source becomes, because
// the node may not exist yet: a block read by several joins has to be
// collected first, and by the time there is a node to attach a counter to,
// the whole read is over. Watching the read itself is what makes a large
// table's progress visible while it is still arriving.
func observed(s frame.Stream, report func(rows int, bytes int64)) frame.Stream {
	if report == nil {
		return s
	}

	return func(yield func(*frame.Frame, error) bool) {
		for batch, err := range s {
			if err != nil {
				yield(nil, err)

				return
			}
			report(batch.NumRows(), batch.Bytes())
			if !yield(batch, nil) {
				return
			}
		}
	}
}

// windowColumns computes the block's window columns over the whole frame and
// returns frame in with those columns appended, plus the position of each in
// the result, ready for applyWindowed. A frame with no window column comes
// back as it was.
// windowChunkRows is the chunk a window block is streamed in; a test sets
// it small to exercise many chunks over a small frame.
var windowChunkRows = envInt("ARTIO_WINDOW_CHUNK_ROWS", 1<<17)

// windowBatches is the block's frame with its window columns, a batch of
// chunkRows rows at a time: the frame's own columns as views, the window
// answers as the chunk computed for those rows (windowChunks), which the
// batch owns and lets go of when it is done. Nothing holds every row's
// answers at once past the computation itself.
func (p *projection) windowBatches(in *frame.Frame, chunkRows int) (frame.Stream, map[int]int, error) {
	fields, at, wc, err := p.windowChunks(in, chunkRows)
	if err != nil {
		return nil, nil, err
	}
	if wc == nil {
		return sliceBatches(in, chunkRows), at, nil
	}
	chunkRows = max(wc.ChunkRows, 1)
	return func(yield func(*frame.Frame, error) bool) {
		total := in.NumRows()
		for c, lo := 0, 0; lo < total; c, lo = c+1, lo+chunkRows {
			sl := in.Slice(lo, min(lo+chunkRows, total))
			cols := make([]*frame.Column, 0, len(fields))
			for i := 0; i < sl.NumCols(); i++ {
				cols = append(cols, sl.Col(i))
			}
			wcols, err := wc.Get(c)
			if err != nil {
				yield(nil, err)
				return
			}
			cols = append(cols, wcols...)
			if !yield(frame.NewFromColumns(fields, cols), nil) {
				return
			}
		}
	}, at, nil
}

// windowChunks computes the block's window columns over the whole frame and
// returns the extended schema (the frame's fields then one per window
// column), the kept position to extended position map, and the answers in
// chunks of chunkRows rows (nil when the block has no window column).
func (p *projection) windowChunks(in *frame.Frame, chunkRows int) ([]frame.Field, map[int]int, *transforms.WindowChunks, error) {
	fields, at, calls := p.windowCalls(in.Fields)
	if len(calls) == 0 {
		return fields, at, nil, nil
	}
	wc, err := transforms.ComputeWindowColumnsChunked(calls, in, p.index, chunkRows)
	if err != nil {
		return nil, nil, nil, err
	}
	return fields, at, wc, nil
}

// windowOrderedRows is the piece a window block is streamed in when it is
// not asked to keep its input order: a run of whole partitions of about this
// many rows, gathered, answered and projected on one core. The pieces in
// flight are what the stage holds; smaller ones measured slower (a piece has
// its own gather and its own evaluation to set up), larger ones no faster.
// windowOrderedMaxPart is the largest partition that form takes on: a piece
// is never less than a partition, so past it the block is answered in input
// order, where the partitions' evaluation is spread over the cores.
//
// A block free of its input order is not thereby bound to the other one: it
// takes whichever form moves less (transforms.OrderedMovesLess), which for a
// block with a ranking or two is the input-ordered form it would have taken
// anyway. windowOrderedWhen is that choice; ARTIO_WINDOW_ORDERED=always or
// never takes it away, for a measurement or a test of one form.
var (
	windowOrderedRows    = envInt("ARTIO_WINDOW_ORDERED_ROWS", 1<<17)
	windowOrderedMaxPart = envInt("ARTIO_WINDOW_ORDERED_MAX_PART", 1<<20)
	windowOrderedWhen    = os.Getenv("ARTIO_WINDOW_ORDERED")
)

// windowOrdered is windowBatches for a block that does not ask for its input
// order: piece c of the answer is the frame's rows of a run of whole window
// partitions, in the window's order, with their window answers, built when
// asked for and by whoever asks (so the pieces are built concurrently). ok is
// false when the block cannot be answered that way (see
// transforms.ComputeWindowOrdered) or is cheaper answered the other way, and
// the caller keeps windowBatches.
func (p *projection) windowOrdered(in *frame.Frame, pieceRows int) (
	piece func(c int) (*frame.Frame, error), pieces int, at map[int]int, ok bool, err error,
) {
	fields, at, calls := p.windowCalls(in.Fields)
	if len(calls) == 0 {
		return nil, 0, nil, false, nil
	}
	switch windowOrderedWhen {
	case "always":
	case "never":
		return nil, 0, nil, false, nil
	default:
		if !transforms.OrderedMovesLess(calls, in) {
			return nil, 0, nil, false, nil
		}
	}
	wo, ok, err := transforms.ComputeWindowOrdered(calls, in, p.index, pieceRows, windowOrderedMaxPart)
	if err != nil || !ok {
		return nil, 0, nil, false, err
	}
	return func(c int) (*frame.Frame, error) {
		rows, wcols, err := wo.Get(c)
		if err != nil {
			return nil, err
		}
		cols := make([]*frame.Column, 0, len(fields))
		for i := 0; i < rows.NumCols(); i++ {
			cols = append(cols, rows.Col(i))
		}
		return frame.NewFromColumns(fields, append(cols, wcols...)), nil
	}, wo.Pieces(), at, true, nil
}

// windowTopWhen is ARTIO_WINDOW_TOP: never keeps the full plan where the
// bounded form would have answered, for a measurement or a test of one form.
var windowTopWhen = os.Getenv("ARTIO_WINDOW_TOP")

// windowTopBlocks counts the window blocks answered in the bounded form, for
// the tests that need to know it ran.
var windowTopBlocks atomic.Int64

// windowTop is windowBatches for a block whose window columns are row_number
// and whose reader keeps only the rows numbered up to a bound (conjuncts, the
// reader's filter: "recency <= 3"). Piece c is the kept rows among rows
// c*chunkRows.. of the frame, in the frame's order, with their numbers: the
// rows past the bound are never numbered, gathered or projected (see
// transforms.WindowTop). The conjuncts are still the caller's to apply; only
// rows the bound alone discards are missing. ok is false when the block is
// not of that shape, and the caller computes the windows in full.
func (p *projection) windowTop(in *frame.Frame, conjuncts []*predicate.Expr, chunkRows int) (
	piece func(c int) (*frame.Frame, error), pieces int, at map[int]int, ok bool, err error,
) {
	if windowTopWhen == "never" {
		return nil, 0, nil, false, nil
	}
	fields, at, calls := p.windowCalls(in.Fields)
	k := p.rowNumberBound(conjuncts, at)
	if len(calls) == 0 || k == 0 {
		return nil, 0, nil, false, nil
	}
	wt, ok, err := transforms.ComputeWindowTop(calls, in, p.index, k)
	if err != nil || !ok {
		return nil, 0, nil, false, err
	}
	windowTopBlocks.Add(1)
	total := in.NumRows()
	chunkRows = max(chunkRows, 1)
	return func(c int) (*frame.Frame, error) {
		lo := c * chunkRows
		hi := min(lo+chunkRows, total)
		rows, wcols := wt.Select(lo, hi)
		kept := in.Slice(lo, hi)
		if len(rows) < hi-lo {
			parts := make([][]frame.GatherPart, in.NumCols())
			for i := range parts {
				parts[i] = []frame.GatherPart{{Src: in.Col(i), Idx: rows}}
			}
			kept = frame.Gather(in.Fields, parts, 1)
		}
		cols := make([]*frame.Column, 0, len(fields))
		for i := 0; i < kept.NumCols(); i++ {
			cols = append(cols, kept.Col(i))
		}
		return frame.NewFromColumns(fields, append(cols, wcols...)), nil
	}, (total + chunkRows - 1) / chunkRows, at, true, nil
}

// rowNumberBound is the largest number a reader's filter lets one of the
// block's window columns have, read off the conjuncts that compare such a
// column with a whole number: n <= 3, n < 4, n = 1. Zero when no conjunct
// bounds one, or the bound keeps nothing. It is a bound on row_number only
// if the column is one, which whoever acts on it checks.
func (p *projection) rowNumberBound(conjuncts []*predicate.Expr, winAt map[int]int) int {
	window := map[string]bool{}
	for i := range winAt {
		if p.fields[i].Kind == frame.KindInt {
			window[p.fields[i].Name] = true
		}
	}
	const none = 1 << 30
	bound := int64(none)
	for _, e := range conjuncts {
		for _, n := range e.Conjuncts() {
			c, ok := n.(*predicate.CompareNode)
			if !ok || !window[c.Column] || c.LitKind != predicate.LitInt {
				continue
			}
			v, err := strconv.ParseInt(c.Lit, 10, 64)
			if err != nil {
				continue
			}
			switch c.Op {
			case "<=", "=":
			case "<":
				v--
			default:
				continue
			}
			bound = min(bound, v)
		}
	}
	if bound < 1 || bound >= none {
		return 0
	}
	return int(bound)
}

// windowCalls is the block's window columns as calls over a frame of the
// given fields: the extended schema (the frame's fields then one per window
// column), the kept position to extended position map, and the calls in that
// order (none when the block has no window column).
func (p *projection) windowCalls(in []frame.Field) ([]frame.Field, map[int]int, []transforms.WindowCall) {
	fields := append([]frame.Field{}, in...)
	at := map[int]int{}
	var windows []int
	for i, c := range p.kept {
		if c.Transform == nil || c.Transform.Window == nil {
			continue
		}
		at[i] = len(fields) + len(windows)
		windows = append(windows, i)
	}
	if len(windows) == 0 {
		return fields, at, nil
	}
	// The columns are computed in one call. Evaluated one column at a time,
	// each ranking or navigation function is its own pass over the plan's
	// partitions that re-reads perm/starts/peer and scatters into its own
	// output; run concurrently (the plan they share is built once, see
	// planFor) the passes overlap but inflate CPU about 3x over the single
	// thread cost. ComputeWindowColumns runs the block's functions that share
	// a plan in one pass over the partitions. window_wide (5M rows, 12 window
	// columns): see the commit that introduced it for the measurement.
	calls := make([]transforms.WindowCall, len(windows))
	for k, i := range windows {
		c := p.kept[i]
		calls[k] = transforms.WindowCall{
			Call: transforms.Call{
				Fn:   c.Transform.Fn,
				Args: literalArgs(c.Transform.Args),
			},
			Window:   windowOf(c.Transform.Window),
			OwnerIdx: p.src[i],
			Field:    p.fields[i],
		}
	}
	for _, i := range windows {
		f := p.fields[i]
		f.Name = fmt.Sprintf("\x00window:%d", i)
		fields = append(fields, f)
	}
	return fields, at, calls
}

// sliceBatches walks a frame in windows of n rows that share its columns, so
// nothing is copied to hand it on a piece at a time.
func sliceBatches(f *frame.Frame, n int) frame.Stream {
	return func(yield func(*frame.Frame, error) bool) {
		total := f.NumRows()
		for lo := 0; lo < total; lo += n {
			if !yield(f.Slice(lo, min(lo+n, total)), nil) {
				return
			}
		}
	}
}

// earlyFilters is the part of a window block's downstream filter that can be
// answered from the window columns and the untouched source columns alone,
// with the index to evaluate it against a frame that carries both (see
// windowColumns). A conjunct that names a computed column is left to the
// node that declared it.
func (p *projection) earlyFilters(conjuncts []*predicate.Expr, winAt map[int]int) ([]*predicate.Expr, map[string]int) {
	index := map[string]int{}
	for i, c := range p.kept {
		name := p.fields[i].Name
		switch {
		case c.Transform == nil:
			index[name] = p.src[i]
		case c.Transform.Window != nil:
			if at, ok := winAt[i]; ok {
				index[name] = at
			}
		}
	}
	var keep []*predicate.Expr
	for _, e := range conjuncts {
		ok := true
		for _, name := range e.Columns() {
			if _, found := index[name]; !found {
				ok = false
				break
			}
		}
		if ok {
			keep = append(keep, e)
		}
	}
	return keep, index
}

func envInt(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil && v > 0 {
		return v
	}
	return def
}
