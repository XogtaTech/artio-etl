package runner

import (
	"fmt"
	"strings"

	"github.com/xogtatech/snook-etl/internal/contract"
	"github.com/xogtatech/snook-etl/internal/frame"
	"github.com/xogtatech/snook-etl/internal/predicate"
)

// A block's generator (Spark's explode, posexplode and inline) as the planner
// resolves it: against the block's projected schema, before a row is read.
//
// The order inside a block, which is also Spark's for a SELECT with a WHERE and
// a LIMIT over a generator:
//
//	source read, with the filters that name only source columns pushed
//	-> projection
//	-> generator (a batch at a time; a generator is batch-local)
//	-> filters that name a generated column
//	-> limit
//	-> the block's quality gate
//
// The limit counts generated rows, so it is never pushed to the source: the
// rows read before an expansion do not bound the rows after it.
type genPlan struct {
	fn    contract.Generator
	kind  frame.GenKind
	outer bool
	// src is the generator column's index in the projected schema.
	src int
	// gen are the generated columns, aliases applied.
	gen []frame.Field
	// keep are the projected columns that pass through, repeated per
	// generated row.
	keep []int
	// fields is the block's output schema: keep, then gen.
	fields []frame.Field
	// sourceFilters name no generated column and are pushed to the source as
	// every block filter is; postFilters name one, so they run on the
	// expanded rows in the engine.
	sourceFilters []string
	postFilters   []string
}

func genKindOf(fn string) frame.GenKind {
	switch {
	case strings.HasPrefix(fn, "posexplode"):
		return frame.GenPosExplode
	case strings.HasPrefix(fn, "inline"):
		return frame.GenInline
	}
	return frame.GenExplode
}

// planGenerator resolves a block's generator, or returns nil for a block that
// has none.
func planGenerator(b contract.Block) (*genPlan, error) {
	g := b.Generator
	if g == nil {
		return nil, nil
	}
	for _, c := range b.Columns {
		if c.Transform != nil && c.Transform.Window != nil {
			return nil, fmt.Errorf("GENERATOR_WITH_WINDOW: %s: %q is a window function in the same block as a "+
				"generator; Spark computes it over the expanded rows and this engine cannot yet", b.Name, c.Output())
		}
	}
	proj, err := projectedFields(b.Columns)
	if err != nil {
		return nil, err
	}
	gp := &genPlan{fn: *g, kind: genKindOf(g.Fn), outer: g.Outer(), src: -1}
	for i, f := range proj {
		if f.Name == g.Column {
			gp.src = i
		}
	}
	if gp.src < 0 {
		return nil, fmt.Errorf("COLUMN_NOT_FOUND: %s: the generator names %q, which the block does not project",
			b.Name, g.Column)
	}
	if gp.gen, err = frame.GeneratedFields(proj[gp.src], gp.kind, g.As); err != nil {
		// Already a typed error naming the function and the column, in
		// Spark's own classes; a prefix in front of it would bury the code.
		return nil, err
	}

	// A generated name may not be one the block already uses, by either
	// spelling: a filter naming it would not say which column it meant.
	taken := map[string]bool{}
	for _, c := range b.Columns {
		taken[strings.ToLower(c.Name)] = true
		taken[strings.ToLower(c.Output())] = true
	}
	generated := map[string]bool{}
	for _, f := range gp.gen {
		l := strings.ToLower(f.Name)
		if taken[l] || generated[l] {
			return nil, fmt.Errorf("DUPLICATE_COLUMN: %s: the generator produces %q, which is already a column of the block; name the generated columns with `as`",
				b.Name, f.Name)
		}
		generated[l] = true
	}

	for i, f := range proj {
		if i == gp.src && g.DropInput {
			continue
		}
		gp.keep = append(gp.keep, i)
		gp.fields = append(gp.fields, f)
	}
	gp.fields = append(gp.fields, gp.gen...)

	// Split the filters. One that names a generated column cannot be asked of
	// the source, which has no such column; it runs on the expanded rows and
	// so may name only the columns that survive to the output.
	have := map[string]bool{}
	for _, f := range gp.fields {
		have[f.Name] = true
	}
	for _, text := range b.Filters {
		e, err := predicate.Compile(text)
		if err != nil {
			return nil, fmt.Errorf("%s: filter %q: %w", b.Name, text, err)
		}
		post := false
		for _, c := range e.Columns() {
			if generated[strings.ToLower(c)] {
				post = true
			}
		}
		if !post {
			gp.sourceFilters = append(gp.sourceFilters, text)
			continue
		}
		for _, c := range e.Columns() {
			if !have[c] {
				return nil, fmt.Errorf("COLUMN_NOT_FOUND: %s: filter %q names %q, which is not an output column of the block",
					b.Name, text, c)
			}
		}
		gp.postFilters = append(gp.postFilters, text)
	}
	return gp, nil
}

// generateStream expands every batch. Empty results are not passed on: an
// input batch whose rows all explode to nothing has nothing to say.
func generateStream(s frame.Stream, gp *genPlan, limited bool) frame.Stream {
	// A generator is batch-local, so batches are expanded on the pool and come
	// out in input order; the ones that expand to nothing are dropped after.
	// A block with a limit expands one batch at a time instead: the pool reads
	// ahead of its consumer, and a limit is a promise to stop reading.
	workers := projectWorkers()
	if limited {
		workers = 1
	}
	expanded := parallelMap(s, workers, func(batch *frame.Frame) (*frame.Frame, error) {
		return batch.Generate(gp.src, gp.kind, gp.outer, gp.gen, gp.keep)
	})
	return func(yield func(*frame.Frame, error) bool) {
		for out, err := range expanded {
			if err != nil {
				yield(nil, err)
				return
			}
			if out.NumRows() == 0 {
				continue
			}
			if !yield(out, nil) {
				return
			}
		}
	}
}

// limitStream passes on the first n rows and stops reading: once the cap is
// met the upstream is not asked for another batch.
func limitStream(s frame.Stream, n int) frame.Stream {
	return func(yield func(*frame.Frame, error) bool) {
		seen := 0
		for batch, err := range s {
			if err != nil {
				yield(nil, err)
				return
			}
			if seen+batch.NumRows() > n {
				batch = batch.Slice(0, n-seen)
			}
			seen += batch.NumRows()
			if !yield(batch, nil) || seen >= n {
				return
			}
		}
	}
}

// blockStream is a block's rows after its projection and generator: the
// streaming half of a block, over whatever batches the source produced. Run
// calls it, and so does everything that wants to run a block over rows it
// already holds.
func blockStream(in []frame.Field, s frame.Stream, b contract.Block, gp *genPlan) ([]frame.Field, frame.Stream, error) {
	fields, out, err := projectStream(in, s, b.Columns)
	if err != nil {
		return nil, nil, err
	}
	if gp == nil {
		return fields, out, nil
	}
	out = generateStream(out, gp, b.Limit != nil)
	if out, err = filterStream(gp.fields, out, gp.postFilters); err != nil {
		return nil, nil, err
	}
	if b.Limit != nil {
		out = limitStream(out, *b.Limit)
	}
	return gp.fields, out, nil
}

// ApplyBlock runs a block's projection, generator, post-generator filters and
// limit over rows already in memory, a batch at a time, and returns the
// result as one frame. batchRows <= 0 passes the frame whole. It is the
// streaming path of Run without a source, which is what lets a harness compare
// the engine's answer with Spark's on a dataset it built itself.
func ApplyBlock(in *frame.Frame, b contract.Block, batchRows int) (*frame.Frame, error) {
	gp, err := planGenerator(b)
	if err != nil {
		return nil, err
	}
	var s frame.Stream
	if batchRows > 0 {
		s = frame.Batches(in, batchRows)
	} else {
		s = frame.Of(in)
	}
	// The source's share of the block, which a real source applies on the way
	// in: the filters that name no generated column, and — with no generator
	// to say otherwise — the limit.
	filters := b.Filters
	if gp != nil {
		filters = gp.sourceFilters
	}
	if s, err = filterStream(in.Fields, s, filters); err != nil {
		return nil, err
	}
	if gp == nil && b.Limit != nil {
		s = limitStream(s, *b.Limit)
	}
	fields, out, err := blockStream(in.Fields, s, b, gp)
	if err != nil {
		return nil, err
	}
	res, err := frame.Collect(out)
	if err != nil {
		return nil, err
	}
	if res == nil {
		res = frame.New(fields)
	}
	return res, nil
}
