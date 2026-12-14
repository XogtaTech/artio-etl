package execute

import (
	"fmt"
	"sync"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/predicate"
	"github.com/xogtatech/artio-etl/internal/transforms"
	"github.com/xogtatech/artio-etl/internal/window"
)

// projection is a block's declared columns, resolved against a schema once so
// that every batch does not repeat the work.
type Projection struct {
	Fields []frame.Field
	Kept   []contract.Column
	Index  map[string]int
	Src    []int
}

// KeptColumns is the columns a block exposes, in order: the ones marked keep,
// or all of them when none is.
func KeptColumns(cols []contract.Column) []contract.Column {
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

func NewProjection(in []frame.Field, cols []contract.Column) (*Projection, error) {
	index := map[string]int{}
	for i, fl := range in {
		index[fl.Name] = i
	}
	kept := KeptColumns(cols)

	fields, err := ProjectedFields(cols)
	if err != nil {
		return nil, err
	}
	p := &Projection{Kept: kept, Index: index, Fields: fields, Src: make([]int, len(kept))}
	for i, c := range kept {
		j, ok := index[c.Name]
		if !ok {
			return nil, fmt.Errorf("COLUMN_NOT_FOUND: %q is not in the source", c.Name)
		}
		p.Src[i] = j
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
func (p *Projection) Apply(in *frame.Frame) (*frame.Frame, error) {
	return p.ApplyWith(in, 1)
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
func (p *Projection) ApplyWith(in *frame.Frame, workers int) (*frame.Frame, error) {
	return p.ApplyWindowed(in, nil, workers)
}

// applyWindowed is applyWith for a frame that already carries the answers of
// the block's window columns: winAt maps a kept column's position to the
// column of in that holds its value, and such a column is taken from there
// instead of being computed. This is what lets a block with a window function
// compute the windows once over the whole frame and then run everything else a
// morsel at a time.
func (p *Projection) ApplyWindowed(in *frame.Frame, winAt map[int]int, workers int) (*frame.Frame, error) {
	cols := make([]*frame.Column, len(p.Kept))
	errs := make([]error, len(p.Kept))
	var todo, windows []int
	for i, c := range p.Kept {
		switch {
		case c.Transform == nil:
			cols[i] = in.Col(p.Src[i]).View()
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
		c := p.Kept[i]
		src := in.Col(p.Src[i])
		if c.Transform.Window != nil {
			out, err := window.ComputeColumn(transforms.Call{
				Fn:   c.Transform.Fn,
				Args: literalArgs(c.Transform.Args),
			}, windowOf(c.Transform.Window), p.Src[i], in, p.Index, p.Fields[i])
			if err != nil {
				errs[i] = err
				return
			}
			cols[i] = out
			return
		}
		call := transforms.Call{Fn: c.Transform.Fn, OwnerName: c.Name, Args: literalArgs(c.Transform.Args)}
		cols[i], errs[i] = transforms.EvalColumn(call, src, in, p.Index, p.Fields[i])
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
	return frame.NewFromColumns(p.Fields, cols), nil
}

// ProjectedFields is a block's output schema, from its declared columns alone.
//
// Nothing here consults a source, and it does not have to: the declared type
// wins over whatever a driver or an Arrow schema reports — that rule is what
// makes the two engines agree about a column whose database type is vague — so
// the shape of a block's output is a property of the document.
func ProjectedFields(cols []contract.Column) ([]frame.Field, error) {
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
	p, err := NewProjection(in, cols)
	if err != nil {
		return nil, nil, err
	}
	workers := 1
	for _, c := range p.Kept {
		if c.Transform != nil && c.Transform.Window == nil {
			workers = ProjectWorkers()
			break
		}
	}
	return p.Fields, ParallelMap(s, workers, p.Apply), nil
}

// FilterStream applies a node's filters to every batch.
//
// The expressions are compiled and their columns checked once, before a row is
// read, so a filter naming a column that does not exist fails the run rather
// than the tenth batch.
func FilterStream(fields []frame.Field, s frame.Stream, filters []string) (frame.Stream, error) {
	keep, err := FilterFunc(fields, filters)
	if err != nil || keep == nil {
		return s, err
	}
	// Each morsel is filtered by one worker of the pool, the same grain the
	// projection ahead of it runs at, and the survivors come out in input order.
	return ParallelMap(s, ProjectWorkers(), keep), nil
}

// FilterFunc compiles a node's filters against its schema once and returns the
// function that applies them to one batch, or nil when there are none.
func FilterFunc(fields []frame.Field, filters []string) (func(*frame.Frame) (*frame.Frame, error), error) {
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

func ApplyFilters(f *frame.Frame, filters []string) (*frame.Frame, error) {
	index := map[string]int{}
	for i, fl := range f.Fields {
		index[fl.Name] = i
	}
	exprs := make([]*predicate.Expr, len(filters))
	for i, s := range filters {
		e, err := predicate.Compile(s)
		if err != nil {
			return nil, err
		}
		// Validate column references before examining a single row.
		for _, c := range e.Columns() {
			if _, ok := index[c]; !ok {
				return nil, fmt.Errorf("COLUMN_NOT_FOUND: filter references unknown column %q", c)
			}
		}
		exprs[i] = e
	}

	out, err := selectRows(f, exprs, index)
	if err != nil {
		return nil, err
	}
	out.Fields = append([]frame.Field{}, f.Fields...)
	return out, nil
}
