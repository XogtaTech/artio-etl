package execute

import (
	"fmt"
	"os"
	"strconv"
	"sync/atomic"

	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/predicate"
	"github.com/xogtatech/artio-etl/internal/transforms"
)

// windowColumns computes the block's window columns over the whole frame and
// returns frame in with those columns appended, plus the position of each in
// the result, ready for applyWindowed. A frame with no window column comes
// back as it was.
// WindowChunkRows is the chunk a window block is streamed in; a test sets
// it small to exercise many chunks over a small frame.
var WindowChunkRows = envInt("ARTIO_WINDOW_CHUNK_ROWS", 1<<17)

// windowBatches is the block's frame with its window columns, a batch of
// chunkRows rows at a time: the frame's own columns as views, the window
// answers as the chunk computed for those rows (windowChunks), which the
// batch owns and lets go of when it is done. Nothing holds every row's
// answers at once past the computation itself.
func (p *Projection) WindowBatches(in *frame.Frame, chunkRows int) (frame.Stream, map[int]int, error) {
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
func (p *Projection) windowChunks(in *frame.Frame, chunkRows int) ([]frame.Field, map[int]int, *transforms.WindowChunks, error) {
	fields, at, calls := p.windowCalls(in.Fields)
	if len(calls) == 0 {
		return fields, at, nil, nil
	}
	wc, err := transforms.ComputeWindowColumnsChunked(calls, in, p.Index, chunkRows)
	if err != nil {
		return nil, nil, nil, err
	}
	return fields, at, wc, nil
}

// WindowOrderedRows is the piece a window block is streamed in when it is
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
// anyway. WindowOrderedWhen is that choice; ARTIO_WINDOW_ORDERED=always or
// never takes it away, for a measurement or a test of one form.
var (
	WindowOrderedRows    = envInt("ARTIO_WINDOW_ORDERED_ROWS", 1<<17)
	windowOrderedMaxPart = envInt("ARTIO_WINDOW_ORDERED_MAX_PART", 1<<20)
	WindowOrderedWhen    = os.Getenv("ARTIO_WINDOW_ORDERED")
)

// windowOrdered is windowBatches for a block that does not ask for its input
// order: piece c of the answer is the frame's rows of a run of whole window
// partitions, in the window's order, with their window answers, built when
// asked for and by whoever asks (so the pieces are built concurrently). ok is
// false when the block cannot be answered that way (see
// transforms.ComputeWindowOrdered) or is cheaper answered the other way, and
// the caller keeps windowBatches.
func (p *Projection) WindowOrdered(in *frame.Frame, pieceRows int) (
	piece func(c int) (*frame.Frame, error), pieces int, at map[int]int, ok bool, err error,
) {
	fields, at, calls := p.windowCalls(in.Fields)
	if len(calls) == 0 {
		return nil, 0, nil, false, nil
	}
	switch WindowOrderedWhen {
	case "always":
	case "never":
		return nil, 0, nil, false, nil
	default:
		if !transforms.OrderedMovesLess(calls, in) {
			return nil, 0, nil, false, nil
		}
	}
	wo, ok, err := transforms.ComputeWindowOrdered(calls, in, p.Index, pieceRows, windowOrderedMaxPart)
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

// WindowTopWhen is ARTIO_WINDOW_TOP: never keeps the full plan where the
// bounded form would have answered, for a measurement or a test of one form.
var WindowTopWhen = os.Getenv("ARTIO_WINDOW_TOP")

// WindowTopBlocks counts the window blocks answered in the bounded form, for
// the tests that need to know it ran.
var WindowTopBlocks atomic.Int64

// windowTop is windowBatches for a block whose window columns are row_number
// and whose reader keeps only the rows numbered up to a bound (conjuncts, the
// reader's filter: "recency <= 3"). Piece c is the kept rows among rows
// c*chunkRows.. of the frame, in the frame's order, with their numbers: the
// rows past the bound are never numbered, gathered or projected (see
// transforms.WindowTop). The conjuncts are still the caller's to apply; only
// rows the bound alone discards are missing. ok is false when the block is
// not of that shape, and the caller computes the windows in full.
func (p *Projection) WindowTop(in *frame.Frame, conjuncts []*predicate.Expr, chunkRows int) (
	piece func(c int) (*frame.Frame, error), pieces int, at map[int]int, ok bool, err error,
) {
	if WindowTopWhen == "never" {
		return nil, 0, nil, false, nil
	}
	fields, at, calls := p.windowCalls(in.Fields)
	k := p.RowNumberBound(conjuncts, at)
	if len(calls) == 0 || k == 0 {
		return nil, 0, nil, false, nil
	}
	wt, ok, err := transforms.ComputeWindowTop(calls, in, p.Index, k)
	if err != nil || !ok {
		return nil, 0, nil, false, err
	}
	WindowTopBlocks.Add(1)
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
func (p *Projection) RowNumberBound(conjuncts []*predicate.Expr, winAt map[int]int) int {
	window := map[string]bool{}
	for i := range winAt {
		if p.Fields[i].Kind == frame.KindInt {
			window[p.Fields[i].Name] = true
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
func (p *Projection) windowCalls(in []frame.Field) ([]frame.Field, map[int]int, []transforms.WindowCall) {
	fields := append([]frame.Field{}, in...)
	at := map[int]int{}
	var windows []int
	for i, c := range p.Kept {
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
		c := p.Kept[i]
		calls[k] = transforms.WindowCall{
			Call: transforms.Call{
				Fn:   c.Transform.Fn,
				Args: literalArgs(c.Transform.Args),
			},
			Window:   windowOf(c.Transform.Window),
			OwnerIdx: p.Src[i],
			Field:    p.Fields[i],
		}
	}
	for _, i := range windows {
		f := p.Fields[i]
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
func (p *Projection) EarlyFilters(conjuncts []*predicate.Expr, winAt map[int]int) ([]*predicate.Expr, map[string]int) {
	index := map[string]int{}
	for i, c := range p.Kept {
		name := p.Fields[i].Name
		switch {
		case c.Transform == nil:
			index[name] = p.Src[i]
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
