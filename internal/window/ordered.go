package window

import (
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/memory"
	"github.com/xogtatech/artio-etl/internal/transforms"
)

// Ordered is a block's window answers handed out in the plan's order
// instead of the frame's: a piece is a run of whole partitions, its rows
// gathered out of the frame side by side and its answers computed over those
// rows alone. Nothing is scattered back to the rows' input positions, so no
// answer outlives the piece it belongs to: what is held is the frame, the
// plan and the pieces in flight, where the input-ordered form (Chunks)
// holds every row's answers until the row's turn comes.
//
// The rows come out partition by partition, each partition in its window's
// order. It is the form for a block that does not ask for its input order to
// be kept.
type Ordered struct {
	calls []Call
	in    *frame.Frame
	index map[string]int
	pl    *winPlan
	cuts  []planChunk
	ident []int32
}

// ComputeOrdered plans the block's windows over the frame and cuts the
// plan into pieces of about pieceRows rows. It answers false, and the caller
// keeps the input-ordered form, when the calls do not share one OVER clause
// (there is then no one order to emit in), when a partition is larger than
// maxPartRows (a piece is evaluated on one core and held whole), or when the
// frame is empty.
func ComputeOrdered(
	calls []Call, in *frame.Frame, index map[string]int, pieceRows, maxPartRows int,
) (*Ordered, bool, error) {
	n := in.NumRows()
	if n == 0 || len(calls) == 0 {
		return nil, false, nil
	}
	tasks, err := resolveWindowCalls(calls, in, index, func(partIdx []int, order []windowOrderCol) *winPlan {
		return planFor(in, partIdx, order)
	})
	if err != nil {
		return nil, false, err
	}
	pl := tasks[0].pl
	for k := range tasks {
		if tasks[k].pl != pl {
			return nil, false, nil
		}
	}
	pieceRows = max(pieceRows, 1)
	wo := &Ordered{calls: calls, in: in, index: index, pl: pl}
	np, p0, widest := pl.parts(), 0, 0
	for p := 0; p < np; p++ {
		if int(pl.starts[p+1]-pl.starts[p]) > maxPartRows {
			return nil, false, nil
		}
		if rows := int(pl.starts[p+1] - pl.starts[p0]); rows >= pieceRows || p == np-1 {
			wo.cuts = append(wo.cuts, planChunk{p0, p + 1})
			widest = max(widest, rows)
			p0 = p + 1
		}
	}
	wo.ident = make([]int32, widest)
	for i := range wo.ident {
		wo.ident[i] = int32(i)
	}
	// The plan's scratch is garbage once the plan stands.
	memory.Reclaim()
	return wo, true, nil
}

// OrderedMovesLess reports whether answering the calls in the plan's order
// moves less per row than answering them in the frame's. The ordered form
// gathers every column of the frame into the plan's order, once. The
// input-ordered form leaves the frame where it is and scatters each answer
// back to its row: four bytes for an integer ranking or a navigation
// function's index, eight for a fractional ranking or an aggregate, and for a
// navigation function the value its index then fetches. Both movements are a
// cache miss per row per column at any size worth asking about, so the bytes
// are the cost, and they are also what each form holds beyond the frame while
// it runs.
//
// Measured at 50M rows on 48 threads over a frame of four bigint columns, 32
// bytes a row, four writers, one run to a process (fifteenth round), by the
// bytes of answers a row: 4 (one ranking), input order 18% faster and no
// larger; 20 (two rankings and a lag), input order 5% faster; 32 (and a lead),
// level, input order 4% smaller; 44 (and a first_value), the plan's order 4%
// faster and 7% smaller; 56 (and a last_value), 5 to 7% faster and 8% smaller;
// 92 (window_wide's eleven columns), 22% faster and a tenth smaller, a fifth
// with twelve writers. A tie goes to input order.
func OrderedMovesLess(calls []Call, in *frame.Frame) bool {
	rows := 0
	for i := 0; i < in.NumCols(); i++ {
		rows += in.Col(i).MoveBytes()
	}
	answers := 0
	for _, wc := range calls {
		switch fn := wc.Call.Fn; {
		case transforms.WindowNavigation(fn):
			answers += 4 + in.Col(wc.OwnerIdx).MoveBytes()
		case transforms.WindowAggregate(fn) || !rankingInt32(fn):
			answers += 8
		default:
			answers += 4
		}
	}
	return answers > rows
}

// Pieces is how many pieces Get answers for.
func (wo *Ordered) Pieces() int { return len(wo.cuts) }

// Get builds piece c: the frame's columns for the piece's rows, in the plan's
// order, and the answer columns for those rows, one per call. It runs on the
// calling goroutine and may be called for different pieces concurrently.
func (wo *Ordered) Get(c int) (*frame.Frame, []*frame.Column, error) {
	ch, pl := wo.cuts[c], wo.pl
	lo, hi := int(pl.starts[ch.p0]), int(pl.starts[ch.p1])
	n := hi - lo
	parts := make([][]frame.GatherPart, wo.in.NumCols())
	for i := range parts {
		parts[i] = []frame.GatherPart{{Src: wo.in.Col(i), Idx: pl.perm[lo:hi]}}
	}
	rows := frame.Gather(wo.in.Fields, parts, 1)

	// The piece's own plan: its rows are in order already, so the permutation
	// is the identity and the partitions are the frame's, moved down.
	sp := &winPlan{n: n, perm: wo.ident[:n], seq: true, chunks: []planChunk{{0, ch.p1 - ch.p0}}}
	sp.starts = make([]int32, ch.p1-ch.p0+1)
	for p := ch.p0; p <= ch.p1; p++ {
		sp.starts[p-ch.p0] = pl.starts[p] - int32(lo) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
	}
	if pl.peer != nil {
		sp.peer = pl.peer[lo:hi]
	}
	tasks, err := resolveWindowCalls(wo.calls, rows, wo.index, func([]int, []windowOrderCol) *winPlan { return sp })
	if err != nil {
		return nil, nil, err
	}
	if err := evaluateWindowTasks(tasks, n, n, 1, false); err != nil {
		return nil, nil, err
	}
	cols := make([]*frame.Column, len(tasks))
	for k := range tasks {
		if cols[k], err = tasks[k].finishChunk(rows, 0, 0, n, 1); err != nil {
			return nil, nil, err
		}
	}
	return rows, cols, nil
}
