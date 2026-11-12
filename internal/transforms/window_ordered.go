package transforms

import (
	"github.com/xogtatech/snook-etl/internal/frame"
	"github.com/xogtatech/snook-etl/internal/memory"
)

// WindowOrdered is a block's window answers handed out in the plan's order
// instead of the frame's: a piece is a run of whole partitions, its rows
// gathered out of the frame side by side and its answers computed over those
// rows alone. Nothing is scattered back to the rows' input positions, so no
// answer outlives the piece it belongs to: what is held is the frame, the
// plan and the pieces in flight, where the input-ordered form (WindowChunks)
// holds every row's answers until the row's turn comes.
//
// The rows come out partition by partition, each partition in its window's
// order. It is the form for a block that does not ask for its input order to
// be kept.
type WindowOrdered struct {
	calls []WindowCall
	in    *frame.Frame
	index map[string]int
	pl    *winPlan
	cuts  []planChunk
	ident []int32
}

// ComputeWindowOrdered plans the block's windows over the frame and cuts the
// plan into pieces of about pieceRows rows. It answers false, and the caller
// keeps the input-ordered form, when the calls do not share one OVER clause
// (there is then no one order to emit in), when a partition is larger than
// maxPartRows (a piece is evaluated on one core and held whole), or when the
// frame is empty.
func ComputeWindowOrdered(
	calls []WindowCall, in *frame.Frame, index map[string]int, pieceRows, maxPartRows int,
) (*WindowOrdered, bool, error) {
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
	wo := &WindowOrdered{calls: calls, in: in, index: index, pl: pl}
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

// Pieces is how many pieces Get answers for.
func (wo *WindowOrdered) Pieces() int { return len(wo.cuts) }

// Get builds piece c: the frame's columns for the piece's rows, in the plan's
// order, and the answer columns for those rows, one per call. It runs on the
// calling goroutine and may be called for different pieces concurrently.
func (wo *WindowOrdered) Get(c int) (*frame.Frame, []*frame.Column, error) {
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
		sp.starts[p-ch.p0] = pl.starts[p] - int32(lo)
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
