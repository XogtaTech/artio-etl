package joins

import (
	"container/heap"
	"fmt"
	"strings"

	"github.com/xogtatech/etl-engine-go/internal/frame"
	"github.com/xogtatech/etl-engine-go/internal/memory"
	"github.com/xogtatech/etl-engine-go/internal/spill"
)

// The spilling join, for when the build side does not fit in the budget.
//
// Both sides are hashed into the same number of partitions, so a left row in
// partition 3 can only match a right row in partition 3. Each pair is then an
// ordinary in-memory hash join over a slice of the data. Nothing about the
// answer changes; only how much of it is resident at once.
//
// Two properties are worth stating because they are what make this safe to
// substitute for the in-memory path rather than a second, differently-behaved
// engine:
//
//   - The output is in the same order. Left rows are written to their partition
//     in input order, so each partition's output is ascending by input index,
//     and a k-way merge over the partitions restores the exact sequence the
//     in-memory join produces. `TestSpillingJoinMatchesInMemoryJoin` asserts
//     row-for-row equality rather than set equality, which is the assertion that
//     would catch this drifting.
//   - A null key still never matches. Null-keyed left rows cannot be hashed to a
//     partition, so they go to a partition of their own that is joined against
//     nothing — which is the correct answer for all four types here, and is what
//     keeps an anti join finding the order whose customer is null.

// maxParts caps the partition count.
//
// Higher is not better: each partition is a file with a 64KiB write buffer, so
// the buffers alone reach the budget's own scale, and a run with few rows per
// partition spends more time in per-file overhead than in joining. When the
// build side is so large that even 128 partitions do not bring a slice under
// the budget, the slice is joined anyway and the budget is exceeded for that
// partition — recursive re-partitioning is the standard answer and is not
// implemented here.
const maxParts = 128

// tableOverhead is how much more a hash table costs than the rows it indexes.
//
// The map holds a string key per distinct value plus a []int of positions, and
// Go's map keeps spare bucket capacity to stay below its load factor. Three is
// a working figure from the join benchmark rather than a derivation, and it
// errs high: over-partitioning costs some throughput, while under-partitioning
// costs the guarantee the flag was set to obtain.
const tableOverhead = 3

// chooseParts picks the partition count from the build side's size.
func chooseParts(buildBytes, budget int64) int {
	if budget <= 0 || buildBytes <= 0 {
		return 1
	}
	need := (buildBytes*tableOverhead + budget - 1) / budget
	if need < 2 {
		return 2
	}
	if need > maxParts {
		return maxParts
	}
	return int(need)
}

// canSpill reports whether a join type is handled by the spilling path.
//
// The same four as the partitioned path, and for the same reason: all are
// driven by probing from the left, so a partition can be finished and forgotten.
// A full join additionally needs the right rows that nothing matched, which
// means carrying a matched-set across every partition; a right join is that
// with the sides swapped. Both keep the in-memory path.
func canSpill(t Type) bool { return canParallelise(t) }

// graceJoin runs the join with at most one partition of the build side resident.
func graceJoin(
	left, right *frame.Frame, lIdx, rIdx []int, spec Spec, budget memory.Budget,
) (*Result, error) {
	parts := chooseParts(memory.SizeOfFrame(right), budget.Allocated)

	// Output schema. Semi and anti emit left columns only — they answer a
	// question about the right side rather than reading from it.
	var fields []frame.Field
	var keep []int
	var err error
	if spec.Type == Semi || spec.Type == Anti {
		fields = append([]frame.Field{}, left.Fields...)
	} else {
		fields, keep, err = outputSchema(left, right, rIdx)
		if err != nil {
			return nil, err
		}
	}

	rightRun, err := spill.NewRun(budget.Dir, "right", parts)
	if err != nil {
		return nil, err
	}
	defer rightRun.Close()

	// A right row with a null key matches nothing, and none of these four types
	// emit unmatched right rows, so it never has to reach disk.
	//
	// The row buffer is reused: the encoder writes each row out before the next
	// call overwrites it, so spilling a frame costs one materialised row rather
	// than one per row on top of the frame itself.
	var kb strings.Builder
	rbuf := make([]frame.Value, right.NumCols())
	for i := 0; i < right.NumRows(); i++ {
		k, ok := keyAt(right, i, rIdx, &kb)
		if !ok {
			continue
		}
		rbuf = right.RowInto(i, rbuf)
		if err := rightRun.Write(bucketOf(k, parts), spill.Row{Index: int64(i), Values: rbuf}); err != nil {
			return nil, err
		}
	}
	if err := rightRun.Seal(); err != nil {
		return nil, err
	}

	// The extra partition, index `parts`, is the home for null-keyed left rows.
	// It is joined against an empty table, which is exactly "matched nothing".
	leftRun, err := spill.NewRun(budget.Dir, "left", parts+1)
	if err != nil {
		return nil, err
	}
	defer leftRun.Close()

	lbuf := make([]frame.Value, left.NumCols())
	for i := 0; i < left.NumRows(); i++ {
		part := parts
		if k, ok := keyAt(left, i, lIdx, &kb); ok {
			part = bucketOf(k, parts)
		}
		lbuf = left.RowInto(i, lbuf)
		if err := leftRun.Write(part, spill.Row{Index: int64(i), Values: lbuf}); err != nil {
			return nil, err
		}
	}
	if err := leftRun.Seal(); err != nil {
		return nil, err
	}

	outRun, err := spill.NewRun(budget.Dir, "out", parts+1)
	if err != nil {
		return nil, err
	}
	defer outRun.Close()

	for p := 0; p <= parts; p++ {
		if err := joinPartition(
			p, parts, leftRun, rightRun, outRun, lIdx, rIdx, keep, right.Fields, spec,
		); err != nil {
			return nil, err
		}
	}
	if err := outRun.Seal(); err != nil {
		return nil, err
	}

	out := frame.NewSized(fields, left.NumRows())
	if err := mergeRuns(outRun, out); err != nil {
		return nil, err
	}
	return &Result{
		Frame:      applyAliases(out, spec.Aliases),
		Spilled:    true,
		Partitions: parts,
	}, nil
}

// joinPartition joins one aligned pair of partitions, writing its output to the
// matching output partition. Only this partition's right rows are resident.
func joinPartition(
	p, parts int,
	leftRun, rightRun, outRun *spill.Run,
	lIdx, rIdx, keep []int,
	rightFields []frame.Field,
	spec Spec,
) error {
	table := map[string][]int{}
	var buildRows []spill.Row
	if p < parts {
		var err error
		buildRows, err = rightRun.Load(p)
		if err != nil {
			return err
		}
		for i, r := range buildRows {
			// The key is recomputed rather than spilled alongside the row: it is
			// derivable from the row, and writing it would put the widest string
			// in the row on disk twice.
			if k, ok := keyOf(r.Values, rIdx); ok {
				table[k] = append(table[k], i)
			}
		}
	}

	reader, err := leftRun.Reader(p)
	if err != nil {
		return err
	}
	defer reader.Close()

	for {
		lrow, ok, err := reader.Next()
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}

		var hits []int
		if k, keyed := keyOf(lrow.Values, lIdx); keyed {
			hits = table[k]
		}

		switch spec.Type {
		case Semi, Anti:
			if (spec.Type == Semi) == (len(hits) > 0) {
				if err := outRun.Write(p, spill.Row{Index: lrow.Index, Values: lrow.Values}); err != nil {
					return err
				}
			}
		default:
			if len(hits) == 0 {
				if spec.Type == Left {
					row := append(append([]frame.Value{}, lrow.Values...), nullsFor(rightFields, keep)...)
					if err := outRun.Write(p, spill.Row{Index: lrow.Index, Values: row}); err != nil {
						return err
					}
				}
				continue
			}
			for _, ri := range hits {
				row := append(append([]frame.Value{}, lrow.Values...), project(buildRows[ri].Values, keep)...)
				if err := outRun.Write(p, spill.Row{Index: lrow.Index, Values: row}); err != nil {
					return err
				}
			}
		}
	}
}

// cursor is one output partition part-way through the merge.
type cursor struct {
	reader *spill.Reader
	row    spill.Row
	part   int
}

// mergeHeap orders cursors by the input row that produced their current output
// row, so popping it repeatedly yields the whole result in input order.
//
// Every output row carrying a given index comes from a single partition, since
// a left row is written to exactly one — so rows sharing an index are already
// adjacent within one run, and the merge keeps them adjacent. That is what
// makes the order identical to the in-memory join's rather than merely sorted.
type mergeHeap []*cursor

func (h mergeHeap) Len() int            { return len(h) }
func (h mergeHeap) Less(i, j int) bool  { return h[i].row.Index < h[j].row.Index }
func (h mergeHeap) Swap(i, j int)       { h[i], h[j] = h[j], h[i] }
func (h *mergeHeap) Push(x interface{}) { *h = append(*h, x.(*cursor)) }
func (h *mergeHeap) Pop() interface{} {
	old := *h
	n := len(old)
	last := old[n-1]
	*h = old[:n-1]
	return last
}

// mergeRuns walks every output partition in lockstep, appending rows to out in
// input order. Only one row per partition is resident.
func mergeRuns(outRun *spill.Run, out *frame.Frame) error {
	h := &mergeHeap{}
	defer func() {
		for _, c := range *h {
			c.reader.Close()
		}
	}()

	for p := 0; p < outRun.Parts(); p++ {
		reader, err := outRun.Reader(p)
		if err != nil {
			return err
		}
		row, ok, err := reader.Next()
		if err != nil {
			reader.Close()
			return err
		}
		if !ok {
			reader.Close()
			continue
		}
		*h = append(*h, &cursor{reader: reader, row: row, part: p})
	}
	heap.Init(h)

	for h.Len() > 0 {
		c := (*h)[0]
		if err := out.Append(c.row.Values); err != nil {
			return fmt.Errorf("SPILL_FAILED: %w", err)
		}
		row, ok, err := c.reader.Next()
		if err != nil {
			return err
		}
		if !ok {
			c.reader.Close()
			heap.Pop(h)
			continue
		}
		c.row = row
		heap.Fix(h, 0)
	}
	return nil
}
