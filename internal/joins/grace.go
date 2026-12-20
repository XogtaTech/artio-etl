package joins

import (
	"container/heap"
	"fmt"
	"strings"

	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/memory"
	"github.com/xogtatech/artio-etl/internal/spill"
)

// The spilling join, for when the build side does not fit in the budget.
//
// Both sides are hashed into the same number of partitions, so a left row in
// partition 3 can only match a right row in partition 3. Each pair is then an
// ordinary in-memory hash join over a slice of the data — the same `table` and
// the same key functions the resident join uses, re-bound to the partition read
// back off disk. Nothing about the answer changes; only how much of it is
// resident at once.
//
// Nothing here materialises a row either. A partition is written as batches of
// columns and read back as a frame, so the spilling path holds cells at the
// same 8 bytes the in-memory path does. That was not true of the first version,
// which wrote one `frame.Value` per cell and so spent more on encoding than the
// frame it was protecting was worth.
//
// Worth knowing before reaching for the budget: spilling no longer lowers peak
// memory on ordinary work, and the encoder is not the reason. What a join holds
// is its inputs, its hash table and its output, and the budget governs only the
// middle one — which columnar cells and the packed key together made cheap
// enough that partitioning has nothing left to save. `docs/MEMORY.md` §4 has
// the argument and §5 the numbers. The budget remains a guarantee about the
// table's size, which is what it was asked for; it is no longer an optimisation.
//
// Two properties are worth stating because they are what make this safe to
// substitute for the in-memory path rather than a second, differently-behaved
// engine:
//
//   - The output is in the same order. Left rows are written to their partition
//     in input order, so each partition's output is ascending by input index,
//     and a k-way merge over the partitions restores the exact sequence the
//     in-memory join produces. `TestSpillingJoinMatchesInMemoryJoinExactly`
//     asserts row-for-row equality rather than set equality, which is the
//     assertion that would catch this drifting.
//   - A null key still never matches. Null-keyed left rows cannot be hashed to a
//     partition, so they go to a partition of their own that is joined against
//     nothing — which is the correct answer for all four types here, and is what
//     keeps an anti join finding the order whose customer is null.

// maxParts caps the partition count.
//
// Higher is not better: each partition accumulates a batch before writing it,
// so the partition count multiplies the write-side memory, and a run with few
// rows per partition spends more time in per-file overhead than in joining.
// When the build side is so large that even 128 partitions do not bring a slice
// under the budget, the slice is joined anyway and the budget is exceeded for
// that partition — recursive re-partitioning is the standard answer and is not
// implemented here. That case is now reported rather than only written down:
// the largest partition is what Result.Held carries, so a run that could not
// be divided far enough says so instead of returning the size of its output
// and appearing to have kept a budget it did not.
const maxParts = 128

// What a build-side hash table costs, per row, measured on this machine by
// `TestTableCostEstimateMatchesReality`.
//
// These replace an earlier figure of three times the build frame's bytes, which
// was calibrated against a `map[string][]int` and became wrong in both
// directions once the table became a flat index over an int32 chain. The
// error was not small: a thirty-column build side costs about 1.2KB a row as a
// frame, so the old estimate claimed 3.6KB a row for a table that actually
// costs 40 bytes — ninety times too much, which would spill a join that fitted
// comfortably and then choose the maximum partition count to do it.
//
// The correction is not a better multiplier but a different variable. A hash
// table is sized by how many rows it indexes and how big their keys are. It is
// not sized by how wide the rows are, and the columns that are not part of the
// key do not appear in it at all.
const (
	// packedEntryBytes covers the table slots and the chain entry for an int64
	// key. The table is a power of two kept at most half full, so a row costs
	// between two and four 12-byte slots plus its 4-byte chain entry: 28 to
	// 52, and this is the middle. It does not vary with cardinality, because
	// the table is sized from the row count.
	packedEntryBytes = 40
	// renderedEntryBytes is the same for a string key — 20-byte slots, so 44
	// to 84 — excluding the key text itself, which is counted separately
	// because its length is the data's.
	renderedEntryBytes = 64
	// stringHeaderBytes is the pointer and length the table retains per key.
	stringHeaderBytes = 16
	// keySamples is how many keys are rendered to estimate their average
	// length. Rendering all of them to decide whether to spill would cost more
	// than the decision saves.
	keySamples = 64
)

// tableBytes estimates what a hash table over f's rows, keyed on idx, retains.
func tableBytes(f *frame.Frame, idx []int, packed bool) int64 {
	rows := int64(f.NumRows())
	if rows == 0 {
		return 0
	}
	if packed {
		return rows * packedEntryBytes
	}
	return rows * (renderedEntryBytes + averageKeyBytes(f, idx))
}

// averageKeyBytes samples the rendered key length, including the header the map
// retains for it.
//
// Striding across the frame rather than reading the first N matters for the
// same reason it does when sizing a spill: rows arriving from a source are
// often ordered, and a leading sample of an ordered frame is a biased one.
func averageKeyBytes(f *frame.Frame, idx []int) int64 {
	n := f.NumRows()
	stride := n / keySamples
	if stride < 1 {
		stride = 1
	}
	var b, part strings.Builder
	var total, count int64
	for i := 0; i < n; i += stride {
		if k, ok := keyAt(f, i, idx, &b, &part); ok {
			total += int64(len(k))
			count++
		}
	}
	if count == 0 {
		// Every sampled key was null. Nothing will be in the table, but the
		// estimate should not claim the table is free either.
		return stringHeaderBytes
	}
	return total/count + stringHeaderBytes
}

// The write-side batch bounds. A batch is held in memory until it is written,
// once per partition, so these are the floor and ceiling on memory the budget
// does not otherwise account for.
const (
	minBatchRows     = 64
	maxBatchRows     = 8192
	defaultBatchRows = 4096
)

// chooseParts picks the partition count so that one partition's table fits.
//
// It takes the table's estimated size, not the frame's: partitioning the build
// side divides the table, and dividing it enough times that a *frame* slice
// fits would be answering a question nobody asked.
func chooseParts(residentBytes, budget int64) int {
	if budget <= 0 || residentBytes <= 0 {
		return 1
	}
	// Against seven eighths of the budget, not all of it: batchRowsFor gives
	// the write buffers the other eighth, and the two used to divide the same
	// bytes twice. The headroom also absorbs what a hash does not divide
	// evenly — partitions come out within a few percent of each other rather
	// than exactly equal, and a partition a few percent over a budget it was
	// sized to fill exactly would report over-budget on an ordinary join. A
	// signal that fires on ordinary joins is one operators learn to ignore.
	usable := budget - budget/8
	if usable < 1 {
		usable = 1
	}
	need := (residentBytes + usable - 1) / usable
	if need < 2 {
		return 2
	}
	if need > maxParts {
		return maxParts
	}
	return int(need)
}

// batchRowsFor sizes the write-side batch from the budget.
//
// Every open partition accumulates one batch, so the cost is parts × batch ×
// row. Aiming that at an eighth of the budget leaves the rest for the thing the
// budget is actually for — the hash table over one partition — while keeping
// batches large enough that a write is worth making. The bounds matter more
// than the fraction: a batch of one row would reproduce the row-at-a-time
// encoding this replaced, and an unbounded one would reproduce the problem the
// budget exists to prevent.
func batchRowsFor(budget int64, parts int, rowBytes int64) int {
	if budget <= 0 {
		return defaultBatchRows
	}
	if rowBytes < 1 {
		rowBytes = 1
	}
	n := budget / 8 / int64(parts+1) / rowBytes
	if n < minBatchRows {
		return minBatchRows
	}
	if n > maxBatchRows {
		return maxBatchRows
	}
	return int(n)
}

// rowBytesOf is what one row of a frame retains, for sizing the batches.
func rowBytesOf(f *frame.Frame) int64 {
	if f.NumRows() == 0 {
		return 1
	}
	if n := memory.SizeOfFrame(f) / int64(f.NumRows()); n > 0 {
		return n
	}
	return 1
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
	if canPack(left, right, lIdx, rIdx) {
		return graceJoinOn(left, right, lIdx, rIdx, spec, budget, bindPacked, intBucket, true)
	}
	return graceJoinOn(left, right, lIdx, rIdx, spec, budget, bindString, stringBucket, false)
}

func graceJoinOn[K comparable](
	left, right *frame.Frame, lIdx, rIdx []int, spec Spec, budget memory.Budget,
	bind keyBinder[K], bucket func(K) uint64, packed bool,
) (*Result, error) {
	// What one partition costs is the slice of the build side it holds *and*
	// the table over it — joinPartition loads the partition's whole frame, all
	// columns, not just the key. Sizing the partition count from the table
	// alone was the budget's largest hole: a build side with anything beyond
	// its key column overshot by roughly the ratio of the row's width to the
	// key's, so a 4.8MiB build side under a 1MiB budget took two partitions
	// and held 2.4MiB. That is not a hostile shape, it is every join with a
	// payload.
	parts := chooseParts(right.Bytes()+tableBytes(right, rIdx, packed), budget.Allocated)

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
	width := len(left.Fields)
	batch := batchRowsFor(budget.Allocated, parts, rowBytesOf(left)+rowBytesOf(right))

	rightRun, err := spill.NewRun(budget.Dir, "right", parts, right.Fields, batch)
	if err != nil {
		return nil, err
	}
	defer rightRun.Close()

	// A right row with a null key matches nothing, and none of these four types
	// emit unmatched right rows, so it never has to reach disk.
	rkey := bind(right, rIdx)
	for i := 0; i < right.NumRows(); i++ {
		k, ok := rkey(i)
		if !ok {
			continue
		}
		if err := rightRun.Append(int(bucket(k)%uint64(parts)), right, i, int64(i)); err != nil { // #nosec G115 -- parts is the partition count (>= 1) and the remainder is < parts; int64(i) widens a row index of the right frame
			return nil, err
		}
	}
	if err := rightRun.Seal(); err != nil {
		return nil, err
	}

	// The extra partition, index `parts`, is the home for null-keyed left rows.
	// It is joined against an empty table, which is exactly "matched nothing".
	leftRun, err := spill.NewRun(budget.Dir, "left", parts+1, left.Fields, batch)
	if err != nil {
		return nil, err
	}
	defer leftRun.Close()

	lkey := bind(left, lIdx)
	for i := 0; i < left.NumRows(); i++ {
		part := parts
		if k, ok := lkey(i); ok {
			part = int(bucket(k) % uint64(parts)) // #nosec G115 -- parts is the partition count (>= 1), so the remainder is < parts and fits int
		}
		if err := leftRun.Append(part, left, i, int64(i)); err != nil {
			return nil, err
		}
	}
	if err := leftRun.Seal(); err != nil {
		return nil, err
	}

	outRun, err := spill.NewRun(budget.Dir, "out", parts+1, fields, batch)
	if err != nil {
		return nil, err
	}
	defer outRun.Close()

	// The largest partition is what the budget was meant to bound, so it is
	// what has to be measured. joinPartition has always returned it and the
	// caller has always dropped it, which left the one path that exists to
	// keep the budget as the one path that never said whether it had.
	var peak int64
	for p := 0; p <= parts; p++ {
		held, err := joinPartition(
			p, parts, leftRun, rightRun, outRun, lIdx, rIdx, keep, width, spec, bind,
		)
		if err != nil {
			return nil, err
		}
		if held > peak {
			peak = held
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
		Held:       peak,
	}, nil
}

// joinPartition joins one aligned pair of partitions, writing its output to the
// matching output partition. Only this partition's build side is resident, plus
// one batch of the probe side.
func joinPartition[K comparable](
	p, parts int,
	leftRun, rightRun, outRun *spill.Run,
	lIdx, rIdx, keep []int, width int,
	spec Spec, bind keyBinder[K],
) (int64, error) {
	var held int64
	var build *frame.Frame
	var t *table[K]
	if p < parts {
		loaded, _, err := rightRun.Load(p)
		if err != nil {
			return held, err
		}
		build = loaded
		if err := rowsFit(build.NumRows(), "right"); err != nil {
			return held, err
		}
		// The key is recomputed from the loaded partition rather than spilled
		// alongside it: it is derivable from the columns, and writing it would
		// put the key column on disk twice.
		t = newTable(nil, build.NumRows(), bind(build, rIdx))
		// What this shard costs: the slice of the build side it holds, and the
		// table over it. The largest shard is what the budget was meant to bound.
		held = build.Bytes() + int64(build.NumRows())*packedEntryBytes

		// The one place skew is knowable in advance, and therefore the place
		// to act on it. Partitioning has already divided the build side as far
		// as it can: rows that are genuinely equal hash to one partition, so a
		// partition that does not fit will not fit however many more there
		// are. That was previously discovered by probing it anyway and
		// reporting the peak afterwards, which is a measurement of a run that
		// has already held the memory.
		//
		// Stopping here holds one partition and no result. The alternative
		// that would let it finish — a block-nested-loop pass over the
		// oversized partition, keeping the budget at the cost of a scan per
		// block — is not implemented, and the refusal says so rather than
		// leaving the operator to guess whether more memory is the answer.
		if spec.Budget.Refuses(held) {
			return held, spec.Budget.Refusal(memory.ShapeSkew,
				fmt.Sprintf("join partition %d of %d", p+1, parts), held,
				"Raise --memory, or reduce the skew on the join key. Partitioning "+
					"cannot separate rows that share a key, so more partitions will not help")
		}
	}

	reader, err := leftRun.Reader(p)
	if err != nil {
		return held, err
	}
	defer reader.Close()

	if t == nil {
		// No build partition to match against: every probe row misses,
		// which a left or anti join still emits. The gather still wants a
		// right-hand source of the right schema to take its nulls from.
		t = emptyTable[K]()
		build = frame.New(rightRun.Fields())
	}
	tables := []*table[K]{t}
	hash := hashFor[K]()
	wantRight := spec.Type != Semi && spec.Type != Anti
	fields := outRun.Fields()

	for {
		probe, index, ok, err := reader.Next()
		if err != nil {
			return held, err
		}
		if !ok {
			return held, nil
		}
		// The resident join's shape, per batch read back: index pairs, then
		// one gather per column, then the batch goes to its output partition
		// whole. Each output row carries the input position of the probe
		// row that made it, which is how the merge restores input order.
		if err := rowsFit(probe.NumRows(), "left"); err != nil {
			return held, err
		}
		pr := probeGeneric(tables, hash, bind(probe, lIdx), 0, probe.NumRows(), spec.Type, wantRight, nil)
		if len(pr.l) == 0 {
			continue
		}
		out := frame.Gather(fields,
			gatherParts(probe, build, width, keep, lIdx, rIdx, []pairs{pr}, pairs{}), 1)
		idx := make([]int64, len(pr.l))
		for j, li := range pr.l {
			idx[j] = index[li]
		}
		if err := outRun.AppendBatch(p, out, idx); err != nil {
			return held, err
		}
	}
}

// cursor is one output partition part-way through the merge: the batch it is
// currently reading, and where it has got to inside it.
type cursor struct {
	reader *spill.Reader
	batch  *frame.Frame
	index  []int64
	pos    int
	part   int
}

// advance moves to the next row, reading the next batch when the current one
// runs out. It reports false at the end of the partition.
func (c *cursor) advance() (bool, error) {
	c.pos++
	for c.pos >= len(c.index) {
		batch, index, ok, err := c.reader.Next()
		if err != nil {
			return false, err
		}
		if !ok {
			return false, nil
		}
		c.batch, c.index, c.pos = batch, index, 0
	}
	return true, nil
}

func (c *cursor) at() int64 { return c.index[c.pos] }

// mergeHeap orders cursors by the input row that produced their current output
// row, so popping it repeatedly yields the whole result in input order.
//
// Every output row carrying a given index comes from a single partition, since
// a left row is written to exactly one — so rows sharing an index are already
// adjacent within one run, and the merge keeps them adjacent. That is what
// makes the order identical to the in-memory join's rather than merely sorted.
type mergeHeap []*cursor

func (h mergeHeap) Len() int            { return len(h) }
func (h mergeHeap) Less(i, j int) bool  { return h[i].at() < h[j].at() }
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
// input order. Only one batch per partition is resident.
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
		c := &cursor{reader: reader, part: p, pos: -1}
		ok, err := c.advance()
		if err != nil {
			reader.Close()
			return fmt.Errorf("SPILL_FAILED: %w", err)
		}
		if !ok {
			reader.Close()
			continue
		}
		*h = append(*h, c)
	}
	heap.Init(h)

	for h.Len() > 0 {
		c := (*h)[0]
		out.AppendCells(0, c.batch, c.pos, nil)
		ok, err := c.advance()
		if err != nil {
			return err
		}
		if !ok {
			c.reader.Close()
			heap.Pop(h)
			continue
		}
		heap.Fix(h, 0)
	}
	return nil
}
