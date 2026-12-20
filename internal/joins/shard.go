package joins

import (
	"container/heap"
	"fmt"
	"iter"
	"sync"
	"sync/atomic"

	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/memory"
	"github.com/xogtatech/artio-etl/internal/spill"
)

// The sharded join: both sides co-partitioned on the join key, on the way in.
//
// `graceJoin` already shards both sides — that is what makes a partitioned hash
// join work at all, since equal keys hash equally and so shard p of one side
// can only match shard p of the other. What it could not do is *save* anything,
// because it takes two frames. By the time it is called both sides are already
// whole in memory, so writing shards of them to disk is pure addition, and the
// measurements in `docs/MEMORY.md` §5 say exactly that: spilling cost more peak
// memory than not spilling, on every shape.
//
// The sharding was never the problem. Sharding something already resident was.
//
// This does it on arrival. Both sides come in as streams, each batch is
// partitioned by key and written straight out, and nothing accumulates: what
// the join holds is one build shard, its table, and a batch each way. The
// output is streamed too, merged back into input order as it goes.
//
// It is the composition of the two mechanisms rather than a third one. The
// budget bounds the table, the seam bounds the inputs and the output, and the
// sharding is what lets the build side be bigger than the budget without either
// of those stopping being true.
//
// # The build side is still consumed first, and still whole — on disk
//
// A hash join cannot answer anything about its first probe row until it has
// seen every build row, so the build stream is drained before the probe stream
// starts. Draining it to disk rather than to memory is the whole trick.
//
// There is a fast path worth having: while the build side is being drained it
// is accumulated in memory, and if the stream ends before the budget is reached
// nothing is written at all and the resident probe-streaming join runs instead.
// A dimension table joined to a fact table takes that path every time.

// Stats records what a streaming join did.
//
// It exists for the same reason Result.Spilled does: a run that silently went
// to disk is a support question, and a run that reports it sharded is a budget
// that needs raising. A nil *Stats is fine when the caller does not care.
type Stats struct {
	// Sharded records that both sides were partitioned to disk, and over how
	// many shards. False means the build side fitted and nothing was written.
	Sharded    bool
	Partitions int
	// BuildRows is how many rows the build side turned out to hold, which a
	// stream does not know until it has been consumed.
	BuildRows int
	// Held estimates what the join retained at its peak: the shards in flight
	// and the write buffers behind them.
	Held int64
	// OverBudget records that Held exceeded the budget — that sharding was not
	// enough, and the run held more than it was allowed to.
	OverBudget bool
}

func (s *Stats) set(sharded bool, parts, buildRows int) {
	if s == nil {
		return
	}
	s.Sharded, s.Partitions, s.BuildRows = sharded, parts, buildRows
}

// hold records what the join retained at its peak, and whether that was inside
// the budget.
//
// Recording is not refusing, and for a while this path did only the first. The
// resident join learned to stop rather than exceed a stated ceiling; the
// streaming one — the path a pipeline actually takes — kept setting OverBudget
// and carrying on, which is the same promise broken in the place it matters
// more. refuse() below is the other half.
//
// A streaming join reported nothing here for as long as it existed, which meant
// a run holding gigabytes under a 64MiB budget said it had succeeded. The frame
// path has carried Result.Held and Result.OverBudget since the budget was found
// to be a promise it could not keep; this is the same admission on the path that
// pipelines actually take.
func (s *Stats) hold(held, budget int64) {
	if s == nil {
		return
	}
	s.Held = held
	s.OverBudget = budget > 0 && held > budget
}

// writeBufferBytes is what the open shards cost before a row is joined.
//
// Every shard keeps an unwritten batch in each of the three runs — the two
// inputs and the output — so the count multiplies. This is memory the budget
// never accounted for, and on a wide row it is larger than the thing the budget
// was watching: 128 shards of 64 rows at 10KB a row is about 250MB against a
// 64MiB budget.
// refuse reports the budget violation the caller must stop on, or nil.
//
// What is measured is the working set — the shards in flight and the write
// buffers behind them — and deliberately not the size of the result. A
// streaming join does not hold its output: batches pass through it to whoever
// is consuming them, and a fan-out that would be refused on the resident path
// is the case streaming exists to handle. Refusing here because a large answer
// went by would be enforcing a ceiling on something that was never on the
// heap.
// refuseHeld is the budget check, taking the figure rather than reading it off
// a Stats.
//
// It used to be a method on *Stats that began `if s == nil || ...`, which meant
// a caller passing no statistics got no enforcement: the same fixture refused
// with statistics and succeeded without them. The runner passes them, so the
// bypass sat in the operator API rather than in any pipeline — which is the
// kind of hole that survives until somebody else calls the function. Recording
// a number and enforcing it are now separate concerns, and only one of them is
// optional.
func refuseHeld(budget memory.Budget, where string, held int64) error {
	if !budget.Refuses(held) {
		return nil
	}

	return budget.Refusal(memory.ShapeSkew, where, held,
		"Raise --memory, or reduce the skew on the join key. This is the working set — "+
			"the shards held at once and the buffers behind them — and not the size of the "+
			"result, which streams past without being held")
}

func writeBufferBytes(parts, batchRows int, rowBytes int64) int64 {
	return int64(parts+1) * int64(batchRows) * rowBytes * 3
}

// ExecuteSharded joins two streams, co-partitioning both sides by the join key
// so that neither is ever whole in memory.
//
// A budget of zero means unbounded, in which case the build side is collected
// and this degenerates to ExecuteStream — the same rule the rest of the package
// follows, that no declared budget means the behaviour that predates budgets.
func ExecuteSharded(
	left, right frame.Stream, spec Spec, budget memory.Budget, stats *Stats,
) frame.Stream {
	return func(yield func(*frame.Frame, error) bool) {
		if !Valid(spec.Type) {
			yield(nil, fmt.Errorf("UNSUPPORTED_JOIN: %q", spec.Type))
			return
		}
		if !CanStream(spec.Type) {
			yield(nil, fmt.Errorf(
				"UNSUPPORTED_JOIN: %q needs a side whole before it can answer; use Execute",
				spec.Type))
			return
		}
		if len(spec.LeftKeys) == 0 || len(spec.LeftKeys) != len(spec.RightKeys) {
			yield(nil, fmt.Errorf(
				"JOIN_KEYS_INVALID: %s join needs matching left and right keys", spec.Type))
			return
		}

		nextRight, stopRight := iter.Pull2(right)
		defer stopRight()
		nextLeft, stopLeft := iter.Pull2(left)
		defer stopLeft()

		// Both first batches are pulled before anything is written, because the
		// choice between a packed and a rendered key has to be made from the
		// two schemas together and cannot be revised once a side is sharded.
		rFirst, err, haveRight := nextRight()
		if err != nil {
			yield(nil, err)
			return
		}
		lFirst, err, haveLeft := nextLeft()
		if err != nil {
			yield(nil, err)
			return
		}
		if !haveLeft {
			// No probe rows, so no output rows, whatever the build side holds.
			stats.set(false, 0, 0)
			return
		}
		if !haveRight {
			stats.set(false, 0, 0)
			emptyBuild(lFirst, nextLeft, spec, yield)
			return
		}

		rIdx, err := resolveKeys(rFirst, spec.RightKeys, "right")
		if err != nil {
			yield(nil, err)
			return
		}
		lIdx, err := resolveKeys(lFirst, spec.LeftKeys, "left")
		if err != nil {
			yield(nil, err)
			return
		}

		rest := resume(rFirst, nextRight)
		if canPack(lFirst, rFirst, lIdx, rIdx) {
			shardedOn(rest, lFirst, nextLeft, lIdx, rIdx, spec, budget,
				bindPacked, intBucket, true, stats, yield)
			return
		}
		shardedOn(rest, lFirst, nextLeft, lIdx, rIdx, spec, budget,
			bindString, stringBucket, false, stats, yield)
	}
}

// resume rebuilds a stream from a batch already pulled and the rest of a puller.
func resume(first *frame.Frame, next func() (*frame.Frame, error, bool)) frame.Stream {
	return func(yield func(*frame.Frame, error) bool) {
		if first != nil && !yield(first, nil) {
			return
		}
		for {
			batch, err, ok := next()
			if err != nil {
				yield(nil, err)
				return
			}
			if !ok {
				return
			}
			if !yield(batch, nil) {
				return
			}
		}
	}
}

// emptyBuild answers a join whose build side produced nothing.
//
// Semi and inner emit nothing, which needs no schema. Anti emits every probe
// row, which needs only the probe's. A left join has to pad with the build
// side's columns, and a stream that yielded no batches never said what they
// are — so that is an error rather than a guess at the shape of the output.
func emptyBuild(
	first *frame.Frame, next func() (*frame.Frame, error, bool),
	spec Spec, yield func(*frame.Frame, error) bool,
) {
	switch spec.Type {
	case Inner, Semi:
		return
	case Anti:
		for batch, err := range resume(first, next) {
			if !yield(batch, err) || err != nil {
				return
			}
		}
	default:
		yield(nil, fmt.Errorf(
			"SCHEMA_UNKNOWN: a %s join cannot pad against a build side that produced no batches",
			spec.Type))
	}
}

// shardedOn is the body, once the keying has been chosen.
func shardedOn[K comparable](
	right frame.Stream,
	lFirst *frame.Frame, nextLeft func() (*frame.Frame, error, bool),
	lIdx, rIdx []int, spec Spec, budget memory.Budget,
	bind keyBinder[K], bucket func(K) uint64, packed bool,
	stats *Stats, yield func(*frame.Frame, error) bool,
) {
	// --- drain the build side, to memory while it fits ----------------------
	var buffered *frame.Frame
	var overflow frame.Stream
	nextRight, stopRight := iter.Pull2(right)
	defer stopRight()

	for {
		batch, err, ok := nextRight()
		if err != nil {
			yield(nil, err)
			return
		}
		if !ok {
			break
		}
		if buffered == nil {
			buffered = frame.NewSized(batch.Fields, batch.NumRows())
		}
		for i := 0; i < batch.NumRows(); i++ {
			buffered.AppendCells(0, batch, i, nil)
		}
		if budget.Exceeds(tableBytes(buffered, rIdx, packed)) {
			// Everything after this point goes to disk, along with what is
			// already held.
			overflow = resume(nil, nextRight)
			break
		}
	}

	probe := resume(lFirst, nextLeft)

	// --- the build side fitted: no disk at all ------------------------------
	if overflow == nil {
		stats.set(false, 0, buffered.NumRows())
		// Nothing was sharded, so what the join holds is the whole build side
		// and its table.
		held := buffered.Bytes() + tableBytes(buffered, rIdx, packed)
		stats.hold(held, budget.Allocated)
		if err := refuseHeld(budget, "streaming join", held); err != nil {
			yield(nil, err)
			return
		}
		for batch, err := range ExecuteStream(probe, buffered, spec) {
			if !yield(batch, err) || err != nil {
				return
			}
		}
		return
	}

	// --- it did not: co-partition both sides --------------------------------
	buildRows := buffered.NumRows()
	rowBytes := rowBytesOf(buffered) + rowBytesOf(lFirst)

	// How much build-side data there is to shard. The buffered portion is a
	// floor that costs nothing to know — the stream overflowed the budget, so
	// most of the build side is usually already here — and the caller's
	// estimate is used when it is larger.
	buildBytes := buffered.Bytes()
	if spec.BuildRows > int64(buffered.NumRows()) && buffered.NumRows() > 0 {
		perRow := buffered.Bytes() / int64(buffered.NumRows())
		if declared := spec.BuildRows * perRow; declared > buildBytes {
			buildBytes = declared
		}
	}
	parts, batchRows := shardPlan(
		buildBytes, budget.Allocated, rowBytes, spec.ShardBytes, workerCount(spec.Workers))

	rightRun, err := spill.NewRun(budget.Dir, "right", parts, buffered.Fields, batchRows)
	if err != nil {
		yield(nil, err)
		return
	}
	defer rightRun.Close()

	shardBuild := func(f *frame.Frame) error {
		key := bind(f, rIdx)
		for i := 0; i < f.NumRows(); i++ {
			k, ok := key(i)
			if !ok {
				// A build row with a null key matches nothing, and none of the
				// four streaming types emit unmatched build rows, so it never
				// has to reach disk.
				continue
			}
			if err := rightRun.Append(int(bucket(k)%uint64(parts)), f, i, int64(i)); err != nil { // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
				return err
			}
		}
		return nil
	}
	if err := shardBuild(buffered); err != nil {
		yield(nil, err)
		return
	}
	buffered = nil // the shards own it now
	for batch, err := range overflow {
		if err != nil {
			yield(nil, err)
			return
		}
		if err := shardBuild(batch); err != nil {
			yield(nil, err)
			return
		}
		buildRows += batch.NumRows()
	}
	stats.set(true, parts, buildRows)
	if err := rightRun.Seal(); err != nil {
		yield(nil, err)
		return
	}

	// --- shard the probe side ----------------------------------------------
	var fields []frame.Field
	var keep []int
	if spec.Type == Semi || spec.Type == Anti {
		fields = append([]frame.Field{}, lFirst.Fields...)
	} else {
		fields, keep, err = outputSchema(lFirst, sample(rightRun), rIdx)
		if err != nil {
			yield(nil, err)
			return
		}
	}
	fields = aliasFields(fields, spec.Aliases)
	width := len(lFirst.Fields)

	// The extra shard, index `parts`, is the home for null-keyed probe rows. It
	// is joined against an empty table, which is exactly "matched nothing".
	leftRun, err := spill.NewRun(budget.Dir, "left", parts+1, lFirst.Fields, batchRows)
	if err != nil {
		yield(nil, err)
		return
	}
	defer leftRun.Close()

	var row int64
	for batch, err := range probe {
		if err != nil {
			yield(nil, err)
			return
		}
		key := bind(batch, lIdx)
		for i := 0; i < batch.NumRows(); i++ {
			part := parts
			if k, ok := key(i); ok {
				part = int(bucket(k) % uint64(parts)) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
			}
			if err := leftRun.Append(part, batch, i, row); err != nil {
				yield(nil, err)
				return
			}
			row++
		}
	}
	if err := leftRun.Seal(); err != nil {
		yield(nil, err)
		return
	}

	// --- join shard by shard ------------------------------------------------
	outRun, err := spill.NewRun(budget.Dir, "out", parts+1, fields, batchRows)
	if err != nil {
		yield(nil, err)
		return
	}
	defer outRun.Close()

	// Shards are joined concurrently, because they are independent by
	// construction: equal keys hash equally, so shard p of one side can only
	// match shard p of the other and no shard needs to know anything about
	// another. Each worker takes whole shards, so the only state they share is
	// the sealed input files they read and the output run's per-shard
	// accumulators, which are indexed by the shard they belong to.
	//
	// This is where the probe workers were doing nothing. `--join-workers`
	// reached the resident path and not this one, so a run that spilled was
	// single-threaded in its join however many workers it was given.
	workers := workerCount(spec.Workers)
	biggestShard, err := joinPartitions(
		parts, workers,
		leftRun, rightRun, outRun, lIdx, rIdx, keep, width, spec, bind,
	)
	if err != nil {
		yield(nil, err)
		return
	}
	// What the join actually held: the shards in flight, plus the write buffers
	// every open shard keeps in each of the three runs. The second term is
	// memory the budget never accounted for, and on a wide row it is the larger
	// of the two.
	held := int64(workers)*biggestShard + writeBufferBytes(parts, batchRows, rowBytes)
	stats.hold(held, budget.Allocated)
	// Before the result is merged back and handed out, not after: the figure is
	// known here, and a refusal that arrives once the caller has the answer is
	// a report wearing a refusal's clothes.
	if err := refuseHeld(budget, fmt.Sprintf("sharded join over %d partitions", parts), held); err != nil {
		yield(nil, err)
		return
	}
	if err := outRun.Seal(); err != nil {
		yield(nil, err)
		return
	}

	// --- merge back into probe order, a batch at a time ----------------------
	for batch, err := range mergeStream(outRun, fields, batchRows) {
		if !yield(batch, err) || err != nil {
			return
		}
	}
}

// sample returns an empty frame carrying the build side's schema, which is all
// outputSchema needs from it.
func sample(run *spill.Run) *frame.Frame { return frame.New(run.Fields()) }

// mergeStream walks every output shard in lockstep, yielding batches in probe
// order. Only one batch per shard is resident, plus the one being filled.
func mergeStream(outRun *spill.Run, fields []frame.Field, batchRows int) frame.Stream {
	return func(yield func(*frame.Frame, error) bool) {
		h := &mergeHeap{}
		defer func() {
			for _, c := range *h {
				c.reader.Close()
			}
		}()

		for p := 0; p < outRun.Parts(); p++ {
			reader, err := outRun.Reader(p)
			if err != nil {
				yield(nil, err)
				return
			}
			c := &cursor{reader: reader, part: p, pos: -1}
			ok, err := c.advance()
			if err != nil {
				reader.Close()
				yield(nil, fmt.Errorf("SPILL_FAILED: %w", err))
				return
			}
			if !ok {
				reader.Close()
				continue
			}
			*h = append(*h, c)
		}
		heap.Init(h)

		batch := frame.NewSized(fields, batchRows)
		for h.Len() > 0 {
			c := (*h)[0]
			batch.AppendCells(0, c.batch, c.pos, nil)
			if batch.NumRows() >= batchRows {
				if !yield(batch, nil) {
					return
				}
				batch = frame.NewSized(fields, batchRows)
			}
			ok, err := c.advance()
			if err != nil {
				yield(nil, err)
				return
			}
			if !ok {
				c.reader.Close()
				heap.Pop(h)
				continue
			}
			heap.Fix(h, 0)
		}
		if batch.NumRows() > 0 {
			yield(batch, nil)
		}
	}
}

// TargetShardBytes is how much build-side data one shard should hold.
//
// A shard is a unit of work, and 128MiB is the size the rest of this ecosystem
// settled on for one — a Parquet row group, an HDFS block, a Spark partition.
// Sizing it directly is what the earlier attempts were failing to do: the shard
// count was first a constant, then a number falling out of write-buffer
// arithmetic, and in neither case was anyone choosing how big a shard should be.
// The count is the consequence.
const TargetShardBytes = 128 << 20

// bufferShare is how much of the budget the open shards' write buffers may take,
// leaving the rest for the shard being joined.
const bufferShare = 2

// shardPlan picks the shard count and the batch each open shard buffers.
//
// They are one decision, not two, because they trade against each other under a
// single constraint:
//
//	shards × batch × rowBytes × 3 runs  ≤  budget / 2
//
// The count comes first, from the size a shard should be. The batch is then
// whatever that leaves. If the batch would fall below the floor — the point
// where the encoding costs more than the data — there are more shards than the
// budget can keep open, and the count comes down until it can.
//
// The earlier version inverted this: it held the batch at its floor, derived the
// count from what was left, and so always produced the largest number of the
// smallest shards the budget allowed. That was 128 shards of 625KB on a
// 100-column pipeline, and the 4.3× that came from cutting it to 44 was the
// clue that it should have been going the other way.
func shardPlan(buildBytes, budget, rowBytes, shardBytes int64, workers int) (parts, batch int) {
	if shardBytes <= 0 {
		shardBytes = TargetShardBytes
		// 128MiB is the size a shard should be when there is room for one.
		// When the budget is smaller than that, the size it should be is the
		// size that fits: bufferShare already says the open shards' buffers
		// may take half the budget, leaving the other half for the shard being
		// joined, and a target above that half is asking for a shard the run
		// was never allowed to hold. It planned one anyway — 128MiB shards
		// under a 16MiB budget — and then reported itself over budget, which
		// is honest about a failure it had chosen in advance.
		//
		// An explicit spec.ShardBytes is left alone: that is an operator
		// overriding the size deliberately, and the budget still reports what
		// the choice cost.
		if fits := budget / bufferShare; budget > 0 && fits < shardBytes {
			shardBytes = fits
		}
	}
	if shardBytes < 1 {
		shardBytes = 1
	}
	parts = 2
	if buildBytes > 0 {
		parts = int((buildBytes + shardBytes - 1) / shardBytes)
	}
	// A shard is also a unit of *scheduling*, and there has to be more than one
	// per worker or the run ends waiting on whichever shard turned out heaviest.
	// A hash is uniform over keys and not over the rows behind them, so shards
	// differ in size and the tail matters. Two apiece is the smallest number
	// that lets a worker that drew a heavy one be overtaken.
	if min := workers * 2; parts < min {
		parts = min
	}
	if parts > maxParts {
		parts = maxParts
	}
	if parts < 2 {
		parts = 2
	}

	batch = batchWithin(budget, parts, rowBytes)
	for batch <= minBatchRows && parts > 2 {
		// More shards than the budget can hold open. Fewer, larger ones.
		parts /= 2
		batch = batchWithin(budget, parts, rowBytes)
	}
	return parts, batch
}

// batchWithin is the largest batch that keeps every open shard's buffers inside
// the budget's share.
func batchWithin(budget int64, parts int, rowBytes int64) int {
	if budget <= 0 {
		return defaultBatchRows
	}
	if rowBytes < 1 {
		rowBytes = 1
	}
	n := (budget / bufferShare) / (int64(parts) * rowBytes * 3)
	if n < minBatchRows {
		return minBatchRows
	}
	if n > maxBatchRows {
		return maxBatchRows
	}
	return int(n)
}

// joinPartitions joins every shard, up to workers of them at a time.
//
// Shards are independent by construction: equal keys hash equally, so shard p of
// one side can only match shard p of the other and no shard needs to know
// anything about another. Each worker takes whole shards, so the only state they
// share is the sealed input files they read and the output run's per-shard
// accumulators, which are indexed by the shard they belong to.
//
// Work is taken rather than assigned, because shards differ in size — a hash is
// uniform over keys, not over the rows behind them — so handing each worker a
// fixed range would leave some idle while one finished a heavy shard.
//
// The resident set is workers × (one shard's build table + a batch each way),
// which is the coupling worth knowing: raising the worker count raises what a
// spilling join holds in direct proportion, so holding a fixed budget while
// doing it means the shard count has to rise with it. It does not have to yet,
// because the shard count is pinned at maxParts rather than derived from the
// budget, which leaves each shard's table far under it.
func joinPartitions[K comparable](
	parts, workers int,
	leftRun, rightRun, outRun *spill.Run,
	lIdx, rIdx, keep []int, width int,
	spec Spec, bind keyBinder[K],
) (int64, error) {
	total := parts + 1 // the extra shard is the null-keyed probe rows
	if workers > total {
		workers = total
	}
	if workers < 1 {
		workers = 1
	}

	var (
		taken   int64
		biggest int64 // the largest shard any worker had to hold
		mu      sync.Mutex
		first   error
		wg      sync.WaitGroup
	)
	failed := func() bool {
		mu.Lock()
		defer mu.Unlock()
		return first != nil
	}

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				p := int(atomic.AddInt64(&taken, 1)) - 1
				if p >= total || failed() {
					return
				}
				held, err := joinPartition(
					p, parts, leftRun, rightRun, outRun, lIdx, rIdx, keep, width, spec, bind,
				)
				for {
					// The peak is the largest shard, not the last one.
					was := atomic.LoadInt64(&biggest)
					if held <= was || atomic.CompareAndSwapInt64(&biggest, was, held) {
						break
					}
				}
				if err != nil {
					mu.Lock()
					if first == nil {
						first = err
					}
					mu.Unlock()
					return
				}
			}
		}()
	}
	wg.Wait()
	return atomic.LoadInt64(&biggest), first
}
