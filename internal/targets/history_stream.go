package targets

import (
	"context"
	"fmt"
	"hash/maphash"
	"iter"
	"math"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	arrowmem "github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icecatalog "github.com/xogtatech/artio-ingest/third_party/iceberg-go/catalog"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/memory"
	"github.com/xogtatech/artio-etl/internal/sources"
	"github.com/xogtatech/artio-etl/internal/spill"
)

// The streamed history merge.
//
// A history merge is a join by key between what arrived and what the table
// holds open, and neither side needs to be whole for that: both are
// partitioned by key onto disk as they stream past, and each partition is
// then merged on its own with only its two halves resident. The output goes
// to disk the same way and is read back into the table a batch at a time.
// What stays in memory is the partitions being merged at this moment, the key
// maps of each, and the rows the merge supersedes.
//
// Those partitions are merged by several workers at once, because a key's
// incoming rows and its open rows hash to the same partition and so no two
// workers can meet over a key. The partition count is multiplied by the worker
// count for exactly that reason: W workers holding one partition each must add
// up to what one worker held, or sharding to go faster would cost the memory
// the streaming was for.
//
// That last one is the exception, and it is worth naming rather than passing
// over: superseded rows accumulate across every partition and are not spilled.
// For a delta merge they are the day's changes and the assumption holds. For a
// snapshot that changes a tracked column on every key — a full reload, a source
// that rewrote a field — they are the table, and the one thing this design does
// not bound is the thing that grew. Spilling them is the fix and is not done
// here; until it is, MergeResult.Held carries the peak and OverBudget says when
// it was not kept, so the case is reported rather than assumed away.
//
// This is the same shape as the engine's grace join, applied to the one
// operation that used to hold everything: ten million incoming rows, ten
// million open rows and the whole result, at once, was what a pod could not
// hold and a laptop did not notice.

// historyParts is how many key partitions the streamed merge spills into per
// worker that might merge them. Bounded runs use more, smaller partitions; an
// unbounded run keeps the disk traffic down.
//
// The count is multiplied by the workers because they are merged at once: W
// workers each holding one partition hold W of them, so partitioning W times
// finer is what keeps the resident set where it was when one worker held one
// eighth of the data. Sharding to go faster and holding the whole table while
// doing it would be a worse answer than the serial merge, which is what the
// first cut of this measured: eight workers over eight partitions held 3.4 GB
// where one worker over eight held 423 MB.
func historyParts(budget memory.Budget, workers int) int {
	per := 8
	if !budget.Unbounded() {
		per = 32
	}
	return per * max(workers, 1)
}

// mergeWorkerCap bounds the workers a merge will divide itself between, and so
// also the partition count and the spill files behind it. Twelve cores is a
// laptop and ninety-six is a machine nobody runs this on; past this the
// partitions are small enough that opening and reading them costs more than
// the parallelism returns.
const mergeWorkerCap = 16

// spillBatchRows is how many rows a spill batch holds on the way to disk, for
// one partition. Every partition holds one such batch while it is being
// written, so the buffer is divided by the partition multiplier rather than
// paid per partition: sixty-four partitions of the full size would hold more
// in write buffers than the merge holds in rows.
const spillBatchRows = 1 << 16

// spillBatchFloor keeps a batch worth writing even when it has been divided.
const spillBatchFloor = 4096

func spillBatch(workers int) int {
	return max(spillBatchRows/max(workers, 1), spillBatchFloor)
}

var historySeed = maphash.MakeSeed()

func partOf(sig string, parts int) int {
	return int(maphash.String(historySeed, sig) % uint64(parts))
}

// mergeWorkers resolves how many partitions are merged at once.
//
// Partitions are independent by construction — equal keys hash equally, so a
// key's incoming rows and its open rows land in the same one and in no other —
// so merging several at once needs no shared state. What it does need is room:
// each worker holds one partition's two halves while it works, so W workers
// hold W of them. That is the coupling the sharded join already documents, and
// it is why a bounded run divides its ceiling here rather than taking a core
// per partition and exceeding it.
//
// partBytes is what one partition of both sides is expected to hold, measured
// while the sides were spilled rather than guessed. The output a partition
// writes and the rows it supersedes are held beside its halves, so the estimate
// is doubled before it is divided into the budget.
func mergeWorkers(requested, ceiling int, budget memory.Budget, partBytes int64) int {
	if requested > 0 {
		return min(requested, ceiling)
	}
	w := min(runtime.GOMAXPROCS(0), ceiling)
	if !budget.Unbounded() && partBytes > 0 {
		fits := int(budget.Allocated / (2 * partBytes))
		if fits < w {
			w = fits
		}
	}
	return max(w, 1)
}

// WriteIcebergStream is WriteIceberg for rows that arrive a batch at a time.
// Appends and overwrites go straight through to the table; a history merge
// streams through the partitioned merge above; any other mode collects the
// stream and takes the frame path.
func WriteIcebergStream(ctx context.Context, cat icecatalog.Catalog, t contract.Target, batches frame.Stream, fields []frame.Field, params map[string]string, budget memory.Budget, mergeWorkers, writers int) (*IcebergWrite, error) {
	batches = handedOn(batches)
	ident := identifier(t.Table)
	if len(ident) < 2 {
		return nil, fmt.Errorf("INVALID_TARGET: iceberg table %q must be namespace.table", t.Table)
	}
	load := t.Load
	switch load.Mode {
	case "scd2":
		if load.EffectiveTo == "" {
			load.EffectiveTo = DefaultEffectiveTo
		}
		if load.CurrentFlag == "" {
			load.CurrentFlag = DefaultCurrentFlag
		}
		if load.DeletedFlag == "" {
			load.DeletedFlag = DefaultDeletedFlag
		}
		shaped, err := withHistoryColumns(frame.New(fields), load)
		if err != nil {
			return nil, err
		}
		tbl, err := ensureTable(ctx, cat, ident, shaped, load)
		if err != nil {
			return nil, err
		}
		spec, err := scd2MergeSpec(load, params)
		if err != nil {
			return nil, err
		}
		spec.Workers = mergeWorkers
		spec.Writers = icebergWriters(writers)
		incoming := func(yield func(*frame.Frame, error) bool) {
			for b, err := range batches {
				if err != nil {
					yield(nil, err)
					return
				}
				h, err := withHistoryColumns(b, load)
				if !yield(h, err) || err != nil {
					return
				}
			}
		}
		res, err := MergeIcebergStream(ctx, tbl, incoming, shaped.Fields, spec, budget)
		if err != nil {
			return nil, err
		}
		return &IcebergWrite{
			Written: Written{Table: t.Table, Format: "iceberg", Mode: load.Mode, RowCount: res.RowsWritten},
			Merge:   res,
		}, nil

	case "overwrite", "append":
		tbl, err := ensureTable(ctx, cat, ident, frame.New(fields), load)
		if err != nil {
			return nil, err
		}
		var scope iceberg.BooleanExpression = iceberg.AlwaysTrue{}
		if load.Mode == "overwrite" && strings.TrimSpace(load.OverwriteFilter) != "" {
			kinds := map[string]frame.Kind{}
			for _, fld := range fields {
				kinds[strings.ToLower(fld.Name)] = fld.Kind
			}
			expr, err := sources.IcebergFilter(load.OverwriteFilter, kinds)
			if err != nil {
				return nil, fmt.Errorf("UNSUPPORTED_FILTER: overwriteFilter %q: %v", load.OverwriteFilter, err)
			}
			scope = expr
		}
		// A table the frame fits as it stands is written by the Parquet
		// target's own writers and committed by path, once. A filtered
		// overwrite keeps iceberg-go's copy-on-write, which rewrites the
		// partly matching files.
		if _, whole := scope.(iceberg.AlwaysTrue); whole || load.Mode == "append" {
			if plan, ok := planFast(ctx, tbl, fields); ok {
				return writeIcebergFast(ctx, plan, t, load, batches, scope, writers, budget)
			}
		}
		rdr := newStreamBatches(batches, fields)
		defer rdr.Release()
		if !rdr.peek() {
			if err := rdr.Err(); err != nil {
				return nil, err
			}
			if load.Mode == "overwrite" {
				txn := tbl.NewTransaction()
				if err := txn.Delete(ctx, scope, nil); err != nil {
					return nil, fmt.Errorf("WRITE_FAILED: %v", err)
				}
				if _, err := txn.Commit(ctx); err != nil {
					return nil, fmt.Errorf("WRITE_FAILED: %v", err)
				}
			}
			return &IcebergWrite{Written: Written{Table: t.Table, Format: "iceberg", Mode: load.Mode}}, nil
		}
		txn := tbl.NewTransaction()
		if load.Mode == "overwrite" {
			err = txn.Overwrite(ctx, rdr, nil, icetable.WithOverwriteFilter(scope))
		} else {
			err = txn.Append(ctx, rdr, nil)
		}
		if err == nil {
			err = rdr.Err()
		}
		if err != nil {
			return nil, fmt.Errorf("WRITE_FAILED: %s: %v", load.Mode, err)
		}
		if _, err := txn.Commit(ctx); err != nil {
			return nil, fmt.Errorf("WRITE_FAILED: %v", err)
		}
		return &IcebergWrite{Written: Written{Table: t.Table, Format: "iceberg", Mode: load.Mode, RowCount: rdr.rows}}, nil
	}

	f, err := frame.Collect(batches)
	if err != nil {
		return nil, err
	}
	if f == nil {
		f = frame.New(fields)
	}
	return WriteIceberg(ctx, cat, t, f, params)
}

// MergeIcebergStream is MergeIceberg for an incoming side that arrives a
// batch at a time. `fields` is the incoming schema, interval columns included.
func MergeIcebergStream(ctx context.Context, tbl *icetable.Table, incoming frame.Stream, fields []frame.Field, spec MergeSpec, budget memory.Budget) (*MergeResult, error) {
	if len(spec.Keys) == 0 {
		return nil, fmt.Errorf("MISSING_MERGE_KEYS: a merge needs at least one key column")
	}
	if err := spec.validate(); err != nil {
		return nil, err
	}
	if err := keysExist(frame.New(fields), spec.Keys); err != nil {
		return nil, err
	}
	capability := TargetCapability{FormatVersion: tbl.Metadata().FormatVersion()}
	encoding, err := SelectEncoding(spec.Strategy, capability)
	if err != nil {
		return nil, err
	}
	res := &MergeResult{
		Table:         tbl.Identifier()[len(tbl.Identifier())-1],
		Encoding:      encoding,
		FormatVersion: capability.FormatVersion,
	}
	if spec.Retention != RetainHistory {
		// A plain merge needs its keys whole for the filter it writes with;
		// it takes the frame path.
		f, err := frame.Collect(incoming)
		if err != nil {
			return nil, err
		}
		if f == nil {
			f = frame.New(fields)
		}
		return MergeIceberg(ctx, tbl, f, spec)
	}

	// How many workers this merge might use decides how finely both sides are
	// partitioned, and that has to be settled before either is spilled. The
	// count actually used is resolved below, once the sizes are known; asking
	// for fewer than the ceiling leaves more, smaller partitions, which costs
	// a little more disk traffic and nothing in memory.
	ceiling := mergeWorkerCap
	if spec.Workers > 0 {
		ceiling = spec.Workers
	}
	ceiling = max(min(ceiling, runtime.GOMAXPROCS(0)), 1)
	parts := historyParts(budget, ceiling)
	batchRows := spillBatch(ceiling)

	// A first load holds what arrives and writes it as it goes (firstload.go)
	// for as long as it fits; the partitioned merge below is for the rest.
	plan := fastMergePlan(ctx, tbl, fields, encoding, spec)
	var (
		fl        *firstLoad
		holdLimit int64
	)
	if plan != nil && tbl.CurrentSnapshot() == nil {
		if holdLimit = mergeHold(budget); holdLimit > 0 {
			fl = newFirstLoad(tbl, plan, spec)
			defer func() {
				if fl != nil {
					fl.release()
				}
			}()
		}
	}

	// The incoming side, partitioned by key as it arrives.
	var inRun *spill.Run
	openInRun := func() error {
		var err error
		inRun, err = spill.NewRun(budget.Dir, "incoming", parts, fields, batchRows)
		return err
	}
	defer func() {
		if inRun != nil {
			inRun.Close()
		}
	}()
	var received, inBytes int64
	endIn := stage("incoming spill")
	for b, err := range incoming {
		if err != nil {
			return nil, err
		}
		// What one partition will hold is not knowable before both sides have
		// been consumed, so it is accumulated here rather than estimated: the
		// worker count is divided out of it below.
		inBytes += b.Bytes()
		if fl != nil {
			if fl.bytes+b.Bytes() <= holdLimit {
				if err := fl.add(b); err != nil {
					return nil, err
				}
				received += int64(b.NumRows())
				continue
			}
			// Too much to hold: what is held goes to the spill, and the load
			// takes the partitioned merge.
			if err := openInRun(); err != nil {
				return nil, err
			}
			var base int64
			for _, h := range fl.held {
				lists, err := splitByKey(h, spec.Keys, parts)
				if err != nil {
					return nil, err
				}
				if err := appendByKey(inRun, h, lists, base); err != nil {
					return nil, err
				}
				base += int64(h.NumRows())
			}
			fl.release()
			fl = nil
		}
		if inRun == nil {
			if err := openInRun(); err != nil {
				return nil, err
			}
		}
		lists, err := splitByKey(b, spec.Keys, parts)
		if err != nil {
			return nil, err
		}
		if err := appendByKey(inRun, b, lists, received); err != nil {
			return nil, err
		}
		received += int64(b.NumRows())
	}
	if fl != nil {
		endIn("rows", received)
		if received == 0 {
			return res, nil
		}
		held := fl
		fl = nil
		defer held.release()
		return res, held.commit(ctx, encoding, fields, res)
	}
	if inRun == nil {
		if err := openInRun(); err != nil {
			return nil, err
		}
	}
	if err := inRun.Seal(); err != nil {
		return nil, err
	}
	endIn("rows", received)
	if received == 0 {
		return res, nil
	}

	// The open rows, partitioned the same way. Every open row is read: a
	// delta's key filter would need the incoming keys whole, and the merge
	// itself leaves a key the delta did not mention alone.
	var filter iceberg.BooleanExpression = spec.openRow()
	if tbl.CurrentSnapshot() == nil {
		filter = iceberg.AlwaysFalse{}
	}
	var openRun *spill.Run
	var openFields []frame.Field
	var openBytes int64
	endOpen := stage("open scan+spill")
	err = scanOpenRows(ctx, tbl, filter, spec, func(open *frame.Frame) error {
		openBytes += open.Bytes()
		if openRun == nil {
			openFields = open.Fields
			openRun, err = spill.NewRun(budget.Dir, "open", parts, openFields, batchRows)
			if err != nil {
				return err
			}
		}
		// A row with no usable key lands in partition 0 and is ignored there,
		// as the merge ignores it everywhere.
		lists, err := splitByKey(open, spec.Keys, parts)
		if err != nil {
			return err
		}
		if err := appendByKey(openRun, open, lists, 0); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if openRun != nil {
		defer openRun.Close()
		if err := openRun.Seal(); err != nil {
			return nil, err
		}
	}
	endOpen("bytes", openBytes)

	// The partitions, merged several at a time: each holds its incoming half,
	// its open half, the rows it writes to disk and the rows it supersedes.
	//
	// A merge whose rows fit the table as it stands writes them as data files
	// straight from the workers that merged them (mergewrite.go), through
	// the parallel writers, and commits the files by path. Otherwise they are
	// spilled and read back into iceberg-go's writer.
	var (
		outRun *spill.Run
		pool   *filePool
	)
	if plan != nil {
		pool = newFilePool(plan, spec.writers(plan, math.MaxInt))
		defer pool.abort()
	} else {
		outRun, err = spill.NewRun(budget.Dir, "out", parts, fields, batchRows)
		if err != nil {
			return nil, err
		}
		defer outRun.Close()
	}
	workers := mergeWorkers(spec.Workers, ceiling, budget, (inBytes+openBytes)/int64(parts))
	res.Workers = workers
	res.Partitions = parts

	// The peak this merge holds: the halves of every partition being merged at
	// this moment, plus the superseded rows, which accumulate across every
	// partition and are not spilled. The package comment calls those "its
	// changes, not the table", and for a delta merge they are. For a snapshot
	// that closes most of what was open — a full reload, a source that changed
	// a tracked column everywhere — they are the table.
	//
	// With workers the first term is a sum over whatever is in flight rather
	// than one partition's, which is the whole reason the count is bounded by
	// the budget: held is sampled as each partition is taken, so the figure
	// reported is a real moment rather than the largest partition seen.
	var (
		inFlight  atomic.Int64
		supBytes  atomic.Int64
		peakBytes atomic.Int64
		written   atomic.Int64
		taken     atomic.Int64
		mu        sync.Mutex
		first     error
		counts    historyCounts
		supersede *frame.Frame
		wg        sync.WaitGroup
	)
	observe := func(held int64) {
		for {
			was := peakBytes.Load()
			if held <= was || peakBytes.CompareAndSwap(was, held) {
				return
			}
		}
	}
	failed := func() bool {
		mu.Lock()
		defer mu.Unlock()
		return first != nil
	}
	fail := func(err error) {
		mu.Lock()
		if first == nil {
			first = err
		}
		mu.Unlock()
	}

	endMerge := stage("partition merge")
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// Each worker keeps its own superseded rows and its own counts,
			// so nothing is shared until they are joined at the end. Row order
			// within them carries no meaning: they name rows to supersede.
			var mine *frame.Frame
			var myCounts historyCounts
			for {
				p := int(taken.Add(1)) - 1
				if p >= parts || failed() {
					break
				}
				inPart, _, err := inRun.Load(p)
				if err != nil {
					fail(err)
					return
				}
				var openPart *frame.Frame
				if openRun != nil {
					if openPart, _, err = openRun.Load(p); err != nil {
						fail(err)
						return
					}
				} else {
					openPart = frame.New(fields)
				}
				held := inPart.Bytes() + openPart.Bytes()
				observe(inFlight.Add(held) + supBytes.Load())
				out, sup, c, err := historyMergeFrames(inPart, openPart, spec)
				if err != nil {
					inFlight.Add(-held)
					fail(err)
					return
				}
				myCounts.add(c)
				// A partition's rows go to that partition's file, which no
				// other worker writes to, and the index is only a row number:
				// the reader hands the partitions back in turn and ignores it.
				if pool != nil {
					if err := pool.write(out); err != nil {
						inFlight.Add(-held)
						fail(err)
						return
					}
					written.Add(int64(out.NumRows()))
				} else {
					for r := 0; r < out.NumRows(); r++ {
						if err := outRun.Append(p, out, r, written.Add(1)-1); err != nil {
							inFlight.Add(-held)
							fail(err)
							return
						}
					}
				}
				if mine == nil {
					mine = frame.New(sup.Fields)
				}
				for r := 0; r < sup.NumRows(); r++ {
					mine.AppendCells(0, sup, r, nil)
				}
				supBytes.Add(supersedeBytes(sup))
				inFlight.Add(-held)
			}
			mu.Lock()
			counts.add(myCounts)
			if mine != nil {
				if supersede == nil {
					supersede = frame.New(mine.Fields)
				}
				for r := 0; r < mine.NumRows(); r++ {
					supersede.AppendCells(0, mine, r, nil)
				}
			}
			mu.Unlock()
		}()
	}
	wg.Wait()
	endMerge("parts", parts, "workers", workers)
	if first != nil {
		return nil, first
	}
	peak := peakBytes.Load()
	if outRun != nil {
		if err := outRun.Seal(); err != nil {
			return nil, err
		}
	}
	if supersede == nil {
		supersede = frame.New(fields)
	}
	// The superseded rows are still held at the commit, after the last
	// partition has been merged and released.
	if held := supersedeBytes(supersede); held > peak {
		peak = held
	}
	res.Held = peak
	res.OverBudget = budget.Exceeds(peak)
	res.RowsWritten = int(written.Load())
	res.RowsClosed = counts.Closed
	res.RowsDeleted = counts.Deleted
	res.MissingDeletes = counts.MissingDeletes
	res.AbsentDeletes = counts.AbsentDeletes
	res.RowsUnchanged = counts.Unchanged
	if written.Load() == 0 {
		return res, nil
	}

	if pool != nil {
		return res, commitMergeFast(ctx, tbl, plan, pool, encoding, supersede, spec, res)
	}

	rdr := newSpillBatches(outRun, fields)
	defer rdr.Release()
	switch encoding {
	case MergeOnRead:
		return res, mergeOnRead(ctx, tbl, supersede, rdr, spec, res)
	default:
		return res, copyOnWrite(ctx, tbl, supersede, rdr, spec)
	}
}

func (c *historyCounts) add(o historyCounts) {
	c.Closed += o.Closed
	c.Deleted += o.Deleted
	c.MissingDeletes += o.MissingDeletes
	c.AbsentDeletes += o.AbsentDeletes
	c.Unchanged += o.Unchanged
}

// historyMergeFrames merges one incoming frame against the open rows that
// share its keys, both resident: the whole merge for a small table, one
// partition of it for a large one.
func historyMergeFrames(incoming, open *frame.Frame, spec MergeSpec) (*frame.Frame, *frame.Frame, historyCounts, error) {
	if open.NumRows() == 0 {
		return historyIncomingOnly(incoming, open.Fields, spec)
	}
	starts, err := startsByKey(incoming, spec)
	if err != nil {
		return nil, nil, historyCounts{}, err
	}
	at := map[string]int{}
	deleted := map[string]bool{}
	for r := 0; r < incoming.NumRows(); r++ {
		sig, ok := rowKey(incoming, spec.Keys, r)
		if !ok {
			continue
		}
		at[sig] = r
		if spec.Deletes.isDelete(incoming, r) {
			deleted[sig] = true
		}
	}
	out := frame.New(incoming.Fields)
	supersede := frame.New(open.Fields)
	settled := map[string]bool{}
	superseded := map[string]bool{}
	var counts historyCounts
	for r := 0; r < open.NumRows(); r++ {
		sig, ok := rowKey(open, spec.Keys, r)
		if !ok {
			continue
		}
		ir, present := at[sig]
		end := frame.Value{}
		wasDeleted := false
		switch {
		case !present && spec.Completeness == Snapshot:
			end, wasDeleted = *spec.SnapshotAt, true
			counts.AbsentDeletes++
		case !present:
			continue
		case deleted[sig]:
			end, wasDeleted = starts[sig], true
		case unchangedFrom(open, r, incoming, ir, spec):
			settled[sig] = true
			counts.Unchanged++
			continue
		default:
			end = starts[sig]
		}
		row, err := closedRow(open, incoming.Fields, spec, r, end, wasDeleted)
		if err != nil {
			return nil, nil, historyCounts{}, err
		}
		if err := out.Append(row); err != nil {
			return nil, nil, historyCounts{}, err
		}
		keep := make([]frame.Value, len(open.Fields))
		open.RowInto(r, keep)
		if err := supersede.Append(keep); err != nil {
			return nil, nil, historyCounts{}, err
		}
		superseded[sig] = true
		counts.Closed++
		if wasDeleted {
			counts.Deleted++
		}
		settled[sig] = true
	}
	for r := 0; r < incoming.NumRows(); r++ {
		sig, ok := rowKey(incoming, spec.Keys, r)
		if !ok {
			continue
		}
		if deleted[sig] {
			if !settled[sig] {
				counts.MissingDeletes++
			}
			continue
		}
		if counts.Unchanged > 0 && settled[sig] && !superseded[sig] {
			continue
		}
		row := make([]frame.Value, len(incoming.Fields))
		incoming.RowInto(r, row)
		if err := out.Append(row); err != nil {
			return nil, nil, historyCounts{}, err
		}
	}
	return out, supersede, counts, nil
}

// spillBatches reads a sealed spill run back as Arrow records, partition by
// partition, batch by batch.
type spillBatches struct {
	arrowReader
	run    *spill.Run
	part   int
	reader *spill.Reader
}

func newSpillBatches(run *spill.Run, fields []frame.Field) *spillBatches {
	r := &spillBatches{run: run}
	r.init(fields)
	r.pull = r.next
	return r
}

func (r *spillBatches) next() (*frame.Frame, error) {
	for {
		if r.reader == nil {
			if r.part >= r.run.Parts() {
				return nil, nil
			}
			rd, err := r.run.Reader(r.part)
			if err != nil {
				return nil, err
			}
			r.reader = rd
			r.part++
		}
		batch, _, ok, err := r.reader.Next()
		if err != nil {
			return nil, err
		}
		if !ok {
			r.reader.Close()
			r.reader = nil
			continue
		}
		if batch.NumRows() == 0 {
			continue
		}
		return batch, nil
	}
}

// streamBatches reads a frame stream as Arrow records.
type streamBatches struct {
	arrowReader
	next func() (*frame.Frame, error, bool)
	stop func()
	held *frame.Frame
	rows int
}

func newStreamBatches(s frame.Stream, fields []frame.Field) *streamBatches {
	r := &streamBatches{}
	r.init(fields)
	r.next, r.stop = iter.Pull2(s)
	r.pull = func() (*frame.Frame, error) {
		if r.held != nil {
			b := r.held
			r.held = nil
			return b, nil
		}
		for {
			b, err, ok := r.next()
			if !ok {
				return nil, nil
			}
			if err != nil {
				return nil, err
			}
			if b.NumRows() == 0 {
				continue
			}
			r.rows += b.NumRows()
			return b, nil
		}
	}
	return r
}

// peek reports whether the stream has a row at all, keeping what it read.
func (r *streamBatches) peek() bool {
	b, err := r.pull()
	if err != nil {
		r.err = err
		return false
	}
	r.held = b
	return b != nil
}

func (r *streamBatches) Release() {
	r.arrowReader.Release()
	if r.stop != nil {
		r.stop()
		r.stop = nil
	}
}

// arrowReader is the RecordReader half shared by the readers above: it pulls
// frames from `pull` and converts each into one Arrow record.
type arrowReader struct {
	refs   int64
	schema *arrow.Schema
	fields []frame.Field
	pull   func() (*frame.Frame, error)
	cur    arrow.RecordBatch
	err    error
}

func (r *arrowReader) init(fields []frame.Field) {
	r.fields = fields
	r.schema = arrowSchemaOf(fields)
	r.refs = 1
}

func (r *arrowReader) Retain() { r.refs++ }
func (r *arrowReader) Release() {
	r.refs--
	if r.refs <= 0 && r.cur != nil {
		r.cur.Release()
		r.cur = nil
	}
}
func (r *arrowReader) Schema() *arrow.Schema          { return r.schema }
func (r *arrowReader) Err() error                     { return r.err }
func (r *arrowReader) RecordBatch() arrow.RecordBatch { return r.cur }
func (r *arrowReader) Record() arrow.RecordBatch      { return r.cur }
func (r *arrowReader) Next() bool {
	if r.cur != nil {
		r.cur.Release()
		r.cur = nil
	}
	if r.err != nil {
		return false
	}
	b, err := r.pull()
	if err != nil {
		r.err = err
		return false
	}
	if b == nil {
		return false
	}
	n := b.NumRows()
	bld := array.NewRecordBuilder(arrowmem.NewGoAllocator(), r.schema)
	defer bld.Release()
	for i := range r.fields {
		appendColumnRange(bld.Field(i), b.Col(i), r.fields[i].Kind, 0, n)
	}
	rec := bld.NewRecord()
	if int(rec.NumRows()) != n {
		rec.Release()
		r.err = errBuiltRows(int(rec.NumRows()), n)
		return false
	}
	r.cur = rec
	return true
}

func supersedeBytes(f *frame.Frame) int64 {
	if f == nil {
		return 0
	}

	return f.Bytes()
}

// handedOn freezes each batch of s as the target receives it: the writers wrap
// a batch's storage for Arrow without copying it (wrap.go), so a batch must not
// change once it is here. A no-op stream wrapper unless the binary was built
// with -tags artio_ownercheck (internal/frame/ownership.go).
func handedOn(s frame.Stream) frame.Stream {
	if !frame.OwnerCheck {
		return s
	}
	return func(yield func(*frame.Frame, error) bool) {
		for b, err := range s {
			if err == nil {
				frame.Freeze(b)
			}
			if !yield(b, err) {
				return
			}
		}
	}
}
