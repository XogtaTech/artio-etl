package targets

import (
	"context"
	"fmt"
	"hash/maphash"
	"iter"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	arrowmem "github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	icecatalog "github.com/apache/iceberg-go/catalog"
	icetable "github.com/apache/iceberg-go/table"

	"github.com/xogtatech/snook-etl/internal/contract"
	"github.com/xogtatech/snook-etl/internal/frame"
	"github.com/xogtatech/snook-etl/internal/memory"
	"github.com/xogtatech/snook-etl/internal/sources"
	"github.com/xogtatech/snook-etl/internal/spill"
)

// The streamed history merge.
//
// A history merge is a join by key between what arrived and what the table
// holds open, and neither side needs to be whole for that: both are
// partitioned by key onto disk as they stream past, and each partition is
// then merged on its own with only its two halves resident. The output goes
// to disk the same way and is read back into the table a batch at a time.
// What stays in memory is one partition of each side, the key maps of that
// partition, and the rows the merge supersedes.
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

// historyParts is how many key partitions the streamed merge spills into.
// Bounded runs use more, smaller partitions; an unbounded run keeps the disk
// traffic down.
func historyParts(budget memory.Budget) int {
	if budget.Unbounded() {
		return 8
	}
	return 32
}

// spillBatchRows is how many rows a spill batch holds on the way to disk.
const spillBatchRows = 1 << 16

var historySeed = maphash.MakeSeed()

func partOf(sig string, parts int) int {
	return int(maphash.String(historySeed, sig) % uint64(parts))
}

// WriteIcebergStream is WriteIceberg for rows that arrive a batch at a time.
// Appends and overwrites go straight through to the table; a history merge
// streams through the partitioned merge above; any other mode collects the
// stream and takes the frame path.
func WriteIcebergStream(ctx context.Context, cat icecatalog.Catalog, t contract.Target, batches frame.Stream, fields []frame.Field, params map[string]string, budget memory.Budget) (*IcebergWrite, error) {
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
	capability := TargetCapability{FormatVersion: tbl.Metadata().Version()}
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

	parts := historyParts(budget)

	// The incoming side, partitioned by key as it arrives.
	inRun, err := spill.NewRun(budget.Dir, "incoming", parts, fields, spillBatchRows)
	if err != nil {
		return nil, err
	}
	defer inRun.Close()
	var received int64
	for b, err := range incoming {
		if err != nil {
			return nil, err
		}
		for r := 0; r < b.NumRows(); r++ {
			p := 0
			if sig, ok := rowKey(b, spec.Keys, r); ok {
				p = partOf(sig, parts)
			}
			if err := inRun.Append(p, b, r, received); err != nil {
				return nil, err
			}
			received++
		}
	}
	if err := inRun.Seal(); err != nil {
		return nil, err
	}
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
	err = sources.ScanTableBatches(ctx, tbl, filter, func(open *frame.Frame) error {
		if openRun == nil {
			openFields = open.Fields
			openRun, err = spill.NewRun(budget.Dir, "open", parts, openFields, spillBatchRows)
			if err != nil {
				return err
			}
		}
		for r := 0; r < open.NumRows(); r++ {
			sig, ok := rowKey(open, spec.Keys, r)
			if !ok {
				continue
			}
			if err := openRun.Append(partOf(sig, parts), open, r, 0); err != nil {
				return err
			}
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

	// One partition at a time: its incoming half, its open half, the rows it
	// writes to disk and the rows it supersedes kept.
	outRun, err := spill.NewRun(budget.Dir, "out", parts, fields, spillBatchRows)
	if err != nil {
		return nil, err
	}
	defer outRun.Close()
	var supersede *frame.Frame
	var counts historyCounts
	var written int64
	// The peak this merge holds: the two halves of the partition being merged,
	// plus the superseded rows, which accumulate across every partition and are
	// not spilled. The package comment calls those "its changes, not the
	// table", and for a delta merge they are. For a snapshot that closes most
	// of what was open — a full reload, a source that changed a tracked column
	// everywhere — they are the table, and nothing was measuring them.
	var peak int64
	for p := 0; p < parts; p++ {
		inPart, _, err := inRun.Load(p)
		if err != nil {
			return nil, err
		}
		var openPart *frame.Frame
		if openRun != nil {
			if openPart, _, err = openRun.Load(p); err != nil {
				return nil, err
			}
		} else {
			openPart = frame.New(fields)
		}
		out, sup, c, err := historyMergeFrames(inPart, openPart, spec)
		if err != nil {
			return nil, err
		}
		counts.add(c)
		if held := inPart.Bytes() + openPart.Bytes() + supersedeBytes(supersede); held > peak {
			peak = held
		}
		for r := 0; r < out.NumRows(); r++ {
			if err := outRun.Append(p, out, r, written); err != nil {
				return nil, err
			}
			written++
		}
		if supersede == nil {
			supersede = frame.New(sup.Fields)
		}
		for r := 0; r < sup.NumRows(); r++ {
			supersede.AppendCells(0, sup, r, nil)
		}
	}
	if err := outRun.Seal(); err != nil {
		return nil, err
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
	res.RowsWritten = int(written)
	res.RowsClosed = counts.Closed
	res.RowsDeleted = counts.Deleted
	res.MissingDeletes = counts.MissingDeletes
	res.AbsentDeletes = counts.AbsentDeletes
	res.RowsUnchanged = counts.Unchanged
	if written == 0 {
		return res, nil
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
