package targets

// Merging a frame into a governed Iceberg table, both ways.
//
// The encoding is chosen in merge.go; this file is what each one actually does.
// Both land the same logical result in one commit, and the difference is only
// in what the commit contains:
//
//   - **copy-on-write** overwrites the rows whose keys the batch carries and
//     adds the batch, in a single snapshot. Iceberg resolves that to rewriting
//     the data files those keys live in, so the table afterwards holds nothing
//     but data files and any reader can read it.
//   - **merge-on-read** writes the batch as new data files and an equality
//     delete keyed on the merge columns, committed together as a row delta.
//     Nothing is rewritten, so the write costs what the batch costs.
//
// The order of the two halves of a merge-on-read commit is load-bearing, and
// getting it backwards fails silently in the worst direction: an equality
// delete applies to every data file whose sequence number is below its own, so
// appending the new rows before committing the delete makes the merge erase
// exactly what it just wrote. The table loses the updated row and the inserted
// one, and reports success. TestBothEncodingsProduceTheSameTable is what caught
// it, and is the reason both encodings are checked against the same expected
// table rather than each against its own.

import (
	"context"
	"fmt"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// MergeIceberg merges a frame into an Iceberg table by its declared keys.
func MergeIceberg(ctx context.Context, tbl *icetable.Table, f *frame.Frame, spec MergeSpec) (*MergeResult, error) {
	if len(spec.Keys) == 0 {
		return nil, fmt.Errorf("MISSING_MERGE_KEYS: a merge needs at least one key column")
	}
	if err := spec.validate(); err != nil {
		return nil, err
	}
	if err := keysExist(f, spec.Keys); err != nil {
		return nil, err
	}

	capability := TargetCapability{FormatVersion: tbl.Metadata().FormatVersion()}
	encoding, err := SelectEncoding(spec.Strategy, capability)
	if err != nil {
		return nil, err
	}

	// An empty batch supersedes nothing and adds nothing. Short-circuited here
	// because the Parquet writer underneath panics on a zero-row record rather
	// than writing an empty file, and because a merge that does nothing should
	// not produce a snapshot saying it did.
	if f.NumRows() == 0 {
		return &MergeResult{
			Table:         tbl.Identifier()[len(tbl.Identifier())-1],
			Encoding:      encoding,
			FormatVersion: capability.FormatVersion,
		}, nil
	}

	// A historized merge writes more rows than it was handed: each open row it
	// supersedes is re-emitted carrying an end date, so the version it held
	// survives as data. `f` stays the authority on which rows to supersede —
	// the expanded set includes closed rows, which must never widen the filter.
	// `supersede` is the open rows this merge actually replaces, and it — not
	// the incoming batch — is what the overwrite filter and the equality delete
	// are built from. A snapshot closes keys the batch never mentions, and
	// leaves unchanged keys alone; neither set can be derived from the batch.
	toWrite, supersede := f, f
	var counts historyCounts
	if spec.Retention == RetainHistory {
		toWrite, supersede, counts, err = closeAndInsert(ctx, tbl, f, spec)
		if err != nil {
			return nil, err
		}
	} else if spec.Deletes != nil {
		// A replace merge that is told which rows are deletions removes those
		// keys and writes the rest: the key of a deleted row supersedes what
		// the table holds, and the row itself is not written back.
		if toWrite, err = withoutDeletes(f, spec); err != nil {
			return nil, err
		}
	}

	res := &MergeResult{
		Table:          tbl.Identifier()[len(tbl.Identifier())-1],
		Encoding:       encoding,
		FormatVersion:  capability.FormatVersion,
		RowsWritten:    toWrite.NumRows(),
		RowsClosed:     counts.Closed,
		RowsDeleted:    counts.Deleted,
		MissingDeletes: counts.MissingDeletes,
		AbsentDeletes:  counts.AbsentDeletes,
		RowsUnchanged:  counts.Unchanged,
	}

	// The batch had rows but they resolved to nothing to write: a delete for a
	// key the table holds no open row for is the case that reaches here. It is
	// a no-op by design — replaying a delete must stay harmless — so it is
	// reported and not committed. Guarding on the incoming frame alone would
	// miss it, and the writer panics on a zero-row record rather than writing
	// an empty file.
	if toWrite.NumRows() == 0 {
		// A replace merge of nothing but deletions still has something to do:
		// the keys leave the table. A merge that does nothing at all commits
		// only what the caller asked to be committed with it.
		if spec.Retention == RetainNothing && (supersede.NumRows() > 0 || spec.TruncateFirst) {
			switch encoding {
			case MergeOnRead:
				return res, mergeOnRead(ctx, tbl, supersede, nil, spec, res)
			default:
				return res, copyOnWrite(ctx, tbl, supersede, nil, spec)
			}
		}
		if len(spec.TableProps) > 0 {
			return res, commitProps(ctx, tbl, spec)
		}
		return res, nil
	}

	// A frame that fits the table as it stands is written by the parallel
	// writers and committed by path, once (mergewrite.go).
	if plan := fastMergePlan(ctx, tbl, toWrite.Fields, encoding, spec); plan != nil {
		pool := newFilePool(plan, spec.writers(plan, toWrite.NumRows()))
		defer pool.abort()
		endW := stage("data-file write")
		for b := range frameStream(toWrite, plan.rowGroup) {
			if err := pool.write(b); err != nil {
				return res, fmt.Errorf("WRITE_FAILED: %v", err)
			}
		}
		endW("rows", toWrite.NumRows())
		return res, commitMergeFast(ctx, tbl, plan, pool, encoding, supersede, spec, res)
	}

	rdr := newFrameBatches(toWrite, writeBatchRows)
	defer rdr.Release()
	switch encoding {
	case MergeOnRead:
		return res, mergeOnRead(ctx, tbl, supersede, rdr, spec, res)
	default:
		return res, copyOnWrite(ctx, tbl, supersede, rdr, spec)
	}
}

// writers is how many files this merge writes at once for rows rows.
func (s MergeSpec) writers(p *fastPlan, rows int) int {
	if s.Writers > 0 {
		return s.Writers
	}
	return p.writersFor(rows)
}

// commitProps commits table properties alone: a merge that changed no row
// still has to record how far its stream has got.
func commitProps(ctx context.Context, tbl *icetable.Table, spec MergeSpec) error {
	txn := tbl.NewTransaction()
	if err := txn.SetProperties(spec.TableProps); err != nil {
		return fmt.Errorf("WRITE_FAILED: %v", err)
	}
	if _, err := txn.Commit(ctx); err != nil {
		return fmt.Errorf("WRITE_FAILED: %v", err)
	}
	return nil
}

// onlyProps is what a streamed merge that wrote nothing still commits: the
// properties, when the caller gave any (a change stream's offset).
func onlyProps(ctx context.Context, tbl *icetable.Table, spec MergeSpec) error {
	if len(spec.TableProps) == 0 {
		return nil
	}
	return commitProps(ctx, tbl, spec)
}

// withoutDeletes is the rows of f that are not deletions, minus the operation
// column when the merge says to drop it.
func withoutDeletes(f *frame.Frame, spec MergeSpec) (*frame.Frame, error) {
	opIdx := indexOfField(f, spec.Deletes.OperationColumn)
	if opIdx < 0 {
		return nil, fmt.Errorf("UNKNOWN_OPERATION_COLUMN: %q is not a column of the frame being merged", spec.Deletes.OperationColumn)
	}
	var fields []frame.Field
	var keep []int
	for i, fl := range f.Fields {
		if spec.DropOperation && i == opIdx {
			continue
		}
		fields = append(fields, fl)
		keep = append(keep, i)
	}
	out := frame.NewSized(fields, f.NumRows())
	row := make([]frame.Value, len(fields))
	for r := 0; r < f.NumRows(); r++ {
		if spec.Deletes.isDelete(f, r) {
			continue
		}
		for j, i := range keep {
			row[j] = f.Col(i).At(r)
		}
		if err := out.Append(row); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// copyOnWrite replaces the rows the batch supersedes and adds the batch, as one
// snapshot.
//
// The overwrite filter is built from the keys the batch actually carries, not
// from AlwaysTrue: an unfiltered overwrite would replace the whole table, which
// is a different operation that happens to succeed on a batch covering every
// key.
func copyOnWrite(ctx context.Context, tbl *icetable.Table, incoming *frame.Frame, rdr array.RecordReader, spec MergeSpec) error {
	filter, err := keyFilter(incoming, spec)
	if err != nil {
		return err
	}
	txn := tbl.NewTransaction()
	if spec.TruncateFirst {
		if err := txn.Delete(ctx, iceberg.AlwaysTrue{}, spec.SnapshotProps); err != nil {
			return fmt.Errorf("WRITE_FAILED: truncate: %v", err)
		}
	}
	endOW := stage("cow overwrite (rewrite+write)")
	if rdr == nil {
		// Nothing to write back: the keys the batch names are removed.
		if err := txn.Delete(ctx, filter, spec.SnapshotProps); err != nil {
			return fmt.Errorf("WRITE_FAILED: copy-on-write delete: %v", err)
		}
	} else {
		if err := txn.Overwrite(ctx, rdr, spec.SnapshotProps, icetable.WithOverwriteFilter(filter)); err != nil {
			return fmt.Errorf("WRITE_FAILED: copy-on-write overwrite: %v", err)
		}
		if err := rdr.Err(); err != nil {
			return err
		}
	}
	endOW()
	if len(spec.TableProps) > 0 {
		if err := txn.SetProperties(spec.TableProps); err != nil {
			return fmt.Errorf("WRITE_FAILED: %v", err)
		}
	}
	endC := stage("commit")
	if _, err := txn.Commit(ctx); err != nil {
		return fmt.Errorf("WRITE_FAILED: %v", err)
	}
	endC()
	return nil
}

// mergeOnRead writes the batch plus an equality delete on its keys, committed
// together.
func mergeOnRead(ctx context.Context, tbl *icetable.Table, incoming *frame.Frame, rdr array.RecordReader, spec MergeSpec, res *MergeResult) error {
	// The delete is keyed on the merge keys *plus* the current flag when the
	// table is historized, so it supersedes only the open version. Keyed on the
	// merge keys alone it would match every version of the key, and the next
	// compaction would make that permanent.
	deleteKeys, err := spec.mergeOnReadDeleteKeys()
	if err != nil {
		return err
	}
	fieldIDs, err := equalityFieldIDs(tbl, deleteKeys)
	if err != nil {
		return err
	}

	txn := tbl.NewTransaction()
	if spec.TruncateFirst {
		if err := txn.Delete(ctx, iceberg.AlwaysTrue{}, spec.SnapshotProps); err != nil {
			return fmt.Errorf("WRITE_FAILED: truncate: %v", err)
		}
	}

	// The delete carries only the key columns: it identifies rows to supersede,
	// and any other column in it would be read as part of the match.
	var keyRec arrow.Record
	if incoming.NumRows() > 0 {
		keyRec, err = keyRecord(incoming, spec, deleteKeys)
		if err != nil {
			return err
		}
		defer keyRec.Release()
	}

	var deletes []iceberg.DataFile
	if incoming.NumRows() > 0 {
		// Nothing is superseded when the batch is all inserts, or when a
		// snapshot changed nothing. There is then no delete to write, and an
		// equality delete over zero rows is not an empty delete — the writer
		// refuses a record with no rows at all.
		endEq := stage("mor equality-delete write")
		deletes, err = txn.WriteEqualityDeletes(ctx, fieldIDs, oneBatch(keyRec))
		if err != nil {
			return fmt.Errorf("WRITE_FAILED: equality deletes: %v", err)
		}
		endEq()
	}
	res.DeleteFiles = len(deletes)

	// The delete is committed before the rows, and the order is the whole
	// correctness argument.
	//
	// An equality delete applies to data files whose sequence number is below
	// its own. Operations within a transaction take increasing sequence
	// numbers, so appending first puts the new rows *under* the delete and the
	// merge erases exactly what it just wrote — three rows in, a table missing
	// them afterwards. Committing the delta first leaves the append above it,
	// where the delete cannot reach.
	if len(deletes) > 0 {
		if err := txn.NewRowDelta(spec.SnapshotProps).AddDeletes(deletes...).Commit(ctx); err != nil {
			return fmt.Errorf("WRITE_FAILED: row delta: %v", err)
		}
	}

	if rdr != nil {
		endA := stage("mor append (data write)")
		if err := txn.Append(ctx, rdr, spec.SnapshotProps); err != nil {
			return fmt.Errorf("WRITE_FAILED: %v", err)
		}
		if err := rdr.Err(); err != nil {
			return fmt.Errorf("WRITE_FAILED: %v", err)
		}
		endA()
	}
	if len(spec.TableProps) > 0 {
		if err := txn.SetProperties(spec.TableProps); err != nil {
			return fmt.Errorf("WRITE_FAILED: %v", err)
		}
	}
	endC := stage("commit")
	if _, err := txn.Commit(ctx); err != nil {
		return fmt.Errorf("WRITE_FAILED: %v", err)
	}
	endC()
	return nil
}

// keysExist reports a merge key the frame does not carry, before any write
// begins rather than as a column-not-found inside a transaction.
func keysExist(f *frame.Frame, keys []string) error {
	for _, k := range keys {
		if indexOfField(f, k) < 0 {
			return fmt.Errorf("UNKNOWN_MERGE_KEY: %q is not a column of the frame being written", k)
		}
	}
	return nil
}
