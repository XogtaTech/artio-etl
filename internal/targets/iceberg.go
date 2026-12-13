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
	"iter"
	"strconv"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	arrowmem "github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// Retention says what a merge is allowed to do to the versions already there.
// It has no default: see MergeSpec.Retention.
const (
	// RetainNothing is a type-1 upsert. A key's previous values are gone after
	// the merge, and no record of them survives.
	RetainNothing = "replace"
	// RetainHistory supersedes only the row a key currently has open. Closed
	// versions are never matched, so nothing that already carries an end date
	// can be touched by a later run.
	RetainHistory = "historized"
)

// MergeSpec is what a load declares about merging into a governed table.
type MergeSpec struct {
	// Keys identify a row across runs. Required: a merge with no key is an
	// append wearing the wrong name.
	Keys []string
	// Strategy is "auto" (the default), "copy-on-write" or "merge-on-read".
	Strategy string

	// Retention is "replace" or "historized", and is required.
	//
	// There is deliberately no default, because the two differ in whether the
	// table's earlier versions still exist afterwards and the safe one cannot
	// be guessed. A merge keyed on `cust_id` alone matches *every* version of
	// that customer, not just the open one — so run against a historized
	// dimension it discards the history and reports success. Under
	// merge-on-read the equality delete supersedes those versions and the next
	// compaction makes it permanent, which is the point at which the data is
	// actually unrecoverable.
	//
	// Making this explicit is the only way the destructive reading cannot be
	// reached by leaving a field out.
	Retention string

	// History names the columns that mark a row's open interval, and is
	// required when Retention is "historized". Either is enough: the open row
	// is the one whose CurrentFlag is true, or whose EffectiveTo is null.
	History *HistorySpec

	// Deletes says which incoming rows are deletions. Optional: a batch that
	// only inserts and updates does not need it. When set, a delete closes the
	// key's open row and marks it deleted; it never removes anything.
	Deletes *DeleteSpec

	// Completeness says whether the batch is the whole population or part of
	// it, and it decides what a key's *absence* means. See the constants.
	Completeness string

	// SnapshotAt is when the snapshot was taken, and is required for one.
	// A key deleted by absence has no incoming row, so it has no effectiveFrom
	// to be closed at; the snapshot's own instant is the only defensible end
	// date for it.
	SnapshotAt *frame.Value

	// Workers is how many key partitions the streamed merge merges at once.
	// Zero lets the merge divide the machine, bounded by the budget: each
	// worker holds one partition's two halves, so the resident set rises with
	// the count and a stated ceiling has to survive it. One is the serial
	// merge, and the two produce the same table.
	Workers int
	// Writers is how many data files the merge writes at once on the direct
	// write path. Zero means the default for a frame in memory.
	Writers int

	// TrackedColumns are the columns whose change opens a new version. Empty
	// means every non-metadata column is tracked.
	//
	// Without this a snapshot source rewrites the entire dimension every run:
	// each key's open row is closed and reopened even when nothing about it
	// changed, so a daily load makes a year of identical versions.
	TrackedColumns []string

	// The fields below are set by the change-data-capture sink and by nothing
	// else. They let one commit carry what a stream needs to be exactly-once:
	// the position the data reaches, written in the same atomic Iceberg commit
	// as the rows it belongs to.

	// SnapshotProps are put in the summary of every snapshot the merge makes.
	SnapshotProps iceberg.Properties
	// TableProps are set on the table in the same commit.
	TableProps iceberg.Properties
	// TruncateFirst deletes every row of the table before the merge applies,
	// in the same commit. Replace retention only.
	TruncateFirst bool
	// DropOperation removes Deletes.OperationColumn from the rows a replace
	// merge writes: the column says what to do with a row and is no part of it.
	DropOperation bool
}

// Completeness values. The distinction only matters for what absence means,
// and it is the difference between a missed delete and a mass deletion.
const (
	// Delta is a partial batch: it carries the rows that changed, and a key it
	// does not mention is a key it says nothing about. The default.
	Delta = "delta"
	// Snapshot is the whole population as of an instant: a key absent from it
	// has been deleted at the source, and the merge closes it.
	Snapshot = "snapshot"
)

// HistorySpec names the interval columns of a historized table. They are the
// contract's `currentFlag` and `effectiveTo`.
type HistorySpec struct {
	CurrentFlag string
	EffectiveTo string
	// EffectiveFrom is the input column carrying when the incoming version
	// starts. Closing a row writes that instant into its EffectiveTo, so the
	// two versions meet without a gap and without overlapping.
	EffectiveFrom string
	// DeletedFlag marks a version that was ended by a deletion rather than
	// superseded by a newer one. Required on a historized merge, so a delete
	// has somewhere to be recorded and can never be expressed by removing the
	// row. See DeleteSpec.
	DeletedFlag string
}

// DeleteSpec says how an incoming row announces that it is a deletion. It
// mirrors the contract's `operationColumn` and `operations.delete`.
type DeleteSpec struct {
	OperationColumn string
	Codes           []string
}

// isDelete reports whether a row carries one of the delete codes.
func (d *DeleteSpec) isDelete(f *frame.Frame, r int) bool {
	if d == nil {
		return false
	}
	j := indexOfField(f, d.OperationColumn)
	if j < 0 {
		return false
	}
	v := f.Col(j).At(r)
	if v.Null || v.Kind != frame.KindString {
		return false
	}
	for _, c := range d.Codes {
		if v.S == c {
			return true
		}
	}
	return false
}

// validate reports a spec that cannot be acted on safely.
func (s MergeSpec) validate() error {
	switch s.Retention {
	case RetainNothing:
	case RetainHistory:
		if s.History == nil || (s.History.CurrentFlag == "" && s.History.EffectiveTo == "") {
			return fmt.Errorf(
				"MISSING_HISTORY_COLUMNS: a %q merge must name currentFlag or effectiveTo, "+
					"so the open row can be told from the closed ones", RetainHistory)
		}
		if s.History.EffectiveTo != "" && s.History.EffectiveFrom == "" {
			return fmt.Errorf(
				"MISSING_EFFECTIVE_FROM: closing a row needs the instant the new version " +
					"starts, so effectiveFrom must be named alongside effectiveTo")
		}
		switch s.Completeness {
		case "", Delta:
		case Snapshot:
			if s.SnapshotAt == nil {
				return fmt.Errorf(
					"MISSING_SNAPSHOT_AT: a %q merge closes keys that are absent, and an "+
						"absent key has no row to take an effectiveFrom from; the "+
						"snapshot's own instant must be given", Snapshot)
			}
		default:
			return fmt.Errorf(
				"UNSUPPORTED_COMPLETENESS: %q is not a completeness; it is %q or %q",
				s.Completeness, Delta, Snapshot)
		}
		if s.History.DeletedFlag == "" {
			// Required even for a batch that carries no deletes today. A
			// dimension acquires one eventually, and a table without the column
			// leaves removing the row as the only way to express it — which is
			// the loss this whole retention model exists to prevent. Adding the
			// column later means rewriting the table.
			return fmt.Errorf(
				"MISSING_DELETED_FLAG: a %q merge must name a deletedFlag column, so a "+
					"deletion is recorded on the row rather than by removing it",
				RetainHistory)
		}
	case "":
		return fmt.Errorf(
			"MISSING_RETENTION: a merge must declare retention %q or %q; there is no "+
				"default because %q discards a key's earlier versions",
			RetainHistory, RetainNothing, RetainNothing)
	default:
		return fmt.Errorf(
			"UNSUPPORTED_RETENTION: %q is not a retention; it is %q or %q",
			s.Retention, RetainHistory, RetainNothing)
	}
	return nil
}

// openRow is the predicate isolating the version a key currently has open, or
// nil when the merge is not historized.
func (s MergeSpec) openRow() iceberg.BooleanExpression {
	if s.Retention != RetainHistory || s.History == nil {
		return nil
	}
	if s.History.CurrentFlag != "" {
		return iceberg.EqualTo(iceberg.Reference(s.History.CurrentFlag), true)
	}
	return iceberg.IsNull(iceberg.Reference(s.History.EffectiveTo))
}

// MergeResult reports what a merge did, including which encoding it used.
//
// The encoding is reported rather than assumed because it can be chosen by
// detection: an operator reading a manifest must be able to see which one ran
// without re-deriving it from the table's format version at the time.
type MergeResult struct {
	Table         string   `json:"table"`
	Encoding      Encoding `json:"encoding"`
	FormatVersion int      `json:"formatVersion"`
	RowsWritten   int      `json:"rowsWritten"`
	// RowsClosed counts open versions re-emitted with an end date, which is
	// how much history this merge preserved that a replace would have dropped.
	RowsClosed int `json:"rowsClosed,omitempty"`
	// RowsDeleted counts the closed rows that were closed by a deletion. No
	// row was removed to produce them.
	RowsDeleted int `json:"rowsDeleted,omitempty"`
	// MissingDeletes counts deletes for keys the table held no open row for.
	MissingDeletes int `json:"missingDeletes,omitempty"`
	// AbsentDeletes counts keys closed because a snapshot stopped carrying
	// them — the delete that arrives as silence rather than as an event.
	AbsentDeletes int `json:"absentDeletes,omitempty"`
	// RowsUnchanged counts keys whose tracked columns matched, so no version
	// was opened and the row already there still stands.
	RowsUnchanged int `json:"rowsUnchanged,omitempty"`
	DeleteFiles   int `json:"deleteFiles,omitempty"`

	// Held is the most the streamed merge held at one time: the two halves of
	// the partition being merged, and the superseded rows, which accumulate
	// across every partition. Zero from the resident merge, which holds both
	// sides and the whole result by construction and does not claim otherwise.
	Held int64 `json:"held,omitempty"`
	// Workers is how many partitions were merged at once, and Partitions how
	// many there were. A run that is slower than its cores suggest is usually
	// a run where these two are one and thirty-two.
	Workers    int `json:"workers,omitempty"`
	Partitions int `json:"partitions,omitempty"`
	// OverBudget records that Held exceeded the declared budget.
	//
	// The partition count is fixed — eight or thirty-two — because neither
	// side's size is known before the streams have been consumed, so it cannot
	// be derived from the data the way a join's is. That makes measuring it
	// the only honest option: a merge that did not fit says so, rather than
	// the count being assumed adequate because it usually is.
	OverBudget bool `json:"overBudget,omitempty"`
}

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

func indexOfField(f *frame.Frame, name string) int {
	for i, fl := range f.Fields {
		if fl.Name == name {
			return i
		}
	}
	return -1
}

// equalityFieldIDs resolves the merge keys to the table's own field IDs, which
// is what an equality delete is written against — names are a schema's current
// spelling, IDs are what survives a rename.
func equalityFieldIDs(tbl *icetable.Table, keys []string) ([]int, error) {
	schema := tbl.Schema()
	ids := make([]int, len(keys))
	for i, k := range keys {
		fld, ok := schema.FindFieldByName(k)
		if !ok {
			return nil, fmt.Errorf(
				"UNKNOWN_MERGE_KEY: %q is not a column of table %s", k, tbl.Identifier())
		}
		ids[i] = fld.ID
	}
	return ids, nil
}

// keyFilter builds the predicate matching every key the batch carries.
//
// A single-column key becomes one IN over the batch's distinct values: one
// predicate however many rows there are, which Iceberg prunes manifests and
// files with. A composite key becomes an OR of ANDs — one term per row —
// because there is no row-constructor IN in the expression grammar, and an IN
// per column would match the cross product rather than the rows. That OR is
// built as a balanced tree, not a chain: iceberg-go visits an expression
// recursively, and a chain of ten million terms is ten million frames deep.
// A day-one snapshot of ten million profiles overflowed the stack that way.
func keyFilter(f *frame.Frame, spec MergeSpec) (iceberg.BooleanExpression, error) {
	keys := spec.Keys
	if f.NumRows() == 0 {
		// Nothing to supersede. AlwaysFalse leaves the table untouched, where
		// AlwaysTrue would empty it.
		return iceberg.AlwaysFalse{}, nil
	}

	idx := make([]int, len(keys))
	for i, k := range keys {
		idx[i] = indexOfField(f, k)
	}

	var out iceberg.BooleanExpression
	if len(keys) == 1 {
		set, err := keySet(keys[0], f.Col(idx[0]))
		if err != nil {
			return nil, err
		}
		out = set
	} else {
		var terms []iceberg.BooleanExpression
		seen := make(map[string]bool, f.NumRows())
		for r := 0; r < f.NumRows(); r++ {
			var row iceberg.BooleanExpression
			sig := ""
			for i, ci := range idx {
				v := f.Col(ci).At(r)
				if v.Null {
					// A null key matches nothing under SQL semantics, so a row
					// carrying one supersedes nothing and must not widen the
					// filter. Skipping it here keeps that rule in one place.
					row = nil
					break
				}
				term, s, err := keyEqual(keys[i], v)
				if err != nil {
					return nil, err
				}
				sig += s + "|"
				if row == nil {
					row = term
				} else {
					row = iceberg.NewAnd(row, term)
				}
			}
			if row == nil || seen[sig] {
				continue
			}
			seen[sig] = true
			terms = append(terms, row)
		}
		out = orTree(terms)
	}
	if out == nil {
		return iceberg.AlwaysFalse{}, nil
	}
	// Scoped to the open row last, so it constrains every key term rather than
	// only the final one. Without it the filter matches a key's closed versions
	// too, and a copy-on-write merge overwrites the history it was supposed to
	// extend.
	if open := spec.openRow(); open != nil {
		out = iceberg.NewAnd(out, open)
	}
	return out, nil
}

// orTree joins terms with OR as a balanced tree, so its depth is logarithmic
// in the number of terms. nil for no terms.
func orTree(terms []iceberg.BooleanExpression) iceberg.BooleanExpression {
	switch len(terms) {
	case 0:
		return nil
	case 1:
		return terms[0]
	}
	mid := len(terms) / 2
	return iceberg.NewOr(orTree(terms[:mid]), orTree(terms[mid:]))
}

// keySet is the IN predicate over a single key column's distinct non-null
// values. Iceberg's IsIn is generic over its literal type, so the set is
// collected inside a type switch on the column's kind, exactly as keyEqual is.
func keySet(name string, col *frame.Column) (iceberg.BooleanExpression, error) {
	ref := iceberg.Reference(name)
	n := col.Len()
	first := -1
	for r := 0; r < n; r++ {
		if !col.At(r).Null {
			first = r
			break
		}
	}
	if first < 0 {
		return nil, nil
	}
	switch col.At(first).Kind {
	case frame.KindInt:
		seen := make(map[int64]struct{}, n)
		vals := make([]int64, 0, n)
		for r := 0; r < n; r++ {
			if v := col.At(r); !v.Null {
				if _, dup := seen[v.I]; !dup {
					seen[v.I] = struct{}{}
					vals = append(vals, v.I)
				}
			}
		}
		return iceberg.IsIn(ref, vals...), nil
	case frame.KindString:
		seen := make(map[string]struct{}, n)
		vals := make([]string, 0, n)
		for r := 0; r < n; r++ {
			if v := col.At(r); !v.Null {
				if _, dup := seen[v.S]; !dup {
					seen[v.S] = struct{}{}
					vals = append(vals, v.S)
				}
			}
		}
		return iceberg.IsIn(ref, vals...), nil
	case frame.KindBool:
		var t, fls bool
		for r := 0; r < n; r++ {
			if v := col.At(r); !v.Null {
				if v.B {
					t = true
				} else {
					fls = true
				}
			}
		}
		switch {
		case t && fls:
			return iceberg.IsIn(ref, true, false), nil
		case t:
			return iceberg.EqualTo(ref, true), nil
		default:
			return iceberg.EqualTo(ref, false), nil
		}
	default:
		return nil, fmt.Errorf(
			"UNSUPPORTED_MERGE_KEY: column %q is %s; a merge key is int, string or bool",
			name, col.At(first).Kind)
	}
}

// keyEqual builds the equality term for one key column of one row, and a
// signature that identifies the value so duplicate keys in a batch collapse to
// one term.
//
// Iceberg's EqualTo is generic over its literal types, so the predicate has to
// be built inside the type switch rather than from a value carried out of it.
//
// Only int, string and bool are accepted. A float key is refused for the reason
// the join's fast path refuses one — every NaN bit pattern compares alike — and
// date and timestamp are refused because the unit the frame stores them in
// (microseconds since epoch) has not been round-tripped against Iceberg's own
// date and timestamp literals here; a key that is silently a thousand times off
// would match nothing and supersede nothing. Both are additions waiting on a
// test, not exclusions on principle.
func keyEqual(name string, v frame.Value) (iceberg.BooleanExpression, string, error) {
	ref := iceberg.Reference(name)
	switch v.Kind {
	case frame.KindInt:
		return iceberg.EqualTo(ref, v.I), fmt.Sprintf("i:%d", v.I), nil
	case frame.KindString:
		return iceberg.EqualTo(ref, v.S), "s:" + v.S, nil
	case frame.KindBool:
		return iceberg.EqualTo(ref, v.B), fmt.Sprintf("b:%t", v.B), nil
	default:
		return nil, "", fmt.Errorf(
			"UNSUPPORTED_MERGE_KEY: column %q is %s; a merge key is int, string or bool",
			name, v.Kind)
	}
}

// frameRecord materialises a frame as one Arrow record, reusing the schema and
// column conversion the Parquet writer already defines so a merge and a landed
// file cannot disagree about a type or a null.
func frameRecord(f *frame.Frame) (arrow.Record, error) {
	return recordOf(f.Fields, f)
}

// mergeOnReadDeleteKeys is what the equality delete matches on.
//
// A historized merge adds the current flag, so only the open version is
// superseded. It has to be the flag rather than the end date: an equality
// delete matches values, and "the row whose effectiveTo is null" is not a value
// every reader agrees to match on. A historized table with only an end date can
// still merge — under copy-on-write, whose filter does express IS NULL.
func (s MergeSpec) mergeOnReadDeleteKeys() ([]string, error) {
	if s.Retention != RetainHistory {
		return s.Keys, nil
	}
	if s.History.CurrentFlag == "" {
		return nil, fmt.Errorf(
			"UNSUPPORTED_MERGE_ENCODING: a historized merge-on-read needs a currentFlag "+
				"column to isolate the open row; %q alone is expressible only under %q",
			s.History.EffectiveTo, EncodingCopyOnWrite)
	}
	return append(append([]string{}, s.Keys...), s.History.CurrentFlag), nil
}

// keyRecord materialises only the columns the delete matches on.
//
// The current flag is synthesised rather than read from the frame: the batch
// carries incoming rows, which have no opinion about the flag on the rows they
// supersede. What the delete needs is "the open one", which is the flag set
// true for every row.
func keyRecord(f *frame.Frame, spec MergeSpec, deleteKeys []string) (arrow.Record, error) {
	fields := make([]frame.Field, 0, len(deleteKeys))
	cols := make([]*frame.Column, 0, len(deleteKeys))
	for _, k := range deleteKeys {
		if spec.Retention == RetainHistory && k == spec.History.CurrentFlag {
			fld := frame.Field{Name: k, Kind: frame.KindBool}
			c := frame.NewColumnFor(fld, f.NumRows())
			for i := 0; i < f.NumRows(); i++ {
				c.Append(frame.Bool(true))
			}
			fields = append(fields, fld)
			cols = append(cols, c)
			continue
		}
		j := indexOfField(f, k)
		fields = append(fields, f.Fields[j])
		cols = append(cols, f.Col(j))
	}
	return recordOfColumns(fields, cols, f.NumRows())
}

func recordOf(fields []frame.Field, f *frame.Frame) (arrow.Record, error) {
	cols := make([]*frame.Column, len(fields))
	for i := range fields {
		cols[i] = f.Col(i)
	}
	return recordOfColumns(fields, cols, f.NumRows())
}

func errBuiltRows(built, want int) error {
	return fmt.Errorf("WRITE_FAILED: built %d rows from a frame of %d", built, want)
}

func recordOfColumns(fields []frame.Field, cols []*frame.Column, rows int) (arrow.Record, error) {
	schema := arrowSchemaOf(fields)
	bld := array.NewRecordBuilder(arrowmem.NewGoAllocator(), schema)
	defer bld.Release()
	for i := range fields {
		appendColumn(bld.Field(i), cols[i], fields[i].Kind)
	}
	rec := bld.NewRecord()
	if int(rec.NumRows()) != rows {
		rec.Release()
		return nil, fmt.Errorf(
			"WRITE_FAILED: built %d rows from a frame of %d", rec.NumRows(), rows)
	}
	return rec, nil
}

// oneBatch adapts a single record to the sequence the delete writer consumes.
func oneBatch(rec arrow.Record) iter.Seq2[arrow.RecordBatch, error] {
	return func(yield func(arrow.RecordBatch, error) bool) {
		yield(rec, nil)
	}
}

// closeAndInsert builds what a historized merge actually writes.
//
// This is the half of SCD2 that keeps the merge non-destructive, and the reason
// it is safe under compaction. Superseding the open row on its own discards the
// values it held. Reading it first and re-emitting it — same values, its
// current flag cleared, its end date set to when the incoming version starts —
// turns the old version into an ordinary data row that stands on its own. The
// original is then free to be superseded and compacted away, because nothing
// unique to it remains there.
//
// So the merge writes two rows per changed key where it previously wrote one:
//
//	(2, Lyon, is_current=true,  effective_to=null)   read, then superseded
//	(2, Lyon, is_current=false, effective_to=T)      re-emitted, keeps the past
//	(2, Nice, is_current=true,  effective_to=null)   the incoming version
//
// A key the batch carries that the table has no open row for is an insert, and
// contributes only its own row.
func closeAndInsert(ctx context.Context, tbl *icetable.Table, incoming *frame.Frame, spec MergeSpec) (*frame.Frame, *frame.Frame, historyCounts, error) {
	// What the scan may prune, and the one case where it may prune nothing.
	//
	// A delta batch says nothing about keys it omits, so only the open rows for
	// its own keys are of interest and the scan is bounded by them. A snapshot
	// is the whole population, so a key it omits has been deleted — and absence
	// cannot be pushed into a predicate. Finding what is not there means
	// reading every open row. That read is the floor for snapshot sources and
	// no pushdown can lower it.
	if tbl.CurrentSnapshot() == nil {
		// No open row can exist, so nothing is closed: the first load of a
		// table is its incoming rows (firstload.go).
		return historyIncomingOnly(incoming, incoming.Fields, spec)
	}
	var (
		filter iceberg.BooleanExpression
		err    error
	)
	switch {
	case spec.Completeness == Snapshot:
		filter = spec.openRow()
	default:
		if filter, err = keyFilter(incoming, spec); err != nil {
			return nil, nil, historyCounts{}, err
		}
	}

	starts, err := startsByKey(incoming, spec)
	if err != nil {
		return nil, nil, historyCounts{}, err
	}

	// Where each key's incoming row is, and which keys are explicit deletions.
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
	var supersede *frame.Frame
	settled := map[string]bool{}
	// The keys whose open row is being replaced, as a set: the incoming
	// pass below asks this once per row, and a scan of the supersede frame
	// there was ten million rows times a hundred thousand.
	superseded := map[string]bool{}
	var counts historyCounts

	// The open rows are walked a batch at a time and dropped behind: what a
	// merge keeps of them is the rows it closes, not the table. Held whole, ten
	// million open rows beside the ten million incoming ones was what a pod
	// could not hold and a laptop did not notice.
	endScan := stage("closeAndInsert scan of open rows")
	err = scanOpenRows(ctx, tbl, filter, spec, func(open *frame.Frame) error {
		if supersede == nil {
			supersede = frame.New(open.Fields)
		}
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
				// Deleted by absence. The commonest delete there is, and the only
				// one with no incoming row to be dated from.
				end, wasDeleted = *spec.SnapshotAt, true
				counts.AbsentDeletes++

			case !present:
				// A delta said nothing about this key, so neither does the merge.
				continue

			case deleted[sig]:
				end, wasDeleted = starts[sig], true

			case unchangedFrom(open, r, incoming, ir, spec):
				// Nothing tracked changed, so there is no new version to open and
				// the row already there is still correct. Left alone — not
				// superseded, so it must not reach the filter either, or a
				// copy-on-write overwrite would remove a row nothing replaces.
				settled[sig] = true
				counts.Unchanged++
				continue

			default:
				end = starts[sig]
			}

			row, err := closedRow(open, incoming.Fields, spec, r, end, wasDeleted)
			if err != nil {
				return err
			}
			if err := out.Append(row); err != nil {
				return err
			}
			keep := make([]frame.Value, len(open.Fields))
			open.RowInto(r, keep)
			if err := supersede.Append(keep); err != nil {
				return err
			}
			superseded[sig] = true
			counts.Closed++
			if wasDeleted {
				counts.Deleted++
			}
			settled[sig] = true
		}
		return nil
	})
	endScan("closed", counts.Closed)
	if err != nil {
		return nil, nil, historyCounts{}, err
	}
	if supersede == nil {
		// No open row at all: nothing to supersede, and the filter built from
		// this frame needs the key columns to exist.
		supersede = frame.New(incoming.Fields)
	}

	// A deletion contributes no open version: the key's history ends with the
	// row just closed, carrying its end date and the deleted flag. That is the
	// whole of a soft delete — the values are still there, and nothing was
	// removed to express it.
	for r := 0; r < incoming.NumRows(); r++ {
		sig, ok := rowKey(incoming, spec.Keys, r)
		if !ok {
			continue
		}
		if deleted[sig] {
			if !settled[sig] {
				// Replaying a delete must stay harmless, so a delete for a key
				// with no open row is counted, not failed — the asymmetry the
				// PySpark engine records as missingDeletes.
				counts.MissingDeletes++
			}
			continue
		}
		if counts.Unchanged > 0 && settled[sig] && !superseded[sig] {
			continue // unchanged: its open row stands
		}
		row := make([]frame.Value, len(incoming.Fields))
		incoming.RowInto(r, row)
		if err := out.Append(append([]frame.Value{}, row...)); err != nil {
			return nil, nil, historyCounts{}, err
		}
	}
	return out, supersede, counts, nil
}

// keySignature is the text a key value contributes to a row's signature:
// the same text keyEqual reports, without building the expression, which is
// what a row-by-row signature over ten million rows can afford.
func keySignature(v frame.Value) (string, bool) {
	switch v.Kind {
	case frame.KindInt:
		return "i:" + strconv.FormatInt(v.I, 10), true
	case frame.KindString:
		return "s:" + v.S, true
	case frame.KindBool:
		return "b:" + strconv.FormatBool(v.B), true
	}
	return "", false
}

// unchangedFrom reports whether every tracked column agrees between the open
// row and the incoming one, so no new version is warranted.
//
// Equality is null-safe: a value that becomes null, or stops being null, is a
// change. Columns the merge itself maintains are never compared — the open row
// has a null end date and the incoming row does not carry one, and treating
// that as a difference would make every row look changed.
func unchangedFrom(open *frame.Frame, or int, incoming *frame.Frame, ir int, spec MergeSpec) bool {
	tracked := spec.TrackedColumns
	if len(tracked) == 0 {
		for _, f := range incoming.Fields {
			if spec.isMetadataColumn(f.Name) {
				continue
			}
			tracked = append(tracked, f.Name)
		}
	}
	for _, name := range tracked {
		oi, ii := indexOfField(open, name), indexOfField(incoming, name)
		if oi < 0 || ii < 0 {
			return false
		}
		if !sameValue(open.Col(oi).At(or), incoming.Col(ii).At(ir)) {
			return false
		}
	}
	return true
}

// isMetadataColumn reports a column the merge maintains rather than carries.
func (s MergeSpec) isMetadataColumn(name string) bool {
	if s.History == nil {
		return false
	}
	if s.Deletes != nil && name == s.Deletes.OperationColumn {
		return true
	}
	switch name {
	case s.History.CurrentFlag, s.History.EffectiveTo,
		s.History.EffectiveFrom, s.History.DeletedFlag:
		return true
	}
	return false
}

// sameValue is null-safe equality over the kinds a tracked column may hold.
// Containers compare unequal, which errs toward opening a version rather than
// missing one.
func sameValue(a, b frame.Value) bool {
	if a.Null || b.Null {
		return a.Null && b.Null
	}
	if a.Kind != b.Kind {
		return false
	}
	switch a.Kind {
	case frame.KindInt, frame.KindTimestamp, frame.KindDate:
		return a.I == b.I
	case frame.KindString:
		return a.S == b.S
	case frame.KindBool:
		return a.B == b.B
	case frame.KindFloat:
		return a.F == b.F
	default:
		return false
	}
}

// historyCounts is what a historized merge did beyond writing the batch.
type historyCounts struct {
	// Closed is open versions re-emitted carrying an end date.
	Closed int
	// Deleted is how many of those were closed by a deletion rather than
	// superseded.
	Deleted int
	// MissingDeletes is deletes for keys with no open row. Harmless by design
	// — replaying a delete must stay a no-op — but counted, because a batch
	// full of them usually means the keys are wrong.
	MissingDeletes int
	// AbsentDeletes is keys closed because a snapshot stopped carrying them.
	AbsentDeletes int
	// Unchanged is keys whose tracked columns matched, so no version opened.
	Unchanged int
}

// startsByKey maps each incoming key to the instant its version begins.
func startsByKey(incoming *frame.Frame, spec MergeSpec) (map[string]frame.Value, error) {
	fromIdx := indexOfField(incoming, spec.History.EffectiveFrom)
	if fromIdx < 0 {
		return nil, fmt.Errorf(
			"UNKNOWN_EFFECTIVE_FROM: %q is not a column of the frame being written",
			spec.History.EffectiveFrom)
	}
	out := make(map[string]frame.Value, incoming.NumRows())
	for r := 0; r < incoming.NumRows(); r++ {
		sig, ok := rowKey(incoming, spec.Keys, r)
		if !ok {
			continue
		}
		v := incoming.Col(fromIdx).At(r)
		if v.Null {
			return nil, fmt.Errorf(
				"NULL_EFFECTIVE_FROM: %q is null on an incoming row; a version with no "+
					"start cannot close the one before it", spec.History.EffectiveFrom)
		}
		out[sig] = v
	}
	return out, nil
}

// closedRow re-emits an open row as a closed one: every value it held, its
// current flag cleared, its end date set.
func closedRow(open *frame.Frame, fields []frame.Field, spec MergeSpec, r int, end frame.Value, wasDeleted bool) ([]frame.Value, error) {
	row := make([]frame.Value, len(fields))
	for i, f := range fields {
		switch f.Name {
		case spec.History.CurrentFlag:
			row[i] = frame.Bool(false)
		case spec.History.EffectiveTo:
			v, err := asInstant(end, f.Kind)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", f.Name, err)
			}
			row[i] = v
		case spec.History.DeletedFlag:
			// The flag distinguishes a version ended by a deletion from one
			// ended by being superseded, which is the only difference between
			// the two once both are closed rows.
			row[i] = frame.Bool(wasDeleted)
		default:
			j := indexOfField(open, f.Name)
			if j < 0 {
				return nil, fmt.Errorf(
					"SCHEMA_MISMATCH: the table has no column %q to carry into its closed row",
					f.Name)
			}
			row[i] = open.Col(j).At(r)
		}
	}
	return row, nil
}

// asInstant renders the instant that ends a version in the column's own
// kind. A version superseded by an incoming row ends at that row's
// effectiveFrom, already a value of the column's kind; a version deleted by
// absence ends at the snapshot instant, which arrives as the text of a run
// parameter and, written as it came into a date column, became the zero
// date — the erased customer's last version read as closed on 0001-01-01.
func asInstant(v frame.Value, kind frame.Kind) (frame.Value, error) {
	if v.Null || v.Kind != frame.KindString || (kind != frame.KindDate && kind != frame.KindTimestamp) {
		return v, nil
	}
	for _, layout := range []string{"2006-01-02", time.RFC3339Nano, time.RFC3339, "2006-01-02T15:04:05", "2006-01-02 15:04:05"} {
		t, err := time.Parse(layout, v.S)
		if err != nil {
			continue
		}
		if kind == frame.KindDate {
			return frame.Date(t.UTC().Truncate(24 * time.Hour)), nil
		}
		return frame.Value{Kind: frame.KindTimestamp, T: t.UTC()}, nil
	}
	return frame.Value{}, fmt.Errorf("INVALID_INSTANT: %q is not a date or timestamp", v.S)
}

// rowKey renders a row's key columns as a signature. A null in any key column
// means the row participates in no match, under the same rule the join obeys.
func rowKey(f *frame.Frame, keys []string, r int) (string, bool) {
	sig := ""
	for _, k := range keys {
		j := indexOfField(f, k)
		if j < 0 {
			return "", false
		}
		v := f.Col(j).At(r)
		if v.Null {
			return "", false
		}
		s, ok := keySignature(v)
		if !ok {
			return "", false
		}
		sig += s + "|"
	}
	return sig, true
}
