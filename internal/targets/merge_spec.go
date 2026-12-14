package targets

import (
	"fmt"

	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"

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
