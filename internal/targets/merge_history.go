package targets

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/frame"
)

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
