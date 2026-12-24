package databricks

import (
	"fmt"
	"time"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/memory"
)

// _change_type values of Delta's change data feed.
const (
	typeInsert   = "insert"
	typeDelete   = "delete"
	typePreimage = "update_preimage"
	typePostimg  = "update_postimage"
)

// changeRow is one row of table_changes() as read: the table's columns already
// converted to the schema's types, and the three metadata columns.
type changeRow struct {
	Type    string
	Version int64
	Commit  time.Time
	Values  []frame.Value
}

// assembler turns the rows of one query, which arrive ordered by
// _commit_version, into whole transactions. Every row of one _commit_version is
// one Delta commit, which is one transaction, so it is complete when the version
// changes (and when the query's rows run out, because the query's upper bound is
// a version already committed).
//
// Inside a commit the feed gives no order: rows come in whatever order the
// files were read. The commit is therefore emitted deletes first, then updates,
// then inserts, which leaves a key that one commit both removed and wrote (a
// replaced row) existing, and a key that one commit moved (old key deleted, new
// key written) correct. Updates are paired from their images by key.
type assembler struct {
	table  string
	schema *cdc.Schema

	cur    int64
	have   bool
	commit time.Time
	rows   []changeRow
	// held is what rows retain. The images of an update are paired by key over
	// the whole commit, so a commit is held whole and one that does not fit is
	// refused.
	held int64
	mem  cdc.Memory
}

func newAssembler(table string, schema *cdc.Schema) *assembler {
	return &assembler{table: table, schema: schema}
}

// add takes the next row. It returns the transaction the row closed, when it
// started a new one.
func (a *assembler) add(r changeRow) (*cdc.Tx, error) {
	var done *cdc.Tx
	if a.have && r.Version != a.cur {
		var err error
		if done, err = a.finish(); err != nil {
			return nil, err
		}
	}
	if !a.have {
		a.cur, a.have, a.commit = r.Version, true, r.Commit
	}
	switch r.Type {
	case typeInsert, typeDelete, typePreimage, typePostimg:
	default:
		return nil, cdc.Errorf(cdc.ErrProtocol, "%s: a change row with _change_type %q, which is not insert, update_preimage, update_postimage or delete", a.table, r.Type)
	}
	a.rows = append(a.rows, r)
	if a.mem.Batch > 0 {
		a.held += memory.SizeOfRow(r.Values)
		if err := a.mem.Hold(fmt.Sprintf("version %d of %s", r.Version, a.table), a.held, "A Delta commit is read whole: raise --memory, or write smaller commits"); err != nil {
			return nil, err
		}
	}
	return done, nil
}

// flush returns the transaction in progress.
func (a *assembler) flush() (*cdc.Tx, error) {
	if !a.have {
		return nil, nil
	}
	return a.finish()
}

func (a *assembler) keyOf(row []frame.Value) []frame.Value {
	key := make([]frame.Value, 0, len(a.schema.Key))
	for _, k := range a.schema.Key {
		if i := a.schema.FieldIndex(k); i >= 0 {
			key = append(key, row[i])
		}
	}
	return key
}

func (a *assembler) sig(row []frame.Value) (string, error) {
	s, ok := cdc.KeySig(a.keyOf(row))
	if !ok {
		return "", cdc.Errorf(cdc.ErrNullKey, "%s: a change at version %d has a null in a key column, so it cannot be matched to a row", a.table, a.cur)
	}
	return s, nil
}

func (a *assembler) finish() (*cdc.Tx, error) {
	var deletes, updates, inserts []cdc.Change
	var pres, posts []changeRow
	for _, r := range a.rows {
		switch r.Type {
		case typeInsert:
			if _, err := a.sig(r.Values); err != nil {
				return nil, err
			}
			inserts = append(inserts, a.change(cdc.Insert, nil, r.Values))
		case typeDelete:
			if _, err := a.sig(r.Values); err != nil {
				return nil, err
			}
			deletes = append(deletes, a.change(cdc.Delete, r.Values, nil))
		case typePreimage:
			pres = append(pres, r)
		case typePostimg:
			posts = append(posts, r)
		}
	}

	// Pair images by key, first come first paired when a commit changed one key
	// in several rows.
	queue := map[string][]int{} // key -> indexes into pres, in order
	for i, p := range pres {
		s, err := a.sig(p.Values)
		if err != nil {
			return nil, err
		}
		queue[s] = append(queue[s], i)
	}
	used := make([]bool, len(pres))
	var lonePosts []changeRow
	for _, p := range posts {
		s, err := a.sig(p.Values)
		if err != nil {
			return nil, err
		}
		if q := queue[s]; len(q) > 0 {
			i := q[0]
			queue[s] = q[1:]
			used[i] = true
			updates = append(updates, a.change(cdc.Update, pres[i].Values, p.Values))
			continue
		}
		lonePosts = append(lonePosts, p)
	}
	var lonePres []changeRow
	for i, p := range pres {
		if !used[i] {
			lonePres = append(lonePres, p)
		}
	}
	switch {
	case len(lonePres) == 1 && len(lonePosts) == 1:
		// One row moved to another key: the only unmatched pair in the commit is
		// that row's two images.
		c := a.change(cdc.Update, lonePres[0].Values, lonePosts[0].Values)
		c.OldKey = a.keyOf(lonePres[0].Values)
		updates = append(updates, c)
	default:
		// Several moved at once cannot be told apart. The old keys are deleted
		// and the new rows written, which is the same final state.
		for _, p := range lonePres {
			deletes = append(deletes, a.change(cdc.Delete, p.Values, nil))
		}
		for _, p := range lonePosts {
			updates = append(updates, a.change(cdc.Update, nil, p.Values))
		}
	}

	end := Version(a.cur)
	tx := &cdc.Tx{
		ID:         uint32(a.cur), // #nosec G115 -- a.cur is a Delta table version, truncated to the 32-bit Tx.ID, which nothing orders, groups or deduplicates by (it is informational); the full value is kept in End (Version(a.cur))
		CommitTime: a.commit,
		End:        end,
		Changes:    make([]cdc.Change, 0, len(deletes)+len(updates)+len(inserts)),
	}
	tx.Changes = append(tx.Changes, deletes...)
	tx.Changes = append(tx.Changes, updates...)
	tx.Changes = append(tx.Changes, inserts...)
	for i := range tx.Changes {
		tx.Changes[i].Source.TxID = tx.ID
		tx.Changes[i].Source.CommitTime = a.commit
		tx.Changes[i].Source.Position = end
	}
	a.have, a.rows, a.held, a.commit = false, nil, 0, time.Time{}
	return tx, nil
}

func (a *assembler) change(op cdc.Op, before, after []frame.Value) cdc.Change {
	c := cdc.Change{Op: op, Schema: a.schema, Before: before, After: after}
	c.Source.Table = a.table
	if op == cdc.Delete {
		c.Key = a.keyOf(before)
	} else {
		c.Key = a.keyOf(after)
	}
	return c
}
