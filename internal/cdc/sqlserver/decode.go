package sqlserver

import (
	"bytes"
	"encoding/binary"
	"time"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// __$operation values in a change table read with 'all update old'.
const (
	opDelete       = 1
	opInsert       = 2
	opUpdateBefore = 3
	opUpdateAfter  = 4
)

// changeRow is one row of cdc.fn_cdc_get_all_changes_<instance> as read: the
// ordering columns, the operation, the commit time and the captured columns
// already converted to the schema's types.
type changeRow struct {
	LSN    LSN
	SeqVal [10]byte
	Op     int
	Commit time.Time
	Values []frame.Value
}

// assembler turns the rows of one query, which arrive ordered by
// (__$start_lsn, __$seqval, __$operation), into whole transactions.
//
// Every row with one __$start_lsn belongs to one transaction: the commit LSN
// is the transaction's identity, so a transaction is complete when the LSN
// changes and a batch built from whole transactions never splits one. Within
// it __$seqval orders the statements, and an update is two rows, the old
// image (3) and the new (4), which become one Change.
type assembler struct {
	table  string
	schema *cdc.Schema

	cur     LSN
	have    bool
	commit  time.Time
	changes []cdc.Change
	before  *changeRow
}

func newAssembler(table string, schema *cdc.Schema) *assembler {
	return &assembler{table: table, schema: schema}
}

// add takes the next row. It returns the transaction the row closed, when it
// started a new one, and an error for a row sequence SQL Server should never
// produce.
func (a *assembler) add(r changeRow) (*cdc.Tx, error) {
	var done *cdc.Tx
	if a.have && r.LSN != a.cur {
		var err error
		if done, err = a.finish(); err != nil {
			return nil, err
		}
	}
	if !a.have {
		a.cur, a.have, a.commit = r.LSN, true, r.Commit
	}
	switch r.Op {
	case opInsert:
		if a.before != nil {
			return nil, a.orphan()
		}
		a.push(cdc.Change{Op: cdc.Insert, After: r.Values})
	case opDelete:
		if a.before != nil {
			return nil, a.orphan()
		}
		a.push(cdc.Change{Op: cdc.Delete, Before: r.Values})
	case opUpdateBefore:
		if a.before != nil {
			return nil, a.orphan()
		}
		rr := r
		a.before = &rr
	case opUpdateAfter:
		c := cdc.Change{Op: cdc.Update, After: r.Values}
		if a.before != nil {
			c.Before = a.before.Values
			a.before = nil
		}
		a.push(c)
	default:
		return nil, cdc.Errorf(cdc.ErrProtocol, "%s: a change row with __$operation %d, which is not one of 1 to 4", a.table, r.Op)
	}
	return done, nil
}

func (a *assembler) orphan() error {
	return cdc.Errorf(cdc.ErrProtocol, "%s: an update's old image at %s is not followed by its new image", a.table, a.cur)
}

// flush returns the transaction in progress: call it when the query's rows are
// exhausted, which is a transaction boundary because the query's upper bound
// is a position the capture job has fully processed.
func (a *assembler) flush() (*cdc.Tx, error) {
	if !a.have {
		return nil, nil
	}
	return a.finish()
}

func (a *assembler) push(c cdc.Change) {
	c.Schema = a.schema
	c.Source.Table = a.table
	switch c.Op {
	case cdc.Insert, cdc.Update:
		c.Key = keyOf(a.schema, c.After)
		if c.Op == cdc.Update && c.Before != nil {
			if old := keyOf(a.schema, c.Before); !sameKey(old, c.Key) {
				c.OldKey = old
			}
		}
	case cdc.Delete:
		c.Key = keyOf(a.schema, c.Before)
	}
	a.changes = append(a.changes, c)
}

func (a *assembler) finish() (*cdc.Tx, error) {
	if a.before != nil {
		return nil, a.orphan()
	}
	end := a.cur
	tx := &cdc.Tx{
		ID:         binary.BigEndian.Uint32(end[4:8]),
		CommitTime: a.commit,
		End:        end,
		Changes:    a.changes,
	}
	for i := range tx.Changes {
		tx.Changes[i].Source.TxID = tx.ID
		tx.Changes[i].Source.CommitTime = a.commit
		tx.Changes[i].Source.Position = end
	}
	a.have, a.changes, a.commit = false, nil, time.Time{}
	return tx, nil
}

func keyOf(s *cdc.Schema, row []frame.Value) []frame.Value {
	key := make([]frame.Value, 0, len(s.Key))
	for _, k := range s.Key {
		if i := s.FieldIndex(k); i >= 0 {
			key = append(key, row[i])
		}
	}
	return key
}

func sameKey(a, b []frame.Value) bool {
	x, ok1 := cdc.KeySig(a)
	y, ok2 := cdc.KeySig(b)
	return ok1 == ok2 && x == y
}

// lessRow orders rows the way the query does, for tests and for a check that
// the server's order is the one assumed.
func lessRow(a, b changeRow) bool {
	if c := bytes.Compare(a.LSN[:], b.LSN[:]); c != 0 {
		return c < 0
	}
	if c := bytes.Compare(a.SeqVal[:], b.SeqVal[:]); c != 0 {
		return c < 0
	}
	return a.Op < b.Op
}
