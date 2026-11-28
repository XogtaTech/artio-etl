package changetable

import (
	"hash/fnv"
	"time"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// changeRow is one row of the change table as read: where it sits, what it
// did, when it committed, and the columns already converted to the schema's
// types. Before is the old image carried in the same row (beforePrefix), or nil.
type changeRow struct {
	Seq    Offset
	Tx     string
	Class  opClass
	Commit time.Time
	Values []frame.Value
	Before []frame.Value
}

// ringSize is how many finished transaction ids the assembler remembers to
// notice a transaction whose rows are not consecutive.
const ringSize = 4096

// assembler turns rows, which arrive ordered by (sequence, order column), into
// whole transactions.
//
// A transaction is the rows that share a txColumn value, or without a
// txColumn, a sequence value; rows that share a sequence value are always one
// unit because the offset is the sequence value and a batch boundary inside
// them would let a restart skip the rest. An update written as two rows
// (beforeRow) becomes one Change.
type assembler struct {
	table  string
	schema *cdc.Schema
	hasTx  bool

	have    bool
	seq     Offset
	tx      string
	commit  time.Time
	changes []cdc.Change
	before  []frame.Value // a held update-before image
	held    bool

	ring []string
	seen map[string]struct{}
}

func newAssembler(table string, schema *cdc.Schema, hasTx bool) *assembler {
	return &assembler{table: table, schema: schema, hasTx: hasTx, seen: map[string]struct{}{}}
}

func (a *assembler) remember(tx string) {
	if !a.hasTx {
		return
	}
	if len(a.ring) >= ringSize {
		delete(a.seen, a.ring[0])
		a.ring = a.ring[1:]
	}
	a.ring = append(a.ring, tx)
	a.seen[tx] = struct{}{}
}

// add takes the next row and returns the transaction it closed, when it
// started a new one.
func (a *assembler) add(r changeRow) (*cdc.Tx, error) {
	var done *cdc.Tx
	if a.have && !(r.Seq.Compare(a.seq) == 0 || (a.hasTx && r.Tx == a.tx)) {
		var err error
		if done, err = a.finish(); err != nil {
			return nil, err
		}
	}
	if !a.have {
		if a.hasTx {
			if _, again := a.seen[r.Tx]; again {
				return nil, cdc.Errorf(cdc.ErrProtocol,
					"%s: the rows of transaction %q are not consecutive in sequence order (another transaction's rows lie between them). "+
						"The sequence column must be assigned in commit order; see the trigger templates in docs/CDC.md", a.table, r.Tx)
			}
		}
		a.have, a.tx, a.commit = true, r.Tx, r.Commit
	}
	a.seq = r.Seq
	if r.Commit.After(a.commit) {
		a.commit = r.Commit
	}
	if a.held && r.Class != classUpdate {
		return nil, a.orphan()
	}
	switch r.Class {
	case classInsert:
		a.push(cdc.Change{Op: cdc.Insert, After: r.Values})
	case classDelete:
		a.push(cdc.Change{Op: cdc.Delete, Before: r.Values})
	case classBefore:
		a.before, a.held = r.Values, true
	case classUpdate:
		c := cdc.Change{Op: cdc.Update, After: r.Values, Before: r.Before}
		if a.held {
			c.Before, a.before, a.held = a.before, nil, false
		}
		a.push(c)
	default:
		return nil, cdc.Errorf(cdc.ErrProtocol, "%s: a change row of no known class at %s", a.table, r.Seq)
	}
	return done, nil
}

func (a *assembler) orphan() error {
	return cdc.Errorf(cdc.ErrProtocol, "%s: an update's old image at %s is not followed by its new image", a.table, a.seq)
}

// flush returns the transaction in progress: call it when the query's rows are
// exhausted. The rows of a transaction become visible together, so the last
// one in a result is complete.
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
	if a.held {
		return nil, a.orphan()
	}
	id := fnv.New32a()
	if a.hasTx {
		_, _ = id.Write([]byte(a.tx))
	} else {
		_, _ = id.Write([]byte(a.seq.Payload()))
	}
	tx := &cdc.Tx{ID: id.Sum32(), CommitTime: a.commit, End: a.seq, Changes: a.changes}
	for i := range tx.Changes {
		tx.Changes[i].Source.TxID = tx.ID
		tx.Changes[i].Source.CommitTime = a.commit
		tx.Changes[i].Source.Position = a.seq
	}
	a.remember(a.tx)
	a.have, a.changes, a.commit, a.tx = false, nil, time.Time{}, ""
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
