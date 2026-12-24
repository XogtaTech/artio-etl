package mongo

import (
	"strconv"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// decoder turns change-stream events into committed transactions of changes to
// one collection. It does no I/O, which is what lets it be tested on recorded
// events.
//
// Transactions: the events of a multi-document transaction are emitted by the
// server together, at the transaction's commit, in order, all carrying the
// transaction's lsid and txnNumber (and its commit cluster time). The decoder
// holds them as one group until an event that is not part of it arrives or the
// stream goes idle, then hands them over as one cdc.Tx, so a batch is never cut
// inside a transaction. An event outside a transaction is a transaction of one.
type decoder struct {
	table  string // db.collection
	proj   *projector
	schema *cdc.Schema
	// images says the stream asked for before-images, so a delete or update
	// without one is a fault rather than a limitation.
	images bool
	// needBefore is true when a key other than _id is merged on: a delete
	// carries only the document key, so the old row is the only source of it.
	needBefore bool

	pend *group
	// mem is what a transaction may hold in memory.
	mem cdc.Memory
}

type group struct {
	id     string // lsid + txnNumber
	buf    cdc.TxBuffer
	end    Pos
	commit time.Time
	txn    uint32
}

func newDecoder(table string, proj *projector, schema *cdc.Schema, images, needBefore bool) *decoder {
	return &decoder{table: table, proj: proj, schema: schema, images: images, needBefore: needBefore}
}

// feed takes one event. It returns the transactions it completes, which may be
// the pending group closed by this event, and this event itself when it is not
// in a transaction. A typed error stops the stream: a dropped collection, an
// invalidation, a value the declared type cannot hold. The transactions
// returned beside an error are complete and valid.
func (d *decoder) feed(ev bson.Raw) ([]cdc.Tx, error) {
	op, _ := ev.Lookup("operationType").StringValueOK()
	switch op {
	case "insert", "update", "replace", "delete":
	case "drop", "dropDatabase":
		return d.closeThen(cdc.Errorf(cdc.ErrCollectionDropped,
			"%s was dropped (%s event); the stream stops rather than carry on over a collection that is gone. Recreate it and start again with a snapshot", d.table, op))
	case "rename":
		return d.closeThen(cdc.Errorf(cdc.ErrStreamInvalidated,
			"%s was renamed; the change stream is invalidated and cannot be resumed past it", d.table))
	case "invalidate":
		return d.closeThen(cdc.Errorf(cdc.ErrStreamInvalidated,
			"the change stream on %s was invalidated (the collection was dropped or renamed)", d.table))
	default:
		return nil, nil // an event kind this driver does not deliver
	}

	tok, ok := ev.Lookup("_id").DocumentOK()
	if !ok {
		return nil, cdc.Errorf(cdc.ErrProtocol, "a change event has no resume token")
	}
	pos, err := FromToken(tok)
	if err != nil {
		return nil, err
	}
	commit := time.Unix(int64(pos.T), 0).UTC()
	if w, ok := ev.Lookup("wallTime").TimeOK(); ok {
		commit = w.UTC()
	}
	gid, txn := "", uint32(0)
	if n, ok := ev.Lookup("txnNumber").AsInt64OK(); ok {
		// A session reuses its lsid for later transactions with later
		// txnNumbers, so the pair identifies a transaction; the cluster time
		// is added so a retried commit under one number cannot merge two.
		gid = string(ev.Lookup("lsid").Value) + "/" + strconv.FormatInt(n, 10) + "/" + strconv.FormatUint(uint64(pos.T), 10)
		txn = uint32(n) // #nosec G115 -- txnNumber truncated to the 32-bit Tx.ID, which nothing orders, groups or deduplicates by (it is informational); the full value is kept in gid, which groups the transaction's events
	}

	var out []cdc.Tx
	if d.pend != nil && d.pend.id != gid {
		tx, err := d.take()
		if err != nil {
			return nil, err
		}
		out = append(out, tx)
	}
	chg, keep, err := d.change(op, ev)
	if err != nil {
		d.pend = nil // a transaction with a bad event is not delivered in part
		if gid != "" && len(out) == 0 {
			return nil, err
		}
		return out, err
	}
	if gid == "" {
		if keep {
			chg.Source.Position = pos
			out = append(out, cdc.Tx{ID: txn, CommitTime: commit, End: pos, Changes: []cdc.Change{chg}})
		}
		return out, nil
	}
	if d.pend == nil {
		d.pend = &group{id: gid, commit: commit, txn: txn, buf: cdc.NewTxBuffer(d.mem)}
	}
	d.pend.end = pos
	if keep {
		if err := d.pend.buf.Add(chg); err != nil {
			d.pend = nil
			return out, err
		}
	}
	return out, nil
}

func (d *decoder) closeThen(err error) ([]cdc.Tx, error) {
	out, ferr := d.flush()
	if ferr != nil {
		return nil, ferr
	}
	return out, err
}

// flush closes the pending group: the stream has gone quiet, so it is whole.
func (d *decoder) flush() ([]cdc.Tx, error) {
	if d.pend == nil {
		return nil, nil
	}
	tx, err := d.take()
	if err != nil || tx.Len() == 0 {
		return nil, err
	}
	return []cdc.Tx{tx}, nil
}

// pending says a transaction is being held.
func (d *decoder) pending() bool { return d.pend != nil }

func (d *decoder) take() (cdc.Tx, error) {
	g := d.pend
	d.pend = nil
	return g.buf.Tx(g.txn, g.commit, g.end)
}

// change reads one event. keep is false for an event that carries nothing to
// merge: an update whose document was deleted before the lookup, which the
// delete that follows in the stream makes final.
func (d *decoder) change(op string, ev bson.Raw) (c cdc.Change, keep bool, err error) {
	c = cdc.Change{Schema: d.schema, Source: cdc.Source{Table: d.table}}
	if n, ok := ev.Lookup("txnNumber").AsInt64OK(); ok {
		c.Source.TxID = uint32(n) // #nosec G115 -- txnNumber truncated to the 32-bit Tx.ID, which nothing orders, groups or deduplicates by (it is informational); the full value is kept in the change's Position offset
	}
	key, _ := ev.Lookup("documentKey").DocumentOK()
	var before bson.Raw
	if b, ok := ev.Lookup("fullDocumentBeforeChange").DocumentOK(); ok {
		before = b
	}
	switch op {
	case "insert", "update", "replace":
		doc, ok := ev.Lookup("fullDocument").DocumentOK()
		if !ok {
			if op == "insert" {
				return c, false, cdc.Errorf(cdc.ErrProtocol, "an insert event has no fullDocument")
			}
			return c, false, nil
		}
		row, err := d.proj.row(doc, nil)
		if err != nil {
			return c, false, err
		}
		c.Op = cdc.Update
		if op == "insert" {
			c.Op = cdc.Insert
		} else if before == nil && d.needBefore {
			return c, false, d.missingBefore("an update")
		}
		c.After = row
		c.Key = d.keyOf(row)
		if before != nil && c.Op == cdc.Update {
			brow, err := d.proj.row(before, nil)
			if err != nil {
				return c, false, err
			}
			old := d.keyOf(brow)
			if a, _ := cdc.KeySig(old); a != "" {
				if b, _ := cdc.KeySig(c.Key); a != b {
					c.OldKey, c.Before = old, brow
				}
			}
		}
	case "delete":
		c.Op = cdc.Delete
		src := key
		if before != nil {
			src = before
		} else if d.needBefore {
			return c, false, d.missingBefore("a delete")
		}
		row, err := d.proj.row(src, nil)
		if err != nil {
			return c, false, err
		}
		c.Before = row
		c.Key = d.keyOf(row)
	}
	return c, true, nil
}

func (d *decoder) keyOf(row []frame.Value) []frame.Value {
	out := make([]frame.Value, len(d.proj.keyIdx))
	for i, j := range d.proj.keyIdx {
		out[i] = row[j]
	}
	return out
}

func (d *decoder) missingBefore(what string) error {
	return cdc.Errorf(cdc.ErrBeforeImageMissing,
		"%s in %s arrived without its before-image, which the merge key %v needs (the event carries only _id); "+
			"the image was not retained: enable changeStreamPreAndPostImages on the collection and keep expireAfterSeconds above the lag", what, d.table, d.schema.Key)
}
