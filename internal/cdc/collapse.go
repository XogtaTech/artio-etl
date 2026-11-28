package cdc

import (
	"github.com/xogtatech/artio-etl/internal/frame"
)

// Final is the state a key ends a batch in.
type Final struct {
	// Op is Insert for a row the batch created and Update for one it changed
	// that existed before it (a key deleted and inserted again in a batch is an
	// update), both of which leave the row in the table, and Delete for one
	// that does not.
	Op Op
	// Row is the full row for a live key, and for a deleted one the old row as
	// far as the replica identity gave it.
	Row    []frame.Value
	Key    []frame.Value
	Source Source
	// Schema is the shape Row is aligned to.
	Schema *Schema
}

// Collapsed is a batch reduced to what it leaves behind.
type Collapsed struct {
	// Truncated says a truncate occurred: the table was emptied before the
	// finals below were applied.
	Truncated bool
	// Finals are in order of each key's last change, so the result is the
	// batch's own order with every superseded change removed.
	Finals []Final
	// In is how many changes went in.
	In int
}

// Collapse reduces a batch to the final state of each key: last write wins, a
// delete that is last stays a delete, and an update that moved a row to a new
// key is the old key's delete and the new key's insert.
//
// This is what Debezium consumers and Spark's merge-into over a change feed do
// with a window of changes, and the merge needs it: two rows with one key in
// one batch make a merge ambiguous in either encoding.
//
// A change whose key has a null in it cannot be matched to anything and is an
// error rather than a guess.
func Collapse(changes []Change) (*Collapsed, error) {
	out := &Collapsed{In: len(changes)}
	at := map[string]int{} // key -> index into order
	var order []Final
	var live []bool
	put := func(sig string, f Final) {
		if i, ok := at[sig]; ok {
			// Moved to the end: ordering by last change keeps the output
			// stable and the superseded entry out of it.
			live[i] = false
			switch prev := order[i].Op; {
			case prev == Insert && f.Op == Update:
				f.Op = Insert // still created by this batch
			case prev == Delete && (f.Op == Insert || f.Op == Update):
				f.Op = Update // the key existed before the batch
			}
		}
		at[sig] = len(order)
		order = append(order, f)
		live = append(live, true)
	}
	for _, c := range changes {
		switch c.Op {
		case Truncate:
			out.Truncated = true
			at = map[string]int{}
			order, live = order[:0], live[:0]
			continue
		case Insert, Update:
			if c.Op == Update && len(c.OldKey) > 0 {
				osig, ok := KeySig(c.OldKey)
				if !ok {
					return nil, Errorf(ErrNullKey, "an update of %s carries a null in its old key", c.Source.Table)
				}
				put(osig, Final{Op: Delete, Row: c.Before, Key: c.OldKey, Source: c.Source, Schema: c.Schema})
			}
			sig, ok := KeySig(c.Key)
			if !ok {
				return nil, Errorf(ErrNullKey, "a %s of %s carries a null key", c.Op, c.Source.Table)
			}
			put(sig, Final{Op: c.Op, Row: c.After, Key: c.Key, Source: c.Source, Schema: c.Schema})
		case Delete:
			sig, ok := KeySig(c.Key)
			if !ok {
				return nil, Errorf(ErrNullKey, "a delete of %s carries a null key", c.Source.Table)
			}
			put(sig, Final{Op: Delete, Row: c.Before, Key: c.Key, Source: c.Source, Schema: c.Schema})
		}
	}
	for i, f := range order {
		if live[i] {
			out.Finals = append(out.Finals, f)
		}
	}
	return out, nil
}
