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
	c := newCollapser()
	for i := range changes {
		if err := c.add(&changes[i]); err != nil {
			return nil, err
		}
	}
	return c.done(), nil
}

// collapser is Collapse a change at a time.
type collapser struct {
	truncated bool
	in        int
	at        map[string]int // key -> index into order
	order     []Final
	live      []bool
	dead      int
}

func newCollapser() *collapser { return &collapser{at: map[string]int{}} }

func (c *collapser) add(ch *Change) error {
	c.in++
	switch ch.Op {
	case Truncate:
		c.truncated = true
		c.at = map[string]int{}
		c.order, c.live, c.dead = c.order[:0], c.live[:0], 0
	case Insert, Update:
		if ch.Op == Update && len(ch.OldKey) > 0 {
			osig, ok := KeySig(ch.OldKey)
			if !ok {
				return Errorf(ErrNullKey, "an update of %s carries a null in its old key", ch.Source.Table)
			}
			c.put(osig, Final{Op: Delete, Row: ch.Before, Key: ch.OldKey, Source: ch.Source, Schema: ch.Schema})
		}
		sig, ok := KeySig(ch.Key)
		if !ok {
			return Errorf(ErrNullKey, "a %s of %s carries a null key", ch.Op, ch.Source.Table)
		}
		c.put(sig, Final{Op: ch.Op, Row: ch.After, Key: ch.Key, Source: ch.Source, Schema: ch.Schema})
	case Delete:
		sig, ok := KeySig(ch.Key)
		if !ok {
			return Errorf(ErrNullKey, "a delete of %s carries a null key", ch.Source.Table)
		}
		c.put(sig, Final{Op: Delete, Row: ch.Before, Key: ch.Key, Source: ch.Source, Schema: ch.Schema})
	}
	return nil
}

func (c *collapser) put(sig string, f Final) {
	if i, ok := c.at[sig]; ok {
		// Moved to the end: ordering by last change keeps the output
		// stable and the superseded entry out of it.
		c.live[i] = false
		c.dead++
		switch prev := c.order[i].Op; {
		case prev == Insert && f.Op == Update:
			f.Op = Insert // still created by this batch
		case prev == Delete && (f.Op == Insert || f.Op == Update):
			f.Op = Update // the key existed before the batch
		}
		c.order[i] = Final{} // its row is let go of
	}
	c.at[sig] = len(c.order)
	c.order = append(c.order, f)
	c.live = append(c.live, true)
}

func (c *collapser) done() *Collapsed {
	out := &Collapsed{Truncated: c.truncated, In: c.in, Finals: make([]Final, 0, len(c.order)-c.dead)}
	for i, f := range c.order {
		if c.live[i] {
			out.Finals = append(out.Finals, f)
		}
	}
	return out
}
