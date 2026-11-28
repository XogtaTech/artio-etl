package snowflake

import (
	"strings"
	"time"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// changeRow is one row of a CHANGES result: the table's columns and the three
// metadata columns.
type changeRow struct {
	Action   string // INSERT or DELETE
	IsUpdate bool
	RowID    string
	Values   []frame.Value
}

// pairChanges turns the rows of one CHANGES result into changes.
//
// An update is a DELETE (the old row) and an INSERT (the new row), both with
// METADATA$ISUPDATE true and the same METADATA$ROW_ID; they become one Update
// with a Before and an After image, and with the old key in OldKey when the
// update changed the key. The result is ordered so that a key reused inside
// the window comes out right however the rows arrived: deletes first, then
// updates, then inserts. Rows are in no commit order and carry no
// transaction, so this is an order per key and nothing more.
//
// Two key-changing updates that exchange keys (A 1->2 and B 2->1) cannot both
// be a "delete the old key, write the new" in one pass, so such updates are
// split into a delete of the old row and an insert of the new one, which
// cdc.Collapse resolves correctly in the order given.
func pairChanges(rows []changeRow, sch *cdc.Schema, keyIdx []int, src cdc.Source) ([]cdc.Change, error) {
	type pair struct {
		del, ins *changeRow
	}
	pairs := map[string]*pair{}
	var pairOrder []string
	var deletes, inserts []cdc.Change

	keyOf := func(v []frame.Value) []frame.Value {
		k := make([]frame.Value, len(keyIdx))
		for i, ix := range keyIdx {
			k[i] = v[ix]
		}
		return k
	}
	for i := range rows {
		r := &rows[i]
		act := strings.ToUpper(r.Action)
		if act != "INSERT" && act != "DELETE" {
			return nil, cdc.Errorf(cdc.ErrProtocol, "%s: a change row with %s %q; it is INSERT or DELETE", sch.Table, colAction, r.Action)
		}
		if r.IsUpdate {
			p := pairs[r.RowID]
			if p == nil {
				p = &pair{}
				pairs[r.RowID] = p
				pairOrder = append(pairOrder, r.RowID)
			}
			slot := &p.ins
			if act == "DELETE" {
				slot = &p.del
			}
			if *slot != nil {
				return nil, cdc.Errorf(cdc.ErrProtocol, "%s: two %s rows of one update share %s", sch.Table, act, colRowID)
			}
			*slot = r
			continue
		}
		if act == "DELETE" {
			deletes = append(deletes, cdc.Change{Op: cdc.Delete, Schema: sch, Before: r.Values, Key: keyOf(r.Values), Source: src})
		} else {
			inserts = append(inserts, cdc.Change{Op: cdc.Insert, Schema: sch, After: r.Values, Key: keyOf(r.Values), Source: src})
		}
	}

	type upd struct {
		before, after []frame.Value
		oldSig        string
		newSig        string
		moved         bool
	}
	var updates []upd
	oldKeys, newKeys := map[string]int{}, map[string]int{}
	for _, id := range pairOrder {
		p := pairs[id]
		if p.del == nil || p.ins == nil {
			return nil, cdc.Errorf(cdc.ErrProtocol,
				"%s: an update arrived as a lone %s (every row with %s true has a DELETE and an INSERT sharing %s, and this one's partner is missing)",
				sch.Table, map[bool]string{true: "INSERT", false: "DELETE"}[p.del == nil], colIsUpdate, colRowID)
		}
		u := upd{before: p.del.Values, after: p.ins.Values}
		os, ook := cdc.KeySig(keyOf(u.before))
		ns, nok := cdc.KeySig(keyOf(u.after))
		u.oldSig, u.newSig = os, ns
		u.moved = !ook || !nok || os != ns
		if u.moved && ook && nok {
			oldKeys[os]++
			newKeys[ns]++
		}
		updates = append(updates, u)
	}
	var plain []cdc.Change
	for _, u := range updates {
		oldKey, newKey := keyOf(u.before), keyOf(u.after)
		switch {
		case !u.moved:
			plain = append(plain, cdc.Change{Op: cdc.Update, Schema: sch, Before: u.before, After: u.after, Key: newKey, Source: src})
		case newKeys[u.oldSig] > 0 || oldKeys[u.newSig] > 0:
			// Exchanges keys with another update: split.
			deletes = append(deletes, cdc.Change{Op: cdc.Delete, Schema: sch, Before: u.before, Key: oldKey, Source: src})
			inserts = append(inserts, cdc.Change{Op: cdc.Insert, Schema: sch, After: u.after, Key: newKey, Source: src})
		default:
			plain = append(plain, cdc.Change{Op: cdc.Update, Schema: sch, Before: u.before, After: u.after, Key: newKey, OldKey: oldKey, Source: src})
		}
	}
	out := make([]cdc.Change, 0, len(deletes)+len(plain)+len(inserts))
	out = append(out, deletes...)
	out = append(out, plain...)
	out = append(out, inserts...)
	return out, nil
}

// sourceAt is the Source every change of a poll carries: Snowflake reports no
// commit time per row, so it is the poll's `to`.
func sourceAt(table string, to time.Time) cdc.Source {
	return cdc.Source{Table: table, CommitTime: to.UTC(), Position: At(to)}
}
