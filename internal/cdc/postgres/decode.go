package postgres

import (
	"fmt"
	"strings"

	"github.com/jackc/pglogrepl"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// relation is one table's shape as a Relation message described it.
type relation struct {
	id     uint32
	schema *cdc.Schema
	// cols are the message's columns in tuple order; at[i] is the position of
	// column i in schema.Fields, or -1 for a column the schema does not carry.
	cols []*pglogrepl.RelationMessageColumn
	ours bool
}

// decoder turns the pgoutput messages of one replication session into
// committed transactions of changes to one table. It does no I/O: bytes in,
// transactions out, which is what lets it be tested on recorded sessions.
type decoder struct {
	table    string // schema.table
	declared map[string]string
	// needKeys are the source columns the target's merge keys come from.
	needKeys []string

	rels map[uint32]*relation
	// schema is the table's current shape, kept across sessions: a Relation
	// message arriving after a reconnect is compared with it, so a change made
	// while the stream was down is seen as the change it is.
	schema *cdc.Schema
	// known says schema was read from the database or an earlier session.
	known bool

	tx *txState
}

type txState struct {
	xid     uint32
	changes []cdc.Change
}

func newDecoder(table string, declared map[string]string, keys []string) *decoder {
	return &decoder{table: table, declared: declared, needKeys: keys, rels: map[uint32]*relation{}}
}

// Committed is a finished transaction that touched the table.
type committed struct {
	tx     cdc.Tx
	schema *cdc.Schema
}

// handle decodes one pgoutput message. It returns a transaction when the
// message was the commit of one that changed the table.
func (d *decoder) handle(data []byte) (*committed, error) {
	msg, err := pglogrepl.Parse(data)
	if err != nil {
		return nil, cdc.Errorf(cdc.ErrProtocol, "cannot read a pgoutput message: %v", err)
	}
	switch m := msg.(type) {
	case *pglogrepl.RelationMessage:
		return nil, d.relation(m)
	case *pglogrepl.BeginMessage:
		d.tx = &txState{xid: m.Xid}
	case *pglogrepl.InsertMessage:
		return nil, d.insert(m)
	case *pglogrepl.UpdateMessage:
		return nil, d.update(m)
	case *pglogrepl.DeleteMessage:
		return nil, d.delete(m)
	case *pglogrepl.TruncateMessage:
		return nil, d.truncate(m)
	case *pglogrepl.CommitMessage:
		tx := d.tx
		d.tx = nil
		if tx == nil || len(tx.changes) == 0 {
			return nil, nil
		}
		end := LSN(m.TransactionEndLSN)
		for i := range tx.changes {
			tx.changes[i].Source.CommitTime = m.CommitTime
			tx.changes[i].Source.Position = end
		}
		return &committed{
			tx:     cdc.Tx{ID: tx.xid, CommitTime: m.CommitTime, End: end, Changes: tx.changes},
			schema: d.schema,
		}, nil
	case *pglogrepl.TypeMessage, *pglogrepl.OriginMessage, *pglogrepl.LogicalDecodingMessage:
		// Nothing a row depends on.
	}
	return nil, nil
}

// relation records a table's shape, and decides what a change of shape means.
func (d *decoder) relation(m *pglogrepl.RelationMessage) error {
	name := m.Namespace + "." + m.RelationName
	rel := &relation{id: m.RelationID, cols: m.Columns, ours: name == d.table}
	d.rels[m.RelationID] = rel
	if !rel.ours {
		return nil
	}

	var fields []frame.Field
	var flagged []string
	types := map[string]string{}
	for _, c := range m.Columns {
		f := fieldFor(c.Name, c.DataType, c.TypeModifier, d.declared[c.Name])
		fields = append(fields, f)
		types[c.Name] = typeKey(c.DataType, c.TypeModifier)
		if c.Flags&1 != 0 {
			flagged = append(flagged, c.Name)
		}
	}
	identity := flagged
	// What identifies a row for collapsing and for the target is the columns
	// the target merges on, which the replica identity has to carry (checked
	// below); the table's own key is the fallback for a reader with none.
	key := flagged
	if len(d.needKeys) > 0 {
		key = d.needKeys
	}
	ident := "default"
	switch m.ReplicaIdentity {
	case 'f':
		ident = "full"
		identity = names(fields)
	case 'i':
		ident = "index"
	case 'n':
		ident = "nothing"
		identity = nil
	}
	next := &cdc.Schema{Table: d.table, Fields: fields, Types: types, Key: key, Identity: ident, IdentityColumns: identity}

	prev := d.schema
	if prev == nil {
		next.Version = 1
	} else {
		var err error
		if next, err = d.evolve(prev, m, next); err != nil {
			return err
		}
	}
	// What the target's merge needs from an old row has to be there.
	if err := d.checkKeys(next); err != nil {
		return err
	}
	d.schema = next
	rel.schema = next
	return nil
}

// evolve compares the table's new shape with its last one.
//
// A column added at the end carries through as a new schema version; the
// target adds a nullable column. A column dropped that nothing needs is a
// version too, its later values simply absent. A column whose type changed, a
// dropped key column and a replica identity that no longer gives the target's
// keys are errors: carrying them would write something the target cannot hold,
// or key a delete on nothing.
func (d *decoder) evolve(prev *cdc.Schema, m *pglogrepl.RelationMessage, next *cdc.Schema) (*cdc.Schema, error) {
	old := map[string]frame.Field{}
	for _, f := range prev.Fields {
		old[f.Name] = f
	}
	now := map[string]frame.Field{}
	for _, f := range next.Fields {
		now[f.Name] = f
	}
	changed := len(prev.Fields) != len(next.Fields)
	for _, c := range m.Columns {
		o, existed := old[c.Name]
		if !existed {
			changed = true
			continue
		}
		n := now[c.Name]
		if o.Kind != n.Kind || o.Precision() != n.Precision() || o.Scale() != n.Scale() || (prev.Types[c.Name] != "" && prev.Types[c.Name] != next.Types[c.Name]) {
			return nil, cdc.Errorf(cdc.ErrTypeChanged,
				"column %q of %s changed type from %s to %s; the stream stops here rather than write values the target's column cannot hold. "+
					"Migrate the target column, then restart with a snapshot", c.Name, d.table, typeLabel(prev, c.Name, o), typeLabel(next, c.Name, n))
		}
	}
	for _, f := range prev.Fields {
		if _, kept := now[f.Name]; !kept {
			changed = true
			for _, k := range prev.Key {
				if k == f.Name {
					return nil, cdc.Errorf(cdc.ErrKeyDropped, "key column %q of %s was dropped; a merge keyed on it can no longer match rows", k, d.table)
				}
			}
			for _, k := range d.needKeys {
				if k == f.Name {
					return nil, cdc.Errorf(cdc.ErrKeyDropped, "column %q of %s was dropped and the target is merged on it", k, d.table)
				}
			}
		}
	}
	if !changed && sameStrings(prev.Key, next.Key) && prev.Identity == next.Identity {
		return prev, nil
	}
	next.Version = prev.Version + 1
	return next, nil
}

// checkKeys refuses a table whose replica identity cannot give the target's
// merge keys on an update or a delete.
func (d *decoder) checkKeys(s *cdc.Schema) error {
	return CheckIdentity(s, d.needKeys)
}

// CheckIdentity is the startup rule, applied to a schema read from the catalog
// and again to every Relation message: an update or a delete must carry the
// columns the target merges on, or the target would apply a delete to a key it
// was never told.
func CheckIdentity(s *cdc.Schema, need []string) error {
	for _, k := range need {
		if s.FieldIndex(k) < 0 {
			return cdc.Errorf(cdc.ErrColumnNotFound, "the target is merged on %q, which is not a column of %s", k, s.Table)
		}
	}
	if s.Identity == "nothing" {
		return cdc.Errorf(cdc.ErrReplicaIdentity,
			"%s has REPLICA IDENTITY NOTHING, so its updates and deletes say which row they are about nowhere. "+
				"Give it a primary key, or run: ALTER TABLE %s REPLICA IDENTITY FULL", s.Table, s.Table)
	}
	if s.Identity == "full" {
		return nil
	}
	have := map[string]bool{}
	for _, c := range s.IdentityColumns {
		have[c] = true
	}
	var missing []string
	for _, k := range need {
		if !have[k] {
			missing = append(missing, k)
		}
	}
	if len(s.IdentityColumns) == 0 {
		return cdc.Errorf(cdc.ErrReplicaIdentity,
			"%s has no primary key and a default replica identity, so its updates and deletes carry no key. "+
				"Give it a primary key or run: ALTER TABLE %s REPLICA IDENTITY FULL", s.Table, s.Table)
	}
	if len(missing) > 0 {
		return cdc.Errorf(cdc.ErrReplicaIdentity,
			"the target is merged on %s, which %s's replica identity (%s: %s) does not carry on an update or a delete. "+
				"Merge on the key, or run: ALTER TABLE %s REPLICA IDENTITY FULL",
			strings.Join(missing, ", "), s.Table, s.Identity, strings.Join(s.IdentityColumns, ", "), s.Table)
	}
	return nil
}

func (d *decoder) ours(id uint32) (*relation, bool) {
	r, ok := d.rels[id]
	if !ok {
		return nil, false
	}
	return r, r.ours
}

func (d *decoder) insert(m *pglogrepl.InsertMessage) error {
	rel, ok := d.ours(m.RelationID)
	if !ok {
		return nil
	}
	after, err := d.row(rel, m.Tuple, nil)
	if err != nil {
		return err
	}
	d.add(cdc.Change{Op: cdc.Insert, Schema: rel.schema, After: after, Key: keyOf(rel.schema, after)})
	return nil
}

func (d *decoder) update(m *pglogrepl.UpdateMessage) error {
	rel, ok := d.ours(m.RelationID)
	if !ok {
		return nil
	}
	var before []frame.Value
	if m.OldTuple != nil {
		var err error
		if before, err = d.row(rel, m.OldTuple, nil); err != nil {
			return err
		}
	}
	// With REPLICA IDENTITY FULL the old row has every value, and a large
	// value the update did not touch, which the log does not repeat, is read
	// from it. A key-only old row has nothing to give.
	var fallback []frame.Value
	if m.OldTupleType == 'O' {
		fallback = before
	}
	after, err := d.row(rel, m.NewTuple, fallback)
	if err != nil {
		return err
	}
	c := cdc.Change{Op: cdc.Update, Schema: rel.schema, Before: before, After: after, Key: keyOf(rel.schema, after)}
	if before != nil {
		if old := keyOf(rel.schema, before); !sameKey(old, c.Key) {
			c.OldKey = old
		}
	}
	d.add(c)
	return nil
}

func (d *decoder) delete(m *pglogrepl.DeleteMessage) error {
	rel, ok := d.ours(m.RelationID)
	if !ok {
		return nil
	}
	if m.OldTuple == nil {
		return cdc.Errorf(cdc.ErrReplicaIdentity, "a delete of %s carries no old row: its replica identity gives no key", d.table)
	}
	before, err := d.row(rel, m.OldTuple, nil)
	if err != nil {
		return err
	}
	d.add(cdc.Change{Op: cdc.Delete, Schema: rel.schema, Before: before, Key: keyOf(rel.schema, before)})
	return nil
}

func (d *decoder) truncate(m *pglogrepl.TruncateMessage) error {
	for _, id := range m.RelationIDs {
		if rel, ok := d.ours(id); ok {
			d.add(cdc.Change{Op: cdc.Truncate, Schema: rel.schema})
		}
	}
	return nil
}

func (d *decoder) add(c cdc.Change) {
	c.Source.Table = d.table
	if d.tx != nil {
		c.Source.TxID = d.tx.xid
		d.tx.changes = append(d.tx.changes, c)
	}
}

// row reads a tuple into values aligned to the relation's schema. A value
// the log marks as an unchanged large value is taken from fallback, the old
// row, when there is one; without it the row is incomplete and the stream
// stops rather than write a null in its place.
func (d *decoder) row(rel *relation, t *pglogrepl.TupleData, fallback []frame.Value) ([]frame.Value, error) {
	out := make([]frame.Value, len(rel.schema.Fields))
	for i := range out {
		out[i] = frame.NullOf(rel.schema.Fields[i].Kind)
	}
	for i, c := range t.Columns {
		if i >= len(rel.cols) {
			break
		}
		at := rel.schema.FieldIndex(rel.cols[i].Name)
		if at < 0 {
			continue
		}
		f := rel.schema.Fields[at]
		switch c.DataType {
		case 'n':
		case 't':
			out[at] = parseValue(string(c.Data), f)
		case 'u':
			if fallback != nil {
				out[at] = fallback[at]
				continue
			}
			return nil, cdc.Errorf(cdc.ErrToastUnchanged,
				"an update of %s did not carry column %q: its value is stored out of line and unchanged, "+
					"and the log leaves such a value out unless the table's replica identity is FULL. "+
					"Run: ALTER TABLE %s REPLICA IDENTITY FULL", d.table, f.Name, d.table)
		default:
			return nil, cdc.Errorf(cdc.ErrProtocol, "column %q of %s arrived in format %q", f.Name, d.table, string(rune(c.DataType)))
		}
	}
	return out, nil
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

func names(fs []frame.Field) []string {
	out := make([]string, len(fs))
	for i, f := range fs {
		out[i] = f.Name
	}
	return out
}

func sameStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// typeKey identifies a column's database type: the type's OID, and for numeric
// the precision and scale, which are part of what it can hold.
func typeKey(oid uint32, typmod int32) string {
	if oid == oidNumeric {
		return fmt.Sprintf("%d/%d", oid, typmod)
	}
	return fmt.Sprintf("%d", oid)
}

func typeLabel(s *cdc.Schema, col string, f frame.Field) string {
	if t := s.Types[col]; t != "" {
		return fmt.Sprintf("%s (type %s)", f.Kind, t)
	}
	return f.Kind.String()
}
