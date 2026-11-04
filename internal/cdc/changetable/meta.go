package changetable

import (
	"strings"

	"github.com/xogtatech/snook-etl/internal/cdc"
)

// meta is the change table as the connector reads it at one moment: which of
// its columns are the control columns, which are the table's own, and the
// statements built from them.
type meta struct {
	cols []column
	// Positions in cols of the control columns, or -1.
	op, seq, tx, order, ts int
	// data are the positions of the table's own columns, in schema order;
	// before[i] is the position of data[i]'s old-image column, or -1.
	data      []int
	before    []int
	hasBefore bool
	// beforePrefix is the prefix in effect (from the document or the register).
	beforePrefix string
	seqKind      kind

	schema *cdc.Schema
	types  []string // database type of each schema field, for messages

	// A poll is SELECT * so that its result carries the table's shape as of
	// the moment it was read: a column added or dropped, or a type changed, is
	// seen by the poll that meets it, and no row is read with a stale shape.
	// A row's columns are at their positions in cols.
	pollSQL      string
	pollSQLFirst string // the same with >= for the first poll of a replay
	baseSQL      string
	names        []string // quoted names of the data columns, for the snapshot
}

func find(cols []column, name string) int {
	if name == "" {
		return -1
	}
	for i, c := range cols {
		if c.Name == name {
			return i
		}
	}
	for i, c := range cols {
		if strings.EqualFold(c.Name, name) {
			return i
		}
	}
	return -1
}

// buildMeta reads the described columns against the layout. baseline is the
// set of data columns the stream started with when onNewColumn is "ignore",
// or nil to take every column the table has.
func (c *conn) buildMeta(cols []column, baseline map[string]bool, version int) (*meta, error) {
	l := c.lay
	m := &meta{cols: cols, op: -1, seq: -1, tx: -1, order: -1, ts: -1, beforePrefix: l.beforePrefix}
	need := func(name, what string) (int, error) {
		i := find(cols, name)
		if i < 0 {
			return -1, cdc.Errorf(cdc.ErrColumnNotFound, "the change table %s has no %s column %q (it has %s)", l.changeTable, what, name, columnList(cols))
		}
		return i, nil
	}
	var err error
	if m.op, err = need(l.opCol, "operation"); err != nil {
		return nil, err
	}
	if m.seq, err = need(l.seqCol, "sequence"); err != nil {
		return nil, err
	}
	opt := func(name, what string) (int, error) {
		if name == "" {
			return -1, nil
		}
		if i := find(cols, name); i >= 0 {
			return i, nil
		}
		if l.db2 {
			return -1, nil // a CD table made without the optional column
		}
		return -1, cdc.Errorf(cdc.ErrColumnNotFound, "the change table %s has no %s column %q (it has %s)", l.changeTable, what, name, columnList(cols))
	}
	if m.tx, err = opt(l.txCol, "transaction"); err != nil {
		return nil, err
	}
	if m.order, err = opt(l.orderCol, "order"); err != nil {
		return nil, err
	}
	if m.ts, err = opt(l.tsCol, "commit time"); err != nil {
		return nil, err
	}
	sc := cols[m.seq]
	if m.seqKind, err = seqKindOf(sc.Name, sc.Type, sc.Scale, sc.HasSize); err != nil {
		return nil, err
	}

	control := map[int]bool{m.op: true, m.seq: true, m.tx: true, m.order: true, m.ts: true}
	var rest []int
	for i, col := range cols {
		if control[i] {
			continue
		}
		if l.db2 && len(col.Name) >= len(db2Prefix) && strings.EqualFold(col.Name[:len(db2Prefix)], db2Prefix) {
			continue // IBMSNAP_UOWID, IBMSNAP_REJ_CODE and the other housekeeping columns
		}
		rest = append(rest, i)
	}
	beforeOf := map[int]int{} // data column position -> its old-image column
	if p := m.beforePrefix; p != "" {
		inRest := map[string]int{}
		for _, i := range rest {
			inRest[strings.ToUpper(cols[i].Name)] = i
		}
		for _, i := range rest {
			n := cols[i].Name
			if len(n) > len(p) && strings.EqualFold(n[:len(p)], p) {
				if b, ok := inRest[strings.ToUpper(n[len(p):])]; ok && b != i {
					beforeOf[b] = i
				}
			}
		}
	}
	isBefore := map[int]bool{}
	for _, i := range beforeOf {
		isBefore[i] = true
	}

	s := &cdc.Schema{Table: c.cfg.Table, Version: version, Types: map[string]string{}, Identity: "full"}
	wants := func(name string) bool {
		if _, ok := c.cfg.Declared[name]; ok {
			return true
		}
		for _, k := range c.cfg.Keys {
			if k == name {
				return true
			}
		}
		return false
	}
	for _, i := range rest {
		if isBefore[i] {
			continue
		}
		col := cols[i]
		if baseline != nil && !baseline[col.Name] {
			continue
		}
		f, ferr := fieldFor(c.cfg.Table, col, c.cfg.Declared[col.Name])
		if ferr != nil {
			if cdc.CodeOf(ferr) == cdc.ErrUnsupportedType && !wants(col.Name) {
				c.log.Warn("leaving out a column of an unsupported type that the block does not project", "column", col.Name, "type", col.Type)
				continue
			}
			return nil, ferr
		}
		m.data = append(m.data, i)
		if b, ok := beforeOf[i]; ok {
			m.before = append(m.before, b)
			m.hasBefore = true
		} else {
			m.before = append(m.before, -1)
		}
		s.Fields = append(s.Fields, f)
		s.Types[col.Name] = col.typeKey()
		s.IdentityColumns = append(s.IdentityColumns, col.Name)
		m.types = append(m.types, col.Type)
		m.names = append(m.names, c.dial.quote(col.Name))
	}
	if len(c.cfg.Keys) > 0 {
		s.Key = c.cfg.Keys
	} else {
		return nil, cdc.Errorf(cdc.ErrNoKey, "a changetable source cannot find a primary key from a change table; the target names no merge key, so a change cannot be matched to a row")
	}
	// Every column the block names, and every merge key, must be one the
	// change table carries.
	for _, name := range append(append([]string(nil), c.cfg.Keys...), sortedKeys(c.cfg.Declared)...) {
		if s.FieldIndex(name) >= 0 {
			continue
		}
		hint := ""
		if i := find(cols, name); i >= 0 && cols[i].Name != name {
			hint = " (its name there is spelled " + cols[i].Name + ")"
		}
		return nil, cdc.Errorf(cdc.ErrColumnNotFound, "column %q is not a column of the change table %s%s; it has %s", name, l.changeTable, hint, columnList(cols))
	}
	if len(s.Fields) == 0 {
		return nil, cdc.Errorf(cdc.ErrNoColumns, "the change table %s has no column of the table's own beside its control columns", l.changeTable)
	}
	m.schema = s

	q := c.dial.quote
	order := q(cols[m.seq].Name)
	if m.order >= 0 {
		order += ", " + q(cols[m.order].Name)
	}
	base := "SELECT * FROM " + c.dial.qualified(l.changeTable) + " WHERE " + q(cols[m.seq].Name)
	m.pollSQL = base + " > " + c.dial.param(1) + " ORDER BY " + order
	m.pollSQLFirst = base + " >= " + c.dial.param(1) + " ORDER BY " + order
	m.baseSQL = "SELECT " + strings.Join(m.names, ", ") + " FROM " + c.dial.qualified(l.baseTable)
	return m, nil
}

func columnList(cols []column) string {
	names := make([]string, len(cols))
	for i, c := range cols {
		names[i] = c.Name
	}
	return strings.Join(names, ", ")
}

func sortedKeys(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	// Small sets; insertion sort keeps this free of an import for one use.
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j] < out[j-1]; j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	return out
}

// diffMeta says how a freshly described change table differs from the one the
// stream is reading: a typed error for what the stream cannot continue
// through, and whether the data columns changed shape (a new schema version).
func (c *conn) diffMeta(old, fresh *meta) (changed bool, err error) {
	oldF, newF := old.schema, fresh.schema
	for _, f := range oldF.Fields {
		i := newF.FieldIndex(f.Name)
		if i < 0 {
			switch {
			case contains(c.cfg.Keys, f.Name):
				return false, cdc.Errorf(cdc.ErrKeyDropped, "the key column %q was dropped from the change table %s", f.Name, c.lay.changeTable)
			}
			if _, declared := c.cfg.Declared[f.Name]; declared {
				return false, cdc.Errorf(cdc.ErrColumnDropped, "column %q, which the block projects, was dropped from the change table %s; the stream stops rather than write nulls into a column the document says it carries", f.Name, c.lay.changeTable)
			}
			changed = true
			continue
		}
		if oldF.Types[f.Name] != newF.Types[f.Name] {
			return false, cdc.Errorf(cdc.ErrTypeChanged, "column %q of %s changed from %s to %s; the stream stops rather than write a mixed column",
				f.Name, c.lay.changeTable, oldF.Types[f.Name], newF.Types[f.Name])
		}
	}
	if len(newF.Fields) != len(oldF.Fields) {
		changed = true
	}
	for _, f := range newF.Fields {
		if oldF.FieldIndex(f.Name) < 0 {
			changed = true
		}
	}
	if old.seqKind != fresh.seqKind {
		return false, cdc.Errorf(cdc.ErrTypeChanged, "the sequence column of %s changed type", c.lay.changeTable)
	}
	return changed, nil
}

func contains(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}
