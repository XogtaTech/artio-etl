package oracle

import (
	"fmt"
	"strings"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// shape is the table as the stream reads it at one moment: the schema it
// hands out, and how a column of the database lines up with a field of it.
type shape struct {
	schema *cdc.Schema
	// cols are the database columns, aligned to schema.Fields.
	cols []colInfo
	// byName finds a field by the column name LogMiner prints; bySeg by the n
	// of "COL n".
	byName map[string]int
	bySeg  map[int]int
	// keyIdx are the fields of the key, in schema.Key order.
	keyIdx  []int
	charset string
	// skipped are the unsupported columns left out because the block does not
	// project them.
	skipped []string
}

// buildShape lines the catalog's columns up with what the block asks for.
// Field names take the spelling the document uses (Oracle folds an unquoted
// name to upper case, a document says "id"); a column the document does not
// name keeps the database's. Columns of a type the connector cannot read are
// left out when the block names its columns and does not name them, and are
// an error otherwise.
func buildShape(c catalogRows, r requirements, version int) (*shape, error) {
	table := r.qualified()
	sh := &shape{byName: map[string]int{}, bySeg: map[int]int{}, charset: c.Charset}
	s := &cdc.Schema{Table: table, Version: version, Types: map[string]string{}, Identity: "full"}
	// A column the document does not name (one added to the table later, say)
	// follows the document's style: lower case when every column it names is.
	lower := len(r.Declared) > 0
	for d := range r.Declared {
		lower = lower && d == strings.ToLower(d)
	}
	spell := func(col string) string {
		for d := range r.Declared {
			if strings.EqualFold(d, col) {
				return d
			}
		}
		for _, k := range r.Keys {
			if strings.EqualFold(k, col) {
				return k
			}
		}
		if lower {
			return strings.ToLower(col)
		}
		return col
	}
	declared := func(col string) string {
		for d, t := range r.Declared {
			if strings.EqualFold(d, col) {
				return t
			}
		}
		return ""
	}
	for _, col := range c.Table.Columns {
		if col.Hidden {
			continue
		}
		if col.Virtual {
			if r.wants(col.Name) {
				return nil, cdc.Errorf(cdc.ErrGeneratedColumn, "column %q of %s is a virtual column; its value is computed, not stored, so the redo never carries it. Leave it out of the block", col.Name, table)
			}
			sh.skipped = append(sh.skipped, col.Name)
			continue
		}
		f, err := fieldFor(table, col, spell(col.Name), declared(col.Name))
		if err != nil {
			if cdc.CodeOf(err) == cdc.ErrUnsupportedType && len(r.Declared) > 0 && !r.wants(col.Name) {
				sh.skipped = append(sh.skipped, col.Name)
				continue
			}
			return nil, err
		}
		i := len(s.Fields)
		s.Fields = append(s.Fields, f)
		s.Types[f.Name] = col.key()
		sh.cols = append(sh.cols, col)
		sh.byName[col.Name] = i
		if col.SegCol > 0 {
			sh.bySeg[col.SegCol] = i
		}
	}
	if len(s.Fields) == 0 {
		return nil, cdc.Errorf(cdc.ErrNoColumns, "%s has no column the connector can read", table)
	}
	keys := r.Keys
	if len(keys) == 0 {
		keys = c.Table.PK
	}
	for _, k := range keys {
		idx := -1
		for i, f := range s.Fields {
			if strings.EqualFold(f.Name, k) {
				idx = i
			}
		}
		if idx < 0 {
			return nil, cdc.Errorf(cdc.ErrColumnNotFound, "the merge key %q of %s is not a column the connector reads", k, table)
		}
		s.Key = append(s.Key, s.Fields[idx].Name)
		sh.keyIdx = append(sh.keyIdx, idx)
	}
	for _, f := range s.Fields {
		s.IdentityColumns = append(s.IdentityColumns, f.Name)
	}
	sh.schema = s
	return sh, nil
}

// selectList is the snapshot's column list, aligned to the fields.
func (sh *shape) selectList() string {
	exprs := make([]string, len(sh.cols))
	for i, c := range sh.cols {
		exprs[i] = snapshotExpr(quoteName(c.Name), c)
	}
	return strings.Join(exprs, ", ")
}

// cell converts a snapshot column.
func (sh *shape) cell(raw any, i int) (frame.Value, error) {
	v, err := cellValue(raw, sh.cols[i])
	if err != nil {
		return frame.Value{}, err
	}
	return convert(v, sh.schema.Fields[i], sh.cols[i])
}

// slot is the field an assignment names, or -1 for a column the stream does
// not read (a LOB, a virtual column, one dropped or added after this shape).
func (sh *shape) slot(a assignment) int {
	if a.ColNo > 0 {
		if i, ok := sh.bySeg[a.ColNo]; ok {
			return i
		}
		return -1
	}
	if i, ok := sh.byName[a.Col]; ok {
		return i
	}
	return -1
}

func (sh *shape) value(a assignment, i int) (frame.Value, error) {
	v := a.Val
	if a.ColNo > 0 && v.Kind == vRaw {
		var err error
		if v, err = decodeStored(v.B, sh.cols[i], sh.charset); err != nil {
			return frame.Value{}, err
		}
	}
	return convert(v, sh.schema.Fields[i], sh.cols[i])
}

func (sh *shape) nulls() []frame.Value {
	row := make([]frame.Value, len(sh.schema.Fields))
	for i, f := range sh.schema.Fields {
		row[i] = frame.NullOf(f.Kind)
	}
	return row
}

// decode turns a parsed statement into a change. An insert's missing columns
// are null (the redo of a row does not name a trailing null). An update's new
// row is its before image, from the where clause, with the set list laid over
// it; a delete's old row is the where clause. A column the before image does
// not carry, in a statement that names its columns, means the table is not
// logging every column, and the stream stops rather than write nulls over
// values it never saw.
func (sh *shape) decode(st redoStmt) (cdc.Change, error) {
	ch := cdc.Change{Op: st.Op, Schema: sh.schema}
	positional := false
	for _, a := range append(append([]assignment(nil), st.Insert...), append(st.Set, st.Where...)...) {
		if a.ColNo > 0 {
			positional = true
		}
	}
	switch st.Op {
	case cdc.Insert:
		row := sh.nulls()
		for _, a := range st.Insert {
			i := sh.slot(a)
			if i < 0 {
				continue
			}
			v, err := sh.value(a, i)
			if err != nil {
				return ch, err
			}
			row[i] = v
		}
		ch.After = row
	case cdc.Update, cdc.Delete:
		before := sh.nulls()
		seen := make([]bool, len(before))
		for _, a := range st.Where {
			i := sh.slot(a)
			if i < 0 {
				continue
			}
			v, err := sh.value(a, i)
			if err != nil {
				return ch, err
			}
			before[i], seen[i] = v, true
		}
		ch.Before = before
		if st.Op == cdc.Update {
			after := append([]frame.Value(nil), before...)
			for _, a := range st.Set {
				i := sh.slot(a)
				if i < 0 {
					continue
				}
				v, err := sh.value(a, i)
				if err != nil {
					return ch, err
				}
				after[i], seen[i] = v, true
			}
			ch.After = after
		}
		if !positional {
			for i, ok := range seen {
				if !ok {
					return ch, cdc.Errorf(cdc.ErrBeforeImageMissing,
						"a %s of %s carries no value for column %q: the table is not logging every column. Run ALTER TABLE %s ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS",
						st.Op, sh.schema.Table, sh.schema.Fields[i].Name, sh.schema.Table)
				}
			}
		}
	default:
		return ch, fmt.Errorf("decode: %s", st.Op)
	}
	ch.Key = sh.keyOf(ch.After, ch.Before)
	if st.Op == cdc.Update {
		if old := sh.keyOf(ch.Before, nil); !sameKey(old, ch.Key) {
			ch.OldKey = old
		}
	}
	return ch, nil
}

func (sh *shape) keyOf(row, fallback []frame.Value) []frame.Value {
	if row == nil {
		row = fallback
	}
	key := make([]frame.Value, len(sh.keyIdx))
	for j, i := range sh.keyIdx {
		key[j] = row[i]
	}
	return key
}

func sameKey(a, b []frame.Value) bool {
	x, ok1 := cdc.KeySig(a)
	y, ok2 := cdc.KeySig(b)
	return ok1 == ok2 && x == y
}

// compare judges a new shape of the table against the one the stream is on.
// A column the block projects (or merges on) that is gone, or whose type is
// no longer the one the stream has been reading, stops the stream; a column
// added, or one the block does not name dropped, does not.
func (sh *shape) compare(next *shape, r requirements) error {
	for _, f := range sh.schema.Fields {
		j := next.schema.FieldIndex(f.Name)
		if j < 0 {
			for _, k := range sh.schema.Key {
				if k == f.Name {
					return cdc.Errorf(cdc.ErrKeyDropped, "the key column %q of %s was dropped; the target merges on it", f.Name, sh.schema.Table)
				}
			}
			if r.wants(f.Name) || len(r.Declared) == 0 {
				return cdc.Errorf(cdc.ErrColumnDropped, "column %q, which the block projects, was dropped from %s; the stream stops rather than write nulls into a column the document says it carries", f.Name, sh.schema.Table)
			}
			continue
		}
		if was, now := sh.schema.Types[f.Name], next.schema.Types[f.Name]; was != now {
			return cdc.Errorf(cdc.ErrTypeChanged, "column %q of %s changed type from %s to %s; the stream stops rather than write a mixed column", f.Name, sh.schema.Table, was, now)
		}
	}
	return nil
}

// same says two shapes read the table the same way (a column widened or a
// comment added is not a new version).
func (sh *shape) same(next *shape) bool {
	if len(sh.schema.Fields) != len(next.schema.Fields) {
		return false
	}
	for i, f := range sh.schema.Fields {
		g := next.schema.Fields[i]
		if f.Name != g.Name || sh.schema.Types[f.Name] != next.schema.Types[g.Name] || sh.cols[i].SegCol != next.cols[i].SegCol {
			return false
		}
	}
	return true
}
