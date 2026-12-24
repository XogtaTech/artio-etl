package mysql

import (
	"fmt"
	"strings"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// shape is the watched table as one moment of the log has it: the engine's
// schema and, aligned to its fields, the connector's own description of each
// column, which is what values are read by.
type shape struct {
	schema *cdc.Schema
	cols   []colDesc
	pk     []string
	// named says the description came from a TABLE_MAP that names its columns
	// (binlog_row_metadata=FULL), not from information_schema and DDL.
	named bool
}

// decoder turns the binlog events of one replication session into committed
// transactions of changes to one table. It does no I/O: events in,
// transactions out, so it is tested on recorded sessions.
type decoder struct {
	db, tbl  string
	declared map[string]string
	needKeys []string
	// collation names the character set of a collation id; the TABLE_MAP of
	// a server with binlog_row_metadata=FULL carries ids.
	collation func(id uint64) string
	// defCharset is the table's default character set, for a column added by DDL that names none.
	defCharset string

	gtid bool // the offsets are GTID sets; otherwise file and position
	// exec is every transaction the session has seen committed, ours or not:
	// the GTID set the stream stands at.
	exec *GTIDSet
	file string // the binary log being read

	tables map[uint64]*tmState
	shape  *shape
	// schema is the table's current shape, kept across sessions: a TABLE_MAP
	// arriving after a reconnect is compared with it, so a change made while the
	// stream was down is seen as the change it is.
	schema *cdc.Schema
	sig    string // of the last TABLE_MAP accepted, to skip re-deriving an unchanged one

	tx      *txState
	inBegin bool // inside BEGIN .. COMMIT; a QUERY outside one is a statement committed by itself
	// ncommit counts every commit seen, ours or not, so a session can tell the
	// position moved.
	ncommit uint64
	// mem is what a transaction may hold in memory.
	mem cdc.Memory
}

type tmState struct {
	ours  bool
	shape *shape
}

type txState struct {
	uuid   string
	gno    int64
	commit time.Time
	buf    cdc.TxBuffer
	// truncated says a TRUNCATE TABLE of ours was this transaction.
}

// committed is a finished transaction that touched the table.
type committed struct {
	tx     cdc.Tx
	schema *cdc.Schema
	uuid   string
	gno    int64
}

func newDecoder(db, tbl string, declared map[string]string, keys []string) *decoder {
	return &decoder{db: db, tbl: tbl, declared: declared, needKeys: keys, tables: map[uint64]*tmState{},
		collation: staticCollation, exec: NewGTIDSet()}
}

func (d *decoder) qname() string { return d.db + "." + d.tbl }

// reset starts a session at an offset.
func (d *decoder) reset(from cdc.Offset) {
	d.tables = map[uint64]*tmState{}
	d.tx, d.inBegin = nil, false
	d.sig = ""
	switch o := from.(type) {
	case *GTIDSet:
		d.gtid = true
		d.exec = o.Clone()
	case FilePos:
		d.gtid = false
		d.file = o.File
	}
}

// position is the offset after the last commit seen.
func (d *decoder) position(pos uint32) cdc.Offset {
	if d.gtid {
		return d.exec.Clone()
	}
	return FilePos{File: d.file, Pos: pos}
}

func (d *decoder) isOurs(db, tbl string) bool {
	return strings.EqualFold(db, d.db) && strings.EqualFold(tbl, d.tbl)
}

func uuidString(sid []byte) string {
	if len(sid) != 16 {
		return ""
	}
	return fmt.Sprintf("%x-%x-%x-%x-%x", sid[0:4], sid[4:6], sid[6:8], sid[8:10], sid[10:16])
}

// handle decodes one event. It returns a transaction when the event was the
// commit of one that changed the table.
func (d *decoder) handle(ev *replication.BinlogEvent) (*committed, error) {
	switch e := ev.Event.(type) {
	case *replication.RotateEvent:
		d.file = string(e.NextLogName)
	case *replication.GTIDEvent:
		d.tx = &txState{buf: cdc.NewTxBuffer(d.mem)}
		if ev.Header.EventType == replication.GTID_EVENT && e.GNO > 0 {
			d.tx.uuid, d.tx.gno = uuidString(e.SID), e.GNO
		}
		if e.ImmediateCommitTimestamp != 0 {
			d.tx.commit = e.ImmediateCommitTime().UTC()
		}
	case *replication.QueryEvent:
		return d.query(ev, e)
	case *replication.TableMapEvent:
		return nil, d.tableMap(e)
	case *replication.RowsEvent:
		return nil, d.rows(ev.Header.EventType, e)
	case *replication.XIDEvent:
		return d.commit(ev)
	case *replication.TransactionPayloadEvent:
		// A compressed transaction: the events between BEGIN and XID, packed.
		var out *committed
		for _, sub := range e.Events {
			c, err := d.handle(sub)
			if err != nil {
				return nil, err
			}
			if c != nil {
				out = c
			}
		}
		return out, nil
	}
	return nil, nil
}

func (d *decoder) begin() {
	if d.tx == nil {
		d.tx = &txState{buf: cdc.NewTxBuffer(d.mem)}
	}
}

// commit ends the open transaction: the position advances over it whether or
// not it touched the table, and it is returned if it did.
func (d *decoder) commit(ev *replication.BinlogEvent) (*committed, error) {
	tx := d.tx
	d.tx, d.inBegin = nil, false
	if tx == nil {
		return nil, nil
	}
	d.ncommit++
	if d.gtid && tx.gno > 0 {
		d.exec.Add(tx.uuid, tx.gno)
	}
	if tx.buf.Len() == 0 {
		return nil, nil
	}
	when := tx.commit
	if when.IsZero() {
		when = time.Unix(int64(ev.Header.Timestamp), 0).UTC()
	}
	end := d.position(ev.Header.LogPos)
	var id uint32
	if tx.gno > 0 {
		id = uint32(tx.gno) // #nosec G115 -- the GTID's 64-bit gno truncated to the 32-bit Tx.ID, which nothing orders, groups or deduplicates by (it is informational); the full value is kept in the executed GTID set that is the change's Position
	} else {
		id = ev.Header.LogPos
	}
	done, err := tx.buf.Tx(id, when, end)
	if err != nil {
		return nil, err
	}
	return &committed{tx: done, schema: d.schema, uuid: tx.uuid, gno: tx.gno}, nil
}

// query handles BEGIN, COMMIT and DDL.
func (d *decoder) query(ev *replication.BinlogEvent, e *replication.QueryEvent) (*committed, error) {
	q := strings.TrimSpace(string(e.Query))
	switch strings.ToUpper(q) {
	case "BEGIN":
		d.tx = &txState{uuid: txUUID(d.tx), gno: txGNO(d.tx), commit: txCommit(d.tx), buf: cdc.NewTxBuffer(d.mem)}
		d.inBegin = true
		return nil, nil
	case "COMMIT":
		return d.commit(ev)
	case "ROLLBACK":
		d.tx, d.inBegin = nil, false
		return nil, nil
	}
	if d.inBegin {
		return nil, nil // SAVEPOINT and the like, inside a transaction
	}
	// DDL: a statement of its own, committed implicitly.
	d.begin()
	var truncated bool
	for _, a := range parseDDL(q, string(e.Schema)) {
		if !d.isOurs(a.DB, a.Table) && !(a.Kind == ddlRenameTable && d.isOurs(a.ToDB, a.ToTable)) {
			// DROP DATABASE has no table name: the database is the match.
			if !(a.Kind == ddlDropTable && a.Table == "" && strings.EqualFold(a.DB, d.db)) {
				continue
			}
		}
		switch a.Kind {
		case ddlDropTable:
			return nil, cdc.Errorf(cdc.ErrTableDropped, "%s was dropped (%s); the stream stops. Recreate it and restart with a snapshot", d.qname(), abbreviate(q))
		case ddlRenameTable:
			if d.isOurs(a.DB, a.Table) {
				return nil, cdc.Errorf(cdc.ErrTableRenamed, "%s was renamed to %s.%s (%s); the stream stops rather than follow a table the document does not name",
					d.qname(), a.ToDB, a.ToTable, abbreviate(q))
			}
			// Something was renamed to our name: the table is a different one now.
			return nil, cdc.Errorf(cdc.ErrTableRenamed, "%s.%s was renamed to %s (%s): the table the stream follows has been replaced; restart with a snapshot",
				a.DB, a.Table, d.qname(), abbreviate(q))
		case ddlTruncate:
			truncated = true
		case ddlAlter:
			if err := d.alter(a, q); err != nil {
				return nil, err
			}
		}
	}
	if truncated && d.tx != nil && d.schema != nil {
		if err := d.tx.buf.Add(cdc.Change{Op: cdc.Truncate, Schema: d.schema, Source: cdc.Source{Table: d.qname()}}); err != nil {
			return nil, err
		}
	}
	return d.commit(ev)
}

func txUUID(t *txState) string {
	if t == nil {
		return ""
	}
	return t.uuid
}
func txGNO(t *txState) int64 {
	if t == nil {
		return 0
	}
	return t.gno
}
func txCommit(t *txState) time.Time {
	if t == nil {
		return time.Time{}
	}
	return t.commit
}

func abbreviate(q string) string {
	q = strings.Join(strings.Fields(q), " ")
	if len(q) > 120 {
		q = q[:117] + "..."
	}
	return q
}

// alter applies an ALTER TABLE of ours. When the TABLE_MAP carries column
// names (binlog_row_metadata=FULL) the next TABLE_MAP says what the table
// became and nothing is tracked here. Without it the statement is the only
// word the log gives, so the column list is kept by applying it.
func (d *decoder) alter(a ddlAction, q string) error {
	if d.shape == nil || d.named() {
		return nil
	}
	cols := append([]colDesc(nil), d.shape.cols...)
	idx := func(name string) int {
		for i, c := range cols {
			if strings.EqualFold(c.Name, name) {
				return i
			}
		}
		return -1
	}
	unsupported := func(why string) error {
		return cdc.Errorf(cdc.ErrDDLUnsupported,
			"%s on %s (%s) cannot be followed because the server does not log column names with its rows. "+
				"Run SET GLOBAL binlog_row_metadata = 'FULL' so the stream reads the table's shape from the log, then restart with a snapshot",
			why, d.qname(), abbreviate(q))
	}
	place := func(c alterClause, at int, col colDesc) {
		// Remove at (if existing) and insert per FIRST / AFTER.
		if at >= 0 {
			cols = append(cols[:at], cols[at+1:]...)
		}
		pos := len(cols)
		if at >= 0 && !c.First && c.After == "" {
			pos = at
		}
		switch {
		case c.First:
			pos = 0
		case c.After != "":
			if j := idx(c.After); j >= 0 {
				pos = j + 1
			}
		}
		if pos > len(cols) {
			pos = len(cols)
		}
		cols = append(cols, colDesc{})
		copy(cols[pos+1:], cols[pos:])
		cols[pos] = col
	}
	withCharset := func(c colDesc, old *colDesc) colDesc {
		if c.Kind == "string" && c.Charset == "" {
			if old != nil && old.Kind == "string" {
				c.Charset = old.Charset
			} else {
				c.Charset = d.defCharset
			}
		}
		return c
	}
	for _, c := range a.Clauses {
		if c.Unparsed != "" {
			return unsupported(fmt.Sprintf("a column of type %q", c.Unparsed))
		}
		switch c.Kind {
		case clausePrimaryKey:
			return unsupported("a change of the primary key")
		case clauseConvert:
			return unsupported("CONVERT TO CHARACTER SET")
		case clauseAdd:
			if idx(c.Col.Name) < 0 {
				place(c, -1, withCharset(c.Col, nil))
			}
		case clauseDrop:
			if i := idx(c.Old); i >= 0 {
				cols = append(cols[:i], cols[i+1:]...)
			}
		case clauseModify, clauseChange:
			i := idx(c.Old)
			if i < 0 {
				continue
			}
			old := cols[i]
			place(c, i, withCharset(c.Col, &old))
		case clauseRenameColumn:
			if i := idx(c.Old); i >= 0 {
				cols[i].Name = c.Col.Name
			}
		}
	}
	next, err := d.build(cols, d.shape.pk)
	if err != nil {
		return err
	}
	next, err = d.evolve(d.shape.schema, next)
	if err != nil {
		return err
	}
	d.shape = &shape{schema: next, cols: cols, pk: d.shape.pk}
	d.schema = next
	d.sig = ""
	return nil
}

// named says the shape is read from the log's own TABLE_MAP.
func (d *decoder) named() bool { return d.shape != nil && d.shape.named }

// build makes the engine's schema from column descriptions.
func (d *decoder) build(cols []colDesc, pk []string) (*cdc.Schema, error) {
	s := &cdc.Schema{Table: d.qname(), Version: 1, Types: map[string]string{}, Identity: "full"}
	for _, c := range cols {
		if err := checkCharset(d.qname(), c); err != nil {
			return nil, err
		}
		s.Fields = append(s.Fields, fieldFor(c, d.declared[c.Name]))
		s.Types[c.Name] = c.typeKey()
		s.IdentityColumns = append(s.IdentityColumns, c.Name)
	}
	s.Key = pk
	if len(d.needKeys) > 0 {
		s.Key = d.needKeys
	}
	if err := CheckKeys(s, d.needKeys); err != nil {
		return nil, err
	}
	return s, nil
}

// CheckKeys is the startup rule: every merge key is a column, and there is a
// key at all. The row image is FULL (checked separately), so an update or a
// delete carries every column and any column can be a key.
func CheckKeys(s *cdc.Schema, need []string) error {
	for _, k := range need {
		if s.FieldIndex(k) < 0 {
			return cdc.Errorf(cdc.ErrColumnNotFound, "the target is merged on %q, which is not a column of %s", k, s.Table)
		}
	}
	if len(s.Key) == 0 {
		return cdc.Errorf(cdc.ErrReplicaIdentity,
			"%s has no primary key and the target declares no merge keys, so a change cannot say which row it is about. "+
				"Give the table a primary key or name keys in the target's load", s.Table)
	}
	return nil
}

// evolve compares the table's new shape with its last one.
//
// A column added is a new schema version; the target adds a nullable column. A
// column dropped that nothing needs is a version too, its later values simply
// absent. A column whose type changed and a dropped key column are errors:
// carrying them would write something the target cannot hold, or key a delete
// on nothing.
func (d *decoder) evolve(prev, next *cdc.Schema) (*cdc.Schema, error) {
	if prev == nil {
		next.Version = 1
		return next, nil
	}
	old := map[string]frame.Field{}
	for _, f := range prev.Fields {
		old[f.Name] = f
	}
	now := map[string]frame.Field{}
	for _, f := range next.Fields {
		now[f.Name] = f
	}
	changed := len(prev.Fields) != len(next.Fields)
	for i, f := range next.Fields {
		if i < len(prev.Fields) && prev.Fields[i].Name != f.Name {
			changed = true // the order of the columns is part of the shape
		}
		o, existed := old[f.Name]
		if !existed {
			changed = true
			continue
		}
		if o.Kind != f.Kind || o.Precision() != f.Precision() || o.Scale() != f.Scale() || (prev.Types[f.Name] != "" && prev.Types[f.Name] != next.Types[f.Name]) {
			return nil, cdc.Errorf(cdc.ErrTypeChanged,
				"column %q of %s changed type from %s to %s; the stream stops here rather than write values the target's column cannot hold. "+
					"Migrate the target column, then restart with a snapshot", f.Name, d.qname(), typeLabel(prev, f.Name, o), typeLabel(next, f.Name, f))
		}
	}
	for _, f := range prev.Fields {
		if _, kept := now[f.Name]; kept {
			continue
		}
		changed = true
		for _, k := range prev.Key {
			if k == f.Name {
				return nil, cdc.Errorf(cdc.ErrKeyDropped, "key column %q of %s was dropped; a merge keyed on it can no longer match rows", k, d.qname())
			}
		}
		for _, k := range d.needKeys {
			if k == f.Name {
				return nil, cdc.Errorf(cdc.ErrKeyDropped, "column %q of %s was dropped and the target is merged on it", k, d.qname())
			}
		}
	}
	if !changed && sameStrings(prev.Key, next.Key) {
		return prev, nil
	}
	next.Version = prev.Version + 1
	return next, nil
}

func typeLabel(s *cdc.Schema, col string, f frame.Field) string {
	if t := s.Types[col]; t != "" {
		return t
	}
	return f.Kind.String()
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

// tableMap records a table's shape for the rows that follow, and decides what a
// change of shape means.
func (d *decoder) tableMap(e *replication.TableMapEvent) error {
	ours := d.isOurs(string(e.Schema), string(e.Table))
	st := &tmState{ours: ours}
	d.tables[e.TableID] = st
	if !ours {
		return nil
	}
	if len(e.ColumnName) == 0 {
		// No names in the log (binlog_row_metadata=MINIMAL): the columns are the
		// ones the table was read with, advanced by the DDL seen since.
		if d.shape == nil {
			return cdc.Errorf(cdc.ErrSchemaMismatch, "the log carries no column names for %s and the table's columns were not read first", d.qname())
		}
		if int(e.ColumnCount) != len(d.shape.cols) { // #nosec G115 -- ColumnCount is at most len(ColumnType), a byte per column go-mysql sliced out of the event (and MySQL allows 4096 columns)
			return cdc.Errorf(cdc.ErrSchemaMismatch,
				"the log's rows for %s have %d columns and the connector knows %d (%s); the table changed in a way the connector did not see. "+
					"Run SET GLOBAL binlog_row_metadata = 'FULL' so the log names its columns, and restart with a snapshot",
				d.qname(), e.ColumnCount, len(d.shape.cols), strings.Join(colNames(d.shape.cols), ", "))
		}
		st.shape = d.shape
		return nil
	}
	cols, pk, sig, err := descsFromTableMap(e, d.collation, d.qname())
	if err != nil {
		return err
	}
	if sig == d.sig && d.shape != nil && d.shape.named {
		st.shape = d.shape
		return nil
	}
	next, err := d.build(cols, pk)
	if err != nil {
		return err
	}
	if next, err = d.evolve(d.schema, next); err != nil {
		return err
	}
	if d.shape != nil && next == d.schema {
		// Same shape as before (the schema came from the catalog or an earlier
		// session): keep its descriptions up to date, and keep the version.
		d.shape = &shape{schema: d.schema, cols: cols, pk: pk, named: true}
	} else {
		d.shape = &shape{schema: next, cols: cols, pk: pk, named: true}
		d.schema = next
	}
	d.sig = sig
	st.shape = d.shape
	return nil
}

func colNames(cols []colDesc) []string {
	out := make([]string, len(cols))
	for i, c := range cols {
		out[i] = c.Name
	}
	return out
}

// descsFromTableMap reads a TABLE_MAP with full row metadata as column
// descriptions, the table's primary key, and a signature that changes when
// anything the connector reads by does.
func descsFromTableMap(e *replication.TableMapEvent, collation func(uint64) string, table string) ([]colDesc, []string, string, error) {
	n := int(e.ColumnCount) // #nosec G115 -- ColumnCount is at most len(ColumnType), a byte per column go-mysql sliced out of the event (and MySQL allows 4096 columns)
	names := e.ColumnNameString()
	if len(names) != n {
		return nil, nil, "", cdc.Errorf(cdc.ErrSchemaMismatch, "the log names %d columns of %s but its rows have %d", len(names), table, n)
	}
	unsigned := unsignedMap(e)
	coll := e.CollationMap()
	enums := e.EnumStrValueMap()
	sets := e.SetStrValueMap()
	cols := make([]colDesc, n)
	var sig strings.Builder
	for i := 0; i < n; i++ {
		c := colDesc{Name: names[i], Unsigned: unsigned[i]}
		meta := e.ColumnMeta[i]
		typ := e.ColumnType[i]
		if typ == mysql.MYSQL_TYPE_STRING {
			if rt := byte(meta >> 8); rt == mysql.MYSQL_TYPE_ENUM || rt == mysql.MYSQL_TYPE_SET {
				typ = rt
			}
		}
		switch typ {
		case mysql.MYSQL_TYPE_TINY:
			c.Kind = "tinyint"
		case mysql.MYSQL_TYPE_SHORT:
			c.Kind = "smallint"
		case mysql.MYSQL_TYPE_INT24:
			c.Kind = "mediumint"
		case mysql.MYSQL_TYPE_LONG:
			c.Kind = "int"
		case mysql.MYSQL_TYPE_LONGLONG:
			c.Kind = "bigint"
		case mysql.MYSQL_TYPE_NEWDECIMAL, mysql.MYSQL_TYPE_DECIMAL:
			c.Kind, c.Prec, c.Scale = "decimal", int(meta>>8), int(meta&0xff)
		case mysql.MYSQL_TYPE_FLOAT:
			c.Kind = "float"
		case mysql.MYSQL_TYPE_DOUBLE:
			c.Kind = "double"
		case mysql.MYSQL_TYPE_BIT:
			c.Kind, c.Prec = "bit", int(meta>>8)*8+int(meta&0xff)
		case mysql.MYSQL_TYPE_TIMESTAMP, mysql.MYSQL_TYPE_TIMESTAMP2:
			c.Kind = "timestamp"
		case mysql.MYSQL_TYPE_DATETIME, mysql.MYSQL_TYPE_DATETIME2:
			c.Kind = "datetime"
		case mysql.MYSQL_TYPE_TIME, mysql.MYSQL_TYPE_TIME2:
			c.Kind = "time"
		case mysql.MYSQL_TYPE_DATE, mysql.MYSQL_TYPE_NEWDATE:
			c.Kind = "date"
		case mysql.MYSQL_TYPE_YEAR:
			c.Kind = "year"
		case mysql.MYSQL_TYPE_JSON:
			c.Kind = "json"
		case mysql.MYSQL_TYPE_ENUM:
			c.Kind, c.Enum = "enum", enums[i]
			if cs := e.EnumSetCollationMap(); cs != nil {
				c.Charset = collation(cs[i])
			}
		case mysql.MYSQL_TYPE_SET:
			c.Kind, c.Enum = "set", sets[i]
			if cs := e.EnumSetCollationMap(); cs != nil {
				c.Charset = collation(cs[i])
			}
		case mysql.MYSQL_TYPE_VARCHAR, mysql.MYSQL_TYPE_VAR_STRING, mysql.MYSQL_TYPE_STRING, mysql.MYSQL_TYPE_BLOB:
			id, known := coll[i]
			c.Charset = collation(id)
			c.Kind = "string"
			if known && c.Charset == "binary" {
				c.Kind = "binary"
				if typ == mysql.MYSQL_TYPE_STRING {
					c.Len = fixedLength(meta)
				}
			}
			if !known {
				return nil, nil, "", cdc.Errorf(cdc.ErrSchemaMismatch, "the log does not say the character set of column %q of %s", c.Name, table)
			}
		case mysql.MYSQL_TYPE_GEOMETRY:
			c.Kind = "geometry"
		default:
			return nil, nil, "", cdc.Errorf(cdc.ErrUnsupportedType, "column %q of %s has MySQL wire type %d, which this connector does not read", c.Name, table, typ)
		}
		if c.Kind == "year" {
			c.Unsigned = false // a YEAR is always unsigned; information_schema does not say so
		}
		cols[i] = c
		fmt.Fprintf(&sig, "%s|%s|%s|%s;", c.Name, c.typeKey(), c.Charset, strings.Join(c.Enum, "\x1f"))
	}
	var pk []string
	for _, i := range e.PrimaryKey {
		// Compared as uint64: int(i) of an index past MaxInt64 turned
		// negative, passed the bound and indexed names out of range.
		if i < uint64(len(names)) {
			pk = append(pk, names[i])
		}
	}
	fmt.Fprintf(&sig, "pk=%s", strings.Join(pk, ","))
	return cols, pk, sig.String(), nil
}

// staticCollation names the character set of the collation ids a server hands
// out by default. A connector with a live connection replaces it with the
// server's own list (information_schema.COLLATIONS).
func staticCollation(id uint64) string {
	switch {
	case id == 63:
		return "binary"
	case id == 11 || id == 65 || id == 126:
		return "ascii"
	case id == 5 || id == 8 || id == 15 || id == 31 || id == 47 || id == 48 || id == 49 || id == 94:
		return "latin1"
	case id == 33 || id == 83 || id == 192 || (id >= 193 && id <= 215) || id == 223 || id == 76 || id == 99:
		return "utf8mb3"
	case id == 45 || id == 46 || (id >= 224 && id <= 247) || (id >= 255 && id <= 323):
		return "utf8mb4"
	}
	return fmt.Sprintf("collation#%d", id)
}

var errRowImage = func(table, why string) error {
	return cdc.Errorf(cdc.ErrRowImage,
		"%s: %s. A delete or an update would be missing columns the target needs. "+
			"Run SET GLOBAL binlog_row_image = 'FULL' (and SET GLOBAL binlog_row_value_options = '') on the source, "+
			"and for sessions that set it themselves, in them too", table, why)
}

func allSet(bitmap []byte, n int) bool {
	if len(bitmap) == 0 {
		return true // not sent: every column
	}
	for i := 0; i < n; i++ {
		if i/8 >= len(bitmap) || bitmap[i/8]&(1<<(uint(i)%8)) == 0 {
			return false
		}
	}
	return true
}

func (d *decoder) rows(et replication.EventType, e *replication.RowsEvent) error {
	st := d.tables[e.TableID]
	if st == nil || !st.ours {
		return nil
	}
	if st.shape == nil {
		return cdc.Errorf(cdc.ErrProtocol, "rows of %s arrived with no table map", d.qname())
	}
	sh := st.shape
	n := len(sh.cols)
	if et == replication.PARTIAL_UPDATE_ROWS_EVENT {
		return errRowImage(d.qname(), "the update was logged as a partial JSON update (binlog_row_value_options=PARTIAL_JSON)")
	}
	if !allSet(e.ColumnBitmap1, n) || !allSet(e.ColumnBitmap2, n) {
		return errRowImage(d.qname(), "a row event does not carry every column (binlog_row_image is MINIMAL or NOBLOB)")
	}
	d.begin()
	add := func(c cdc.Change) error {
		c.Source.Table = d.qname()
		return d.tx.buf.Add(c)
	}
	switch et {
	case replication.WRITE_ROWS_EVENTv1, replication.WRITE_ROWS_EVENTv2:
		for _, raw := range e.Rows {
			after, err := d.values(sh, raw)
			if err != nil {
				return err
			}
			if err := add(cdc.Change{Op: cdc.Insert, Schema: sh.schema, After: after, Key: keyOf(sh.schema, after)}); err != nil {
				return err
			}
		}
	case replication.DELETE_ROWS_EVENTv1, replication.DELETE_ROWS_EVENTv2:
		for _, raw := range e.Rows {
			before, err := d.values(sh, raw)
			if err != nil {
				return err
			}
			if err := add(cdc.Change{Op: cdc.Delete, Schema: sh.schema, Before: before, Key: keyOf(sh.schema, before)}); err != nil {
				return err
			}
		}
	case replication.UPDATE_ROWS_EVENTv1, replication.UPDATE_ROWS_EVENTv2:
		if len(e.Rows)%2 != 0 {
			return cdc.Errorf(cdc.ErrProtocol, "an update event of %s holds %d row images, not pairs", d.qname(), len(e.Rows))
		}
		for i := 0; i < len(e.Rows); i += 2 {
			before, err := d.values(sh, e.Rows[i])
			if err != nil {
				return err
			}
			after, err := d.values(sh, e.Rows[i+1])
			if err != nil {
				return err
			}
			c := cdc.Change{Op: cdc.Update, Schema: sh.schema, Before: before, After: after, Key: keyOf(sh.schema, after)}
			if old := keyOf(sh.schema, before); !sameKey(old, c.Key) {
				c.OldKey = old
			}
			if err := add(c); err != nil {
				return err
			}
		}
	}
	return nil
}

// values reads one row image into values aligned to the schema's fields.
func (d *decoder) values(sh *shape, raw []interface{}) ([]frame.Value, error) {
	if len(raw) != len(sh.cols) {
		return nil, cdc.Errorf(cdc.ErrSchemaMismatch, "a row of %s has %d columns, the table map said %d", d.qname(), len(raw), len(sh.cols))
	}
	out := make([]frame.Value, len(raw))
	for i, c := range sh.cols {
		v, err := normalLog(raw[i], c)
		if err != nil {
			return nil, err
		}
		if out[i], err = coerce(v, sh.schema.Fields[i], c, d.qname()); err != nil {
			return nil, err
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

// unsignedMap reads the signedness bitmap of a TABLE_MAP: one bit, most
// significant first, per numeric column, in column order, set when the column
// is unsigned. YEAR counts as numeric here, as the server counts it (it is
// always unsigned); the library's own reader leaves it out, which shifts every
// numeric column after a YEAR by one bit.
func unsignedMap(e *replication.TableMapEvent) map[int]bool {
	out := map[int]bool{}
	bit := 0
	for i := 0; i < int(e.ColumnCount); i++ { // #nosec G115 -- ColumnCount is at most len(ColumnType), a byte per column go-mysql sliced out of the event (and MySQL allows 4096 columns)
		if !e.IsNumericColumn(i) && e.ColumnType[i] != mysql.MYSQL_TYPE_YEAR {
			continue
		}
		if b := bit / 8; b < len(e.SignednessBitmap) {
			out[i] = e.SignednessBitmap[b]&(0x80>>(uint(bit)%8)) != 0
		}
		bit++
	}
	return out
}

// fixedLength is the byte length a STRING column's TABLE_MAP metadata carries
// (the same unpacking the row decoder does).
func fixedLength(meta uint16) int {
	if meta >= 256 {
		b0, b1 := uint8(meta>>8), uint8(meta&0xff)
		if b0&0x30 != 0x30 {
			return int(uint16(b1) | (uint16((b0&0x30)^0x30) << 4))
		}
		return int(b1)
	}
	return int(meta)
}
