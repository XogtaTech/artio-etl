package databricks

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/sources"
)

const (
	snapshotBatchRows = 8192
	// defaultPoll is how often the change feed is polled. Each poll is a query
	// on a SQL warehouse, which a poll wakes if it auto-stopped and which is
	// billed while it runs, so the default is far slower than the log-based
	// drivers'.
	defaultPoll = 10 * time.Second
	minPoll     = time.Second
	// maxVersionsPerQuery bounds one table_changes() range, so a long backlog is
	// read as several queries and each query's sort stays small.
	maxVersionsPerQuery = 1000
)

// state is the table as the connector last described it.
type state struct {
	schema *cdc.Schema
	types  []colType // aligned to schema.Fields
	cols   string    // the select list
	known  map[string]bool
}

// cell is a version several goroutines read and raise; -1 is "none yet".
type cell struct {
	mu sync.Mutex
	v  int64
}

func newCell() *cell { return &cell{v: -1} }

func (c *cell) get() int64 { c.mu.Lock(); defer c.mu.Unlock(); return c.v }

func (c *cell) raise(v int64) {
	c.mu.Lock()
	if v > c.v {
		c.v = v
	}
	c.mu.Unlock()
}

type conn struct {
	cfg   cdc.Config
	log   *slog.Logger
	tbl   tableName
	poll  time.Duration
	onNew bool
	db    *sql.DB

	mu      sync.Mutex // guards the fields below
	st      *state
	version int

	acked, yielded, caught *cell
	closeOnce              sync.Once
}

// open reads the driver's settings from cfg.Options: pollInterval, and
// onNewColumn, both optional.
func open(cfg cdc.Config) (cdc.Connector, error) {
	tbl, err := parseTable(cfg.Table)
	if err != nil {
		return nil, err
	}
	dsn, err := sources.DatabricksDSN(cfg.Connection)
	if err != nil {
		return nil, err
	}
	db, err := sql.Open("databricks", dsn)
	if err != nil {
		return nil, cdc.Errorf(cdc.ErrUnsupportedConnection, "invalid connection configuration")
	}
	db.SetMaxOpenConns(2)
	db.SetConnMaxLifetime(30 * time.Minute)
	c, err := newConn(cfg, tbl, db)
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	return c, nil
}

func newConn(cfg cdc.Config, tbl tableName, db *sql.DB) (*conn, error) {
	poll, err := cfg.Options.Duration(DriverName, cdc.OptPollInterval, defaultPoll, minPoll)
	if err != nil {
		return nil, err
	}
	onNew, err := cfg.Options.Oneof(DriverName, cdc.OptOnNewColumn, "add", "add", "ignore")
	if err != nil {
		return nil, err
	}
	cfg.Batch = cfg.Batch.Defaults()
	if cfg.RetryMin <= 0 {
		cfg.RetryMin = 250 * time.Millisecond
	}
	if cfg.RetryMax <= 0 {
		cfg.RetryMax = 30 * time.Second
	}
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	return &conn{
		cfg: cfg, log: cfg.Log.With("block", cfg.Block, "table", cfg.Table), tbl: tbl,
		poll: poll, onNew: onNew != "ignore", db: db,
		acked: newCell(), yielded: newCell(), caught: newCell(),
	}, nil
}

var secrets = regexp.MustCompile(`(token:)[^@\s]+@|dapi[0-9a-zA-Z]{8,}|eyJ[0-9A-Za-z_\-]{10,}\.[0-9A-Za-z_\-.]+`)

// scrub keeps a token out of a message.
func scrub(s string) string { return secrets.ReplaceAllString(s, "${1}(withheld)") }

// failure turns a driver error into one that never carries a token or a row.
func failure(what string, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) {
		return fmt.Errorf("%s: %w", what, context.Canceled)
	}
	return fmt.Errorf("%s: %s", what, scrub(err.Error()))
}

func hasAny(s string, subs ...string) bool {
	for _, x := range subs {
		if strings.Contains(s, x) {
			return true
		}
	}
	return false
}

// classify turns a warehouse error into the typed error it means, or into a plain
// one (which the stream retries) when it is not one it recognises. The warehouse
// reports Delta failures by error class (DELTA_MISSING_CHANGE_DATA, ...) inside
// the message; the match is on those names and has not been checked against a
// live workspace (see docs/CDC.md).
func (c *conn) classify(ctx context.Context, what string, err error, snapshot bool) error {
	if err == nil {
		return nil
	}
	if cdc.IsFatal(err) {
		return err
	}
	if ctx.Err() != nil || errors.Is(err, context.Canceled) {
		return failure(what, err)
	}
	msg := err.Error()
	up := strings.ToUpper(msg)
	switch {
	case hasAny(up, "TABLE_OR_VIEW_NOT_FOUND", "DELTA_TABLE_NOT_FOUND", "DELTA_MISSING_DELTA_TABLE", "DELTA_SCHEMA_NOT_PROVIDED", "SCHEMA_NOT_FOUND", "CATALOG_NOT_FOUND", "NO_SUCH_CATALOG_EXCEPTION"):
		return cdc.Errorf(cdc.ErrTableNotFound,
			"%s does not exist, is not a Delta table, or this principal cannot see it (%s). A view, a streaming table's materialization or a foreign table has no change data feed",
			c.tbl, firstLine(scrub(msg)))
	case hasAny(up, "INSUFFICIENT_PERMISSIONS", "PERMISSION_DENIED", "INSUFFICIENT_PRIVILEGES", "USER DOES NOT HAVE"):
		return cdc.Errorf(cdc.ErrPrivilege,
			"the principal cannot read %s (%s). Grant it: GRANT USE CATALOG ON CATALOG %s TO `<principal>`; GRANT USE SCHEMA ON SCHEMA %s.%s TO `<principal>`; GRANT SELECT ON TABLE %s TO `<principal>` "+
				"(DESCRIBE HISTORY needs the table's SELECT or MODIFY as well), and CAN USE on the SQL warehouse",
			c.tbl, firstLine(scrub(msg)), quote(c.tbl.catalog), quote(c.tbl.catalog), quote(c.tbl.schema), c.tbl.sql())
	case hasAny(up, "INCOMPATIBLE_SCHEMA_CHANGE", "DELTA_CHANGE_DATA_FEED_INCOMPATIBLE"):
		return cdc.Errorf(cdc.ErrDDLUnsupported,
			"the change feed of %s cannot be read across a schema change that renames, drops or retypes a column (%s). "+
				"Adding a column is followed; a rename or drop (column mapping) is not. Replay the table with snapshot \"initial\" into an empty target", c.tbl, firstLine(scrub(msg)))
	case hasAny(up, "DELTA_MISSING_CHANGE_DATA", "DELTA_CHANGE_DATA_FILE_NOT_FOUND", "DELTA_LOG_FILE_NOT_FOUND", "DELTA_VERSIONS_NOT_CONTIGUOUS",
		"DELTA_TRUNCATED_TRANSACTION_LOG", "DELTA_FILE_NOT_FOUND", "DELTA_VERSION_NOT_EXIST", "DELTA_TIME_TRAVEL_INVALID_BEGIN_VALUE",
		"FILENOTFOUNDEXCEPTION", "FILE_NOT_FOUND", "DELTA_UNSUPPORTED_TIME_TRAVEL_BEYOND_RETENTION"):
		// The same class reports a feed that was never on and a feed that was
		// cleaned up; the table's property tells them apart.
		if err2 := c.checkCDF(ctx); err2 != nil && cdc.CodeOf(err2) == cdc.ErrCDFDisabled {
			return err2
		}
		if snapshot {
			return cdc.Errorf(cdc.ErrSnapshotTooOld,
				"the snapshot copy of %s outlasted the version it reads: a VACUUM removed files of that version (retention delta.deletedFileRetentionDuration, 7 days by default) (%s). "+
					"Read the table again; a smaller table or a longer delta.deletedFileRetentionDuration lets the copy finish", c.tbl, firstLine(scrub(msg)))
		}
		return cdc.Errorf(cdc.ErrPositionUnavailable,
			"%s no longer holds the change data for the versions after the offset (%s): the Delta log is kept for delta.logRetentionDuration (30 days by default) and the change files for "+
				"delta.deletedFileRetentionDuration (7 days) until a VACUUM removes them, or the change data feed was off for part of the range. "+
				"Read the table again with snapshot \"when-needed\" or empty the target; lengthen both properties (ALTER TABLE %s SET TBLPROPERTIES (delta.logRetentionDuration = 'interval 60 days', delta.deletedFileRetentionDuration = 'interval 30 days')) so a stopped stream can resume",
			c.tbl, firstLine(scrub(msg)), c.tbl.sql())
	case hasAny(up, "UNRESOLVED_COLUMN", "CANNOT BE RESOLVED", "COLUMN_NOT_FOUND"):
		// A column was dropped between the description and the read; the
		// description says which, as a typed error.
		if _, rerr := c.refresh(ctx); rerr != nil && cdc.IsFatal(rerr) {
			return rerr
		}
	}
	return failure(what, err)
}

func firstLine(s string) string {
	s, _, _ = strings.Cut(strings.TrimSpace(s), "\n")
	if len(s) > 240 {
		s = s[:240] + "..."
	}
	return s
}

// checkCDF refuses a table whose change data feed is off, with the statement
// that turns it on.
func (c *conn) checkCDF(ctx context.Context) error {
	rows, err := c.db.QueryContext(ctx, c.tbl.cdfSQL())
	if err != nil {
		return c.classifyNoCDF(ctx, "reading the table's properties", err)
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return failure("reading the table's properties", err)
	}
	val := ""
	for rows.Next() {
		raw := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range raw {
			ptrs[i] = &raw[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return failure("reading the table's properties", err)
		}
		val = asString(raw[len(raw)-1]) // (value), or (key, value)
	}
	if err := rows.Err(); err != nil {
		return c.classifyNoCDF(ctx, "reading the table's properties", err)
	}
	if !strings.EqualFold(strings.TrimSpace(val), "true") {
		return cdc.Errorf(cdc.ErrCDFDisabled,
			"%s does not have its change data feed on, and the feed is what this driver reads. Run: %s . "+
				"The feed records changes from the version that sets it, so the stream starts there (a table that already holds rows is read as a snapshot first)",
			c.tbl, c.tbl.enableCDF())
	}
	return nil
}

// classifyNoCDF is classify for the property read itself, which cannot recurse
// into the property read.
func (c *conn) classifyNoCDF(ctx context.Context, what string, err error) error {
	up := strings.ToUpper(err.Error())
	if hasAny(up, "TABLE_OR_VIEW_NOT_FOUND", "INSUFFICIENT_PERMISSIONS", "PERMISSION_DENIED", "SCHEMA_NOT_FOUND", "CATALOG_NOT_FOUND", "DELTA_TABLE_NOT_FOUND", "USER DOES NOT HAVE") {
		return c.classify(ctx, what, err, false)
	}
	return failure(what, err)
}

func asString(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case []byte:
		return string(x)
	case bool:
		return strconv.FormatBool(x)
	case int64:
		return strconv.FormatInt(x, 10)
	}
	return fmt.Sprint(v)
}

func asInt64(v any) (int64, bool) {
	switch x := v.(type) {
	case int64:
		return x, true
	case int32:
		return int64(x), true
	case int:
		return int64(x), true
	case float64:
		return int64(x), x == float64(int64(x))
	case string:
		n, err := strconv.ParseInt(strings.TrimSpace(x), 10, 64)
		return n, err == nil
	case []byte:
		n, err := strconv.ParseInt(strings.TrimSpace(string(x)), 10, 64)
		return n, err == nil
	}
	return 0, false
}

func asTime(v any) (time.Time, bool) {
	switch x := v.(type) {
	case time.Time:
		return x.UTC(), true
	case string:
		return parseTime(x)
	case []byte:
		return parseTime(string(x))
	}
	return time.Time{}, false
}

// histRow is the part of a DESCRIBE HISTORY row the connector uses.
type histRow struct {
	Version int64
	Time    time.Time
}

// history runs a DESCRIBE HISTORY statement, newest version first as the
// warehouse returns it. Columns are found by name, so a column the warehouse adds
// does not move the ones read.
func (c *conn) history(ctx context.Context, query string) ([]histRow, error) {
	rows, err := c.db.QueryContext(ctx, query)
	if err != nil {
		return nil, c.classify(ctx, "reading the table's history", err, false)
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return nil, failure("reading the table's history", err)
	}
	vi, ti := -1, -1
	for i, n := range cols {
		switch strings.ToLower(n) {
		case "version":
			vi = i
		case "timestamp":
			ti = i
		}
	}
	if vi < 0 {
		return nil, cdc.Errorf(cdc.ErrProtocol, "DESCRIBE HISTORY of %s returned no version column (it returned %s)", c.tbl, strings.Join(cols, ", "))
	}
	var out []histRow
	raw := make([]any, len(cols))
	ptrs := make([]any, len(cols))
	for i := range raw {
		ptrs[i] = &raw[i]
	}
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return nil, failure("reading the table's history", err)
		}
		v, ok := asInt64(raw[vi])
		if !ok {
			return nil, cdc.Errorf(cdc.ErrProtocol, "DESCRIBE HISTORY of %s returned a version that is not a number", c.tbl)
		}
		h := histRow{Version: v}
		if ti >= 0 {
			h.Time, _ = asTime(raw[ti])
		}
		out = append(out, h)
	}
	if err := rows.Err(); err != nil {
		return nil, c.classify(ctx, "reading the table's history", err, false)
	}
	return out, nil
}

// head is the table's newest version.
func (c *conn) head(ctx context.Context) (int64, error) {
	h, err := c.history(ctx, c.tbl.headSQL())
	if err != nil {
		return 0, err
	}
	if len(h) == 0 {
		return 0, cdc.Errorf(cdc.ErrTableNotFound, "%s has no history: it is not a Delta table", c.tbl)
	}
	return h[0].Version, nil
}

// versionAtTime is the last version committed before t, so that the stream
// starting after it sees every commit at or after t; the head when none is.
func (c *conn) versionAtTime(ctx context.Context, t time.Time, head int64) (int64, error) {
	hist, err := c.history(ctx, c.tbl.historySQL())
	if err != nil {
		return 0, err
	}
	first := int64(-1)
	for _, h := range hist {
		if !h.Time.Before(t) && (first < 0 || h.Version < first) {
			first = h.Version
		}
	}
	if first < 0 {
		return head, nil
	}
	return first - 1, nil
}

type descCol struct {
	Name string
	Type colType
}

// describe reads the table's columns (DESCRIBE TABLE ends its column list at the
// first blank or # row, where the partition and detail sections start).
func (c *conn) describe(ctx context.Context) ([]descCol, error) {
	rows, err := c.db.QueryContext(ctx, c.tbl.describeSQL())
	if err != nil {
		return nil, c.classify(ctx, "describing the table", err, false)
	}
	defer rows.Close()
	var out []descCol
	for rows.Next() {
		var name, typ, comment sql.NullString
		if err := rows.Scan(&name, &typ, &comment); err != nil {
			return nil, failure("describing the table", err)
		}
		n := strings.TrimSpace(name.String)
		if n == "" || strings.HasPrefix(n, "#") {
			break
		}
		out = append(out, descCol{Name: n, Type: parseType(typ.String)})
	}
	if err := rows.Err(); err != nil {
		return nil, c.classify(ctx, "describing the table", err, false)
	}
	if len(out) == 0 {
		return nil, cdc.Errorf(cdc.ErrTableNotFound, "%s has no columns: it is not a table this driver can read", c.tbl)
	}
	return out, nil
}

func (c *conn) wants(col string) bool {
	if len(c.cfg.Declared) == 0 {
		return true
	}
	if _, ok := c.cfg.Declared[col]; ok {
		return true
	}
	for _, k := range c.cfg.Keys {
		if k == col {
			return true
		}
	}
	return false
}

// refresh describes the table and brings the state up to it: the first call
// builds it, a later one follows what was added and refuses what cannot be
// followed (a dropped projected column, a changed type). On a typed error the
// state is left as it was.
func (c *conn) refresh(ctx context.Context) (*state, error) {
	cols, err := c.describe(ctx)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	next, grew, err := c.build(cols, c.st)
	if err != nil {
		return nil, err
	}
	if c.st == nil || grew {
		c.version++
		next.schema.Version = c.version
	} else {
		next.schema.Version = c.st.schema.Version
	}
	c.st = next
	return next, nil
}

// build is the state for a description, given the previous one (nil the first
// time). It reports whether the projection gained a column.
func (c *conn) build(cols []descCol, prev *state) (*state, bool, error) {
	byName := make(map[string]colType, len(cols))
	for _, d := range cols {
		byName[d.Name] = d.Type
	}
	keys := c.cfg.Keys
	if len(keys) == 0 {
		return nil, false, cdc.Errorf(cdc.ErrNoKey,
			"%s is a Delta table, which enforces no primary key, so the target names the merge key (load.keys) and a change cannot be matched to a row without it", c.tbl)
	}
	for _, k := range keys {
		if _, ok := byName[k]; !ok {
			if prev != nil && prev.schema.FieldIndex(k) >= 0 {
				return nil, false, cdc.Errorf(cdc.ErrKeyDropped, "the key column %q of %s was dropped from the table", k, c.tbl)
			}
			return nil, false, cdc.Errorf(cdc.ErrColumnNotFound, "the merge key %q is not a column of %s", k, c.tbl)
		}
	}
	for n := range c.cfg.Declared {
		if _, ok := byName[n]; !ok {
			if prev != nil && prev.schema.FieldIndex(n) >= 0 {
				return nil, false, cdc.Errorf(cdc.ErrColumnDropped, "the column %q of %s, which the block projects, was dropped from the table", n, c.tbl)
			}
			return nil, false, cdc.Errorf(cdc.ErrColumnNotFound, "the column %q is declared by the block and is not a column of %s", n, c.tbl)
		}
	}
	s := &cdc.Schema{Table: c.cfg.Table, Types: map[string]string{}, Identity: "full", Key: keys}
	st := &state{schema: s, known: map[string]bool{}}
	var exprs []string
	grew := false
	for _, d := range cols {
		isNew := prev != nil && !prev.known[d.Name]
		if prev != nil {
			if i := prev.schema.FieldIndex(d.Name); i >= 0 {
				if old := prev.types[i]; old.key() != d.Type.key() {
					return nil, false, cdc.Errorf(cdc.ErrTypeChanged, "column %q of %s was %s and is now %s", d.Name, c.cfg.Table, old, d.Type)
				}
			} else if isNew && !c.onNew {
				st.known[d.Name] = true
				continue // onNewColumn "ignore": left out
			}
		}
		st.known[d.Name] = true
		f, err := fieldFor(c.cfg.Table, d.Name, d.Type, c.cfg.Declared[d.Name])
		if err != nil {
			if cdc.CodeOf(err) == cdc.ErrUnsupportedType && !c.wants(d.Name) {
				if prev == nil || isNew {
					c.log.Warn("leaving out a column of a type the block does not project and this driver does not read", "column", d.Name, "type", d.Type.Text)
				}
				continue
			}
			return nil, false, err
		}
		if prev != nil && isNew {
			grew = true
		}
		s.Fields = append(s.Fields, f)
		s.Types[d.Name] = d.Type.key()
		st.types = append(st.types, d.Type)
		exprs = append(exprs, selectExpr(quote(d.Name), d.Type))
		s.IdentityColumns = append(s.IdentityColumns, d.Name)
	}
	if prev != nil {
		for _, f := range prev.schema.Fields {
			if s.FieldIndex(f.Name) < 0 {
				if _, there := byName[f.Name]; !there {
					for _, k := range keys {
						if k == f.Name {
							return nil, false, cdc.Errorf(cdc.ErrKeyDropped, "the key column %q of %s was dropped from the table", k, c.tbl)
						}
					}
					return nil, false, cdc.Errorf(cdc.ErrColumnDropped, "the column %q of %s, which the stream carries, was dropped from the table; "+
						"a rename (column mapping) reads as a drop and an add", f.Name, c.tbl)
				}
			}
		}
	}
	st.cols = strings.Join(exprs, ", ")
	return st, grew, nil
}

// Schema implements cdc.Connector.
func (c *conn) Schema(ctx context.Context, table string) (*cdc.Schema, error) {
	if table != c.cfg.Table {
		return nil, cdc.Errorf(cdc.ErrTableNotFound, "this connector reads %s, not %s", c.cfg.Table, table)
	}
	if err := c.checkCDF(ctx); err != nil {
		return nil, err
	}
	st, err := c.refresh(ctx)
	if err != nil {
		return nil, err
	}
	return st.schema, nil
}

// Head implements cdc.Connector.
func (c *conn) Head(ctx context.Context) (cdc.Offset, error) {
	h, err := c.head(ctx)
	if err != nil {
		return nil, err
	}
	return Version(h), nil
}

// Distance implements cdc.Connector: the versions between two offsets.
func (c *conn) Distance(from, to cdc.Offset) int64 {
	a, ok1 := from.(Version)
	b, ok2 := to.(Version)
	if !ok1 || !ok2 || b <= a {
		return 0
	}
	return int64(b - a)
}

// CaughtUp implements cdc.Caughter.
func (c *conn) CaughtUp() cdc.Offset {
	if v := c.caught.get(); v >= 0 {
		return Version(v)
	}
	return nil
}

// Ack implements cdc.Connector. A Delta table keeps its log on a retention clock
// (delta.logRetentionDuration, delta.deletedFileRetentionDuration), not by what
// a consumer has read, so there is nothing to tell the server; the position is
// kept for resuming after a reconnect.
func (c *conn) Ack(_ context.Context, o cdc.Offset) error {
	v, ok := o.(Version)
	if !ok {
		return cdc.Errorf(cdc.ErrBadOffset, "%s is not a databricks offset", cdc.Format(o))
	}
	c.acked.raise(int64(v))
	return nil
}

// Close implements cdc.Connector.
func (c *conn) Close() error {
	c.closeOnce.Do(func() { _ = c.db.Close() })
	return nil
}

// Resumable implements cdc.Connector: the feed must be on, the table must have
// reached the offset, and the version after it must still be readable.
func (c *conn) Resumable(ctx context.Context, from cdc.Offset) error {
	v, ok := from.(Version)
	if !ok {
		return cdc.Errorf(cdc.ErrBadOffset, "%s is not a databricks offset", cdc.Format(from))
	}
	if err := c.checkCDF(ctx); err != nil {
		return err
	}
	h, err := c.head(ctx)
	if err != nil {
		return err
	}
	if int64(v) > h {
		return cdc.Errorf(cdc.ErrPositionUnavailable,
			"%s is ahead of the table's newest version %d: the table was dropped and created again, so its versions start over. Read the table again with snapshot \"when-needed\" or empty the target",
			cdc.Format(from), h)
	}
	if int64(v) == h {
		return nil
	}
	rows, err := c.db.QueryContext(ctx, c.tbl.probeSQL(int64(v)+1))
	if err != nil {
		return c.classify(ctx, "probing the change feed", err, false)
	}
	defer rows.Close()
	for rows.Next() {
	}
	if err := rows.Err(); err != nil {
		return c.classify(ctx, "probing the change feed", err, false)
	}
	return nil
}

// Snapshot implements cdc.Connector.
//
// The table is described, then its newest version v0 is read, then every row is
// read with VERSION AS OF v0. A Delta version is immutable, so the rows are the
// table as of one commit however long the read takes and however much is written
// meanwhile, and the stream starts at v0 + 1: no gap, no overlap. The
// description comes first so that every column it names exists at v0 (columns
// are only added, or the stream stops).
//
// A VACUUM that removes files of v0 while the copy runs ends it with
// CDC_SNAPSHOT_TOO_OLD (deletedFileRetentionDuration, 7 days by default, is the
// bound).
func (c *conn) Snapshot(ctx context.Context, table string) (frame.Stream, cdc.Offset, error) {
	if table != c.cfg.Table {
		return nil, nil, cdc.Errorf(cdc.ErrTableNotFound, "this connector reads %s, not %s", c.cfg.Table, table)
	}
	if err := c.checkCDF(ctx); err != nil {
		return nil, nil, err
	}
	st, err := c.refresh(ctx)
	if err != nil {
		return nil, nil, err
	}
	v0, err := c.head(ctx)
	if err != nil {
		return nil, nil, err
	}
	rows, err := c.db.QueryContext(ctx, c.tbl.snapshotSQL(st.cols, v0))
	if err != nil {
		return nil, nil, c.classify(ctx, "reading the table", err, true)
	}
	fields, types := st.schema.Fields, st.types
	stream := func(yield func(*frame.Frame, error) bool) {
		defer rows.Close()
		batch := frame.NewSized(fields, snapshotBatchRows)
		meter := c.cfg.NewRowMeter()
		raw := make([]any, len(fields))
		ptrs := make([]any, len(fields))
		for i := range raw {
			ptrs[i] = &raw[i]
		}
		row := make([]frame.Value, len(fields))
		for rows.Next() {
			if err := rows.Scan(ptrs...); err != nil {
				yield(nil, c.classify(ctx, "reading the table", err, true))
				return
			}
			for i, f := range fields {
				v, err := toValue(raw[i], f, types[i])
				if err != nil {
					yield(nil, err)
					return
				}
				row[i] = v
			}
			full, err := meter.Add(row)
			if err != nil {
				yield(nil, err)
				return
			}
			if err := batch.Append(row); err != nil {
				yield(nil, err)
				return
			}
			if full || batch.NumRows() >= snapshotBatchRows {
				if !yield(batch, nil) {
					return
				}
				batch = frame.NewSized(fields, snapshotBatchRows)
			}
		}
		if err := rows.Err(); err != nil {
			yield(nil, c.classify(ctx, "reading the table", err, true))
			return
		}
		if batch.NumRows() > 0 {
			yield(batch, nil)
		}
	}
	return stream, Version(v0), nil
}

// Stream implements cdc.Connector.
func (c *conn) Stream(ctx context.Context, from cdc.Offset) iter.Seq2[cdc.ChangeBatch, error] {
	return func(yield func(cdc.ChangeBatch, error) bool) {
		var start int64
		fromGiven := false
		if from != nil {
			v, ok := from.(Version)
			if !ok {
				yield(cdc.ChangeBatch{}, cdc.Errorf(cdc.ErrBadOffset, "%s is not a databricks offset", cdc.Format(from)))
				return
			}
			start, fromGiven = int64(v), true
			c.yielded.raise(start)
			c.acked.raise(start)
		}
		backoff := c.cfg.RetryMin
		for ctx.Err() == nil {
			progressed, err := c.session(ctx, start, fromGiven, yield)
			if ctx.Err() != nil {
				return
			}
			if err == nil {
				return // the consumer stopped
			}
			if cdc.IsFatal(err) {
				yield(cdc.ChangeBatch{}, err)
				return
			}
			if progressed {
				backoff = c.cfg.RetryMin
			}
			c.log.Warn("databricks query failed; retrying", "error", failure("stream", err).Error(), "after", backoff.String())
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			if backoff *= 2; backoff > c.cfg.RetryMax {
				backoff = c.cfg.RetryMax
			}
			// Resume from what the consumer has made durable; commits past it
			// that were already handed over are dropped by the session.
			if a := c.acked.get(); a >= 0 {
				start, fromGiven = a, true
			}
			if c.cfg.OnReconnect != nil {
				c.cfg.OnReconnect()
			}
		}
	}
}

var errConsumerStopped = errors.New("the consumer stopped")

// session runs one connection's worth of polling until it fails or the consumer
// stops.
func (c *conn) session(ctx context.Context, start int64, fromGiven bool, yield func(cdc.ChangeBatch, error) bool) (progressed bool, err error) {
	if err := c.checkCDF(ctx); err != nil {
		return false, err
	}
	batcher := cdc.NewBatcher(c.cfg.Batch)
	deliver := func(b cdc.ChangeBatch) bool {
		progressed = true
		c.yielded.raise(int64(b.End.(Version)))
		return yield(b, nil)
	}
	// stop flushes what is pending, then ends the stream with err.
	stop := func(e error) (bool, error) {
		if b, ok := batcher.Flush(); ok {
			if !deliver(b) {
				return progressed, nil
			}
		}
		return progressed, e
	}

	h, err := c.head(ctx)
	if err != nil {
		return false, err
	}
	pos := start
	if !fromGiven {
		// "The source's own position": the end of the log, or the commit before
		// the first one at or after the time a replay asks for.
		pos = h
		if !c.cfg.StartAfter.IsZero() {
			if pos, err = c.versionAtTime(ctx, c.cfg.StartAfter, h); err != nil {
				return false, err
			}
		}
	}
	if pos > h {
		return false, cdc.Errorf(cdc.ErrPositionUnavailable,
			"%s is ahead of the table's newest version %d: the table was dropped and created again, so its versions start over",
			cdc.Format(Version(pos)), h)
	}
	for {
		if h, err = c.head(ctx); err != nil {
			if ctx.Err() != nil {
				return progressed, nil
			}
			return progressed, err
		}
		if h < pos {
			return stop(cdc.Errorf(cdc.ErrPositionUnavailable,
				"the table's newest version %d is behind the stream's position %s: the table was dropped and created again, so its versions start over",
				h, cdc.Format(Version(pos))))
		}
		if h > pos {
			// The newest version is read first and the table described after
			// it, so every column added up to h is in the select list.
			st, rerr := c.refresh(ctx)
			if rerr != nil {
				if ctx.Err() != nil {
					return progressed, nil
				}
				if cdc.IsFatal(rerr) {
					return stop(rerr)
				}
				return progressed, rerr
			}
			for pos < h {
				hi := min(h, pos+maxVersionsPerQuery)
				if rerr := c.readRange(ctx, st, pos+1, hi, batcher, deliver); rerr != nil {
					if ctx.Err() != nil || errors.Is(rerr, errConsumerStopped) {
						return progressed, nil
					}
					rerr = c.classify(ctx, "reading the change feed", rerr, false)
					if cdc.IsFatal(rerr) {
						return stop(rerr)
					}
					return progressed, rerr
				}
				pos = hi
			}
		}
		if b, due := batcher.Due(time.Now()); due {
			if !deliver(b) {
				return progressed, nil
			}
		}
		if _, pending := batcher.Deadline(); !pending && pos >= 0 {
			c.caught.raise(pos)
		}
		wait := c.poll
		if dl, ok := batcher.Deadline(); ok {
			if d := time.Until(dl); d < wait {
				wait = max(d, 0)
			}
		}
		select {
		case <-ctx.Done():
			return progressed, nil
		case <-time.After(wait):
		}
		if b, due := batcher.Due(time.Now()); due {
			if !deliver(b) {
				return progressed, nil
			}
		}
	}
}

// readRange reads the changes of versions [lo, hi], assembles commits and feeds
// them to the batcher. hi is a version the table already has, so every commit in
// the range is complete when the rows run out.
func (c *conn) readRange(ctx context.Context, st *state, lo, hi int64, batcher *cdc.Batcher, deliver func(cdc.ChangeBatch) bool) error {
	rows, err := c.db.QueryContext(ctx, c.tbl.changesSQL(st.cols, lo, hi))
	if err != nil {
		return err
	}
	defer rows.Close()

	n := len(st.schema.Fields)
	raw := make([]any, n+3)
	ptrs := make([]any, n+3)
	for i := range raw {
		ptrs[i] = &raw[i]
	}
	asm := newAssembler(c.cfg.Table, st.schema)
	asm.mem = c.cfg.Memory
	feed := func(tx *cdc.Tx) bool {
		if tx == nil {
			return true
		}
		if int64(tx.End.(Version)) <= c.yielded.get() {
			return true // handed over before a retry
		}
		if !c.cfg.StartAfter.IsZero() && tx.CommitTime.Before(c.cfg.StartAfter) {
			return true
		}
		for _, b := range batcher.Add(*tx, st.schema, time.Now()) {
			if !deliver(b) {
				return false
			}
		}
		return true
	}
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return err
		}
		r := changeRow{Type: asString(raw[n]), Values: make([]frame.Value, n)}
		var ok bool
		if r.Version, ok = asInt64(raw[n+1]); !ok {
			return cdc.Errorf(cdc.ErrProtocol, "%s: a _commit_version that is not a number", c.cfg.Table)
		}
		if r.Commit, ok = asTime(raw[n+2]); !ok {
			r.Commit = time.Now().UTC()
		}
		for i := 0; i < n; i++ {
			v, err := toValue(raw[i], st.schema.Fields[i], st.types[i])
			if err != nil {
				return err
			}
			r.Values[i] = v
		}
		tx, err := asm.add(r)
		if err != nil {
			return err
		}
		if !feed(tx) {
			return errConsumerStopped
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	tx, err := asm.flush()
	if err != nil {
		return err
	}
	if !feed(tx) {
		return errConsumerStopped
	}
	return nil
}
