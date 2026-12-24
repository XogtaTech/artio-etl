package changetable

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"math/big"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/sources"
)

const (
	snapshotBatchRows = 8192
	defaultPoll       = time.Second
	minPoll           = 50 * time.Millisecond
	// maxIdleWait bounds the idle backoff, so a quiet table is still noticed
	// within seconds.
	maxIdleWait = 5 * time.Second
	// schemaEvery is how many polls pass between looks at the change table's
	// columns. A column added or dropped is noticed at most this many polls
	// (and never less than a second or two) after it happens.
	schemaEvery = 20
)

type conn struct {
	cfg  cdc.Config
	log  *slog.Logger
	lay  layout
	dial dialect
	poll time.Duration
	db   *sql.DB
	// ignoreNew is onNewColumn "ignore": a column added to the change table
	// after the stream started is not read.
	ignoreNew bool

	mu       sync.Mutex // guards the fields below
	prepared bool
	m        *meta
	baseline map[string]bool
	version  int

	acked, yielded, caught seqCell
	pending                int64 // rows past the acked offset at the last Head
	pendingFrom            Offset
	closeOnce              sync.Once
}

// seqCell is an offset several goroutines read and raise.
type seqCell struct {
	mu sync.Mutex
	v  Offset
}

func (c *seqCell) get() Offset { c.mu.Lock(); defer c.mu.Unlock(); return c.v }

func (c *seqCell) raise(o Offset) {
	c.mu.Lock()
	if c.v.IsZero() || (o.k == c.v.k && o.Compare(c.v) > 0) {
		c.v = o
	}
	c.mu.Unlock()
}

// open reads the driver's settings from cfg.Options and prepares the
// connection; nothing is read until a method needs it.
func open(cfg cdc.Config) (cdc.Connector, error) {
	lay, err := resolveLayout(cfg.Options)
	if err != nil {
		return nil, err
	}
	if lay.baseTable == "" {
		lay.baseTable = cfg.Table
	}
	if lay.changeTable != "" {
		if err := checkName(lay.changeTable); err != nil {
			return nil, err
		}
	}
	if err := checkName(lay.baseTable); err != nil {
		return nil, err
	}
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
	driverName, target, err := sources.SQLTarget(cfg.Connection)
	if err != nil {
		return nil, err
	}
	dial := dialectFor(driverName)
	if d, ok := odbcDialect(sources.ODBCFlavour(cfg.Connection)); ok && driverName == "odbc" {
		dial = d
	}
	db, err := sql.Open(driverName, target)
	if err != nil {
		return nil, cdc.Errorf("CONNECTION_UNAVAILABLE", "invalid connection configuration")
	}
	db.SetMaxOpenConns(4)
	db.SetConnMaxLifetime(30 * time.Minute)
	return &conn{
		cfg: cfg, log: cfg.Log.With("block", cfg.Block, "table", cfg.Table), lay: lay, dial: dial,
		poll: poll, db: db, ignoreNew: onNew == "ignore",
	}, nil
}

func checkName(name string) error {
	for _, p := range strings.Split(name, ".") {
		if p == "" || strings.ContainsAny(p, "\"'`;()[] \t\r\n") {
			return cdc.Errorf(cdc.ErrOptionInvalid, "%q is not a table name this driver will put in a query; a qualified name is schema.table without quotes, spaces or brackets", name)
		}
	}
	return nil
}

var urlInText = regexp.MustCompile(`[a-z][a-z0-9+.-]*://\S+`)

// failure turns a driver error into one that never carries the connection
// string or a row.
func failure(what string, err error) error {
	if err == nil {
		return nil
	}
	if cdc.IsFatal(err) {
		return err
	}
	if errors.Is(err, context.Canceled) {
		return fmt.Errorf("%s: %w", what, context.Canceled)
	}
	return fmt.Errorf("%s: %s", what, urlInText.ReplaceAllString(err.Error(), "(connection string withheld)"))
}

// missingObject reads a driver error as "that table does not exist".
func missingObject(err error) bool {
	m := strings.ToLower(err.Error())
	for _, s := range []string{"does not exist", "doesn't exist", "invalid object name", "42p01", "sql0204n", "object not found", "no such table", "table or view not found", "not found"} {
		if strings.Contains(m, s) {
			return true
		}
	}
	return false
}

// prepare resolves the change table (from the register when the layout is
// db2-sqlrep and the document does not name it) and reads its columns. It is
// idempotent.
func (c *conn) prepare(ctx context.Context) error {
	if c.prepared {
		return nil
	}
	if c.lay.db2 {
		if err := c.checkRegister(ctx); err != nil {
			return err
		}
	}
	return c.refresh(ctx, true)
}

// refresh describes the change table and rebuilds the meta. On first it
// records the baseline; later it compares with the meta in use and reports a
// typed error for what the stream cannot continue through.
func (c *conn) refresh(ctx context.Context, first bool) error {
	cols, err := describe(ctx, c.db, c.dial, c.lay.changeTable)
	if err != nil {
		if missingObject(err) {
			return cdc.Errorf(cdc.ErrTableNotFound, "the change table %s does not exist or is not readable by this login: %s", c.lay.changeTable, failure("describe", err))
		}
		return failure("reading the change table's columns", err)
	}
	if !first && c.m != nil {
		for _, f := range c.m.schema.Fields {
			if find(cols, f.Name) >= 0 {
				continue
			}
			if contains(c.cfg.Keys, f.Name) {
				return cdc.Errorf(cdc.ErrKeyDropped, "the key column %q was dropped from the change table %s", f.Name, c.lay.changeTable)
			}
			if _, declared := c.cfg.Declared[f.Name]; declared {
				return cdc.Errorf(cdc.ErrColumnDropped, "column %q, which the block projects, was dropped from the change table %s; the stream stops rather than write nulls into a column the document says it carries", f.Name, c.lay.changeTable)
			}
		}
	}
	var baseline map[string]bool
	if c.ignoreNew && c.baseline != nil {
		baseline = c.baseline
	}
	version := c.version
	if first && version == 0 {
		version = 1
	}
	m, err := c.buildMeta(cols, baseline, version)
	if err != nil {
		return err
	}
	if first || c.m == nil {
		if c.baseline == nil {
			c.baseline = map[string]bool{}
			for _, f := range m.schema.Fields {
				c.baseline[f.Name] = true
			}
		}
		c.m, c.version, c.prepared = m, version, true
		return nil
	}
	changed, err := c.diffMeta(c.m, m)
	if err != nil {
		return err
	}
	if changed {
		c.version++
		c.log.Info("the change table's columns changed", "version", c.version, "columns", columnList(m.cols))
	}
	// Always the fresh meta: its columns are the shape a poll is compared with
	// (a column the stream ignores still changes it).
	m.schema.Version = c.version
	c.m = m
	return nil
}

// Schema implements cdc.Connector.
func (c *conn) Schema(ctx context.Context, table string) (*cdc.Schema, error) {
	if table != c.cfg.Table {
		return nil, cdc.Errorf(cdc.ErrTableNotFound, "this connector reads %s, not %s", c.cfg.Table, table)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.prepare(ctx); err != nil {
		return nil, err
	}
	if err := c.refresh(ctx, false); err != nil {
		return nil, err
	}
	return c.m.schema, nil
}

// meta returns the current meta.
func (c *conn) meta() *meta {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.m
}

// Head implements cdc.Connector: the highest sequence value in the change
// table, and the rows past what the consumer has made durable.
func (c *conn) Head(ctx context.Context) (cdc.Offset, error) {
	m := c.meta()
	if m == nil {
		return nil, nil
	}
	seq := c.dial.quote(m.cols[m.seq].Name)
	var raw any
	if err := c.db.QueryRowContext(ctx, "SELECT MAX("+seq+") FROM "+c.dial.qualified(c.lay.changeTable)).Scan(&raw); err != nil { // nosemgrep: go.lang.security.audit.database.string-formatted-query.string-formatted-query -- identifiers are quoted by dial.quote/dial.qualified; values are bound
		return nil, failure("reading the change table's end", err)
	}
	if raw == nil {
		return nil, nil
	}
	head, err := offsetOf(m.seqKind, raw)
	if err != nil {
		return nil, err
	}
	if m.seqKind != kindTime {
		from := c.acked.get()
		if from.IsZero() {
			from = floorOf(m.seqKind)
		}
		var n int64
		if err := c.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+c.dial.qualified(c.lay.changeTable)+" WHERE "+seq+" > "+c.dial.param(1), from.bind()).Scan(&n); err == nil {
			c.mu.Lock()
			c.pending, c.pendingFrom = n, from
			c.mu.Unlock()
		}
	}
	return head, nil
}

// Distance implements cdc.Connector: change rows between two offsets (the
// rows past the committed offset when it is asked of that one, which is how
// the runner uses it), or seconds for a timestamp sequence. It is 0 exactly
// when the offsets are equal.
func (c *conn) Distance(from, to cdc.Offset) int64 {
	a, ok1 := from.(Offset)
	b, ok2 := to.(Offset)
	if !ok1 || !ok2 || a.k != b.k || b.Compare(a) <= 0 {
		return 0
	}
	switch a.k {
	case kindTime:
		return max(1, int64(b.tm.Sub(a.tm)/time.Second))
	}
	c.mu.Lock()
	n, pf := c.pending, c.pendingFrom
	c.mu.Unlock()
	if !pf.IsZero() && pf.k == a.k && pf.Compare(a) == 0 && n > 0 {
		return n
	}
	if a.k == kindNum {
		d := new(big.Int).Sub(b.num, a.num)
		if d.IsInt64() {
			return max(1, d.Int64())
		}
	}
	return 1
}

// CaughtUp implements cdc.Caughter.
func (c *conn) CaughtUp() cdc.Offset {
	if o := c.caught.get(); !o.IsZero() {
		return o
	}
	return nil
}

// Ack implements cdc.Connector. The change table is pruned by its owner (the
// capture's pruning, the customer's purge job), never by this driver, so there
// is nothing to tell the database; the position is kept for resuming after a
// reconnect.
func (c *conn) Ack(_ context.Context, o cdc.Offset) error {
	p, ok := o.(Offset)
	if !ok {
		return cdc.Errorf(cdc.ErrBadOffset, "%s is not a changetable offset", cdc.Format(o))
	}
	c.acked.raise(p)
	return nil
}

// Close implements cdc.Connector.
func (c *conn) Close() error {
	c.closeOnce.Do(func() { _ = c.db.Close() })
	return nil
}

// Resumable implements cdc.Connector: the change table must still hold the
// rows after from. With an integer sequence that is dense (no gaps, which an
// identity or a sequence cache can break) the check is exact: the lowest
// sequence still held must not be above from+1. A timestamp or binary
// sequence has no "next", so a pruned range cannot be told from a quiet one
// and the check only refuses an offset of the wrong kind.
func (c *conn) Resumable(ctx context.Context, from cdc.Offset) error {
	o, ok := from.(Offset)
	if !ok {
		return cdc.Errorf(cdc.ErrBadOffset, "%s is not a changetable offset", cdc.Format(from))
	}
	c.mu.Lock()
	err := c.prepare(ctx)
	m := c.m
	c.mu.Unlock()
	if err != nil {
		return err
	}
	if o.k != m.seqKind {
		return cdc.Errorf(cdc.ErrBadOffset, "%s is %s but the sequence column %s is %s; the change table's sequence changed type, so the offset cannot be compared", cdc.Format(from), o.k, m.cols[m.seq].Name, m.seqKind)
	}
	if o.k != kindNum {
		return nil
	}
	seq := c.dial.quote(m.cols[m.seq].Name)
	var raw any
	if err := c.db.QueryRowContext(ctx, "SELECT MIN("+seq+") FROM "+c.dial.qualified(c.lay.changeTable)).Scan(&raw); err != nil { // nosemgrep: go.lang.security.audit.database.string-formatted-query.string-formatted-query -- identifiers are quoted by dial.quote/dial.qualified; values are bound
		return failure("reading the change table's start", err)
	}
	if raw == nil {
		return nil // empty: nothing pruned that a quiet table cannot also explain
	}
	lowest, err := offsetOf(m.seqKind, raw)
	if err != nil {
		return err
	}
	if pruned(o, lowest) {
		return cdc.Errorf(cdc.ErrPositionUnavailable,
			"%s is before the lowest sequence %s the change table %s still holds: the rows after it were pruned (by the capture's pruning or the customer's purge). "+
				"Read the table again with snapshot \"when-needed\" or empty the target", cdc.Format(from), lowest.Payload(), c.lay.changeTable)
	}
	return nil
}

// pruned says the change table's lowest sequence is above the one after the
// offset, so rows the stream has not read are gone. Only an integer sequence
// has a next value to compare with.
func pruned(offset, lowest Offset) bool {
	if offset.k != kindNum || lowest.k != kindNum || offset.num.String() == floorNum {
		return false // the floor is where an empty table starts, not a row that could have been pruned
	}
	return lowest.Compare(offset.next()) > 0
}

// Rebase implements cdc.Rebaser: a time offset written before v1.7.5 as the
// instant it stood for.
//
// Those versions read a MySQL TIMESTAMP in the server's own zone and wrote the
// wall clock as if it were UTC. On a server east of UTC the text is hours
// ahead of what was read, and taking it at its word would skip those hours. A
// wall clock that a change to winter time makes happen twice is read as the
// first of the two: rows are read again, which the merge absorbs, rather than
// skipped.
func (c *conn) Rebase(ctx context.Context, from cdc.Offset) (cdc.Offset, error) {
	o, ok := from.(Offset)
	if !ok || !o.legacy {
		return from, nil
	}
	c.mu.Lock()
	err := c.prepare(ctx)
	m := c.m
	c.mu.Unlock()
	if err != nil {
		return nil, err
	}
	now := Offset{k: kindTime, tm: o.tm}
	if o.Compare(floorOf(kindTime)) == 0 {
		return now, nil
	}
	if c.dial.name == "mysql" && m.cols[m.seq].Type == "TIMESTAMP" {
		const wall = "2006-01-02 15:04:05.999999"
		var a, b sql.NullTime
		if err := c.db.QueryRowContext(ctx, `SELECT CONVERT_TZ(CAST(? AS DATETIME(6)), @@global.time_zone, '+00:00'), CONVERT_TZ(CAST(? AS DATETIME(6)), @@global.time_zone, '+00:00')`,
			o.tm.Format(wall), o.tm.Add(-time.Hour).Format(wall)).Scan(&a, &b); err != nil {
			return nil, failure("restating the committed offset in UTC", err)
		}
		if !a.Valid || !b.Valid {
			return nil, cdc.Errorf(cdc.ErrBadOffset, "%s was written in the server's time zone, which the server cannot convert from (its time zone tables are not loaded, "+
				"or the time is outside what a TIMESTAMP holds)", cdc.Format(from))
		}
		now.tm = a.Time
		if first := b.Time.Add(time.Hour); first.Before(now.tm) {
			now.tm = first
		}
	}
	return now, nil
}

// beginSnapshot begins transaction at the strongest snapshot level
// the database gives, warning when it has to fall back.
func (c *conn) beginSnapshot(ctx context.Context) (*sql.Tx, error) {
	levels := c.dial.isolation
	if c.dial.name == "sqlserver" {
		var state int
		if err := c.db.QueryRowContext(ctx, `SELECT snapshot_isolation_state FROM sys.databases WHERE name = DB_NAME()`).Scan(&state); err == nil && state == 0 {
			levels = []sql.IsolationLevel{sql.LevelSerializable}
			c.log.Warn("ALLOW_SNAPSHOT_ISOLATION is off: the snapshot is read under SERIALIZABLE, which blocks writers to the table until it is read. " +
				"Run: ALTER DATABASE CURRENT SET ALLOW_SNAPSHOT_ISOLATION ON")
		}
	}
	if c.dial.isolationNote != "" {
		c.log.Warn(c.dial.isolationNote)
	}
	var last error
	for i, lvl := range levels {
		tx, err := c.db.BeginTx(ctx, &sql.TxOptions{Isolation: lvl})
		if err == nil {
			if i > 0 {
				c.log.Warn("the database refused the snapshot isolation level; reading the snapshot under a stronger one that can block writers", "level", lvl.String())
			}
			return tx, nil
		}
		last = err
	}
	return nil, failure("snapshot transaction", last)
}

// Snapshot implements cdc.Connector.
//
// Inside one transaction at the strongest snapshot isolation the database has
// (REPEATABLE READ, SNAPSHOT, or SERIALIZABLE with a warning), the first
// statement reads MAX(sequence) of the change table, and the next reads the
// base table. The stream then starts after that mark.
//
// The race, honestly. The change table's sequence is the capture's commit
// order. For a change table filled in the same transaction as the base table
// (a trigger), the transaction's snapshot fixes both reads at one instant, so
// the base rows are exactly the effect of the change rows up to the mark, and
// a change that commits later has a higher sequence provided the sequence is
// assigned in commit order (the trigger templates make it so; a sequence
// assigned before commit lets a slow transaction commit a row below the mark,
// and that row is lost). For a change table filled after the base table
// commits (DB2 SQL Replication's capture reads the log asynchronously), the
// base table can show a change whose change row is not written yet: the mark
// is read first, so that change row has a sequence above it and arrives on
// the stream, where the merge applies it over a row that already holds it. The
// overlap is idempotent per key, and a key can move through an older value
// and back to the newest within the replay before the target converges.
func (c *conn) Snapshot(ctx context.Context, table string) (frame.Stream, cdc.Offset, error) {
	if table != c.cfg.Table {
		return nil, nil, cdc.Errorf(cdc.ErrTableNotFound, "this connector reads %s, not %s", c.cfg.Table, table)
	}
	c.mu.Lock()
	err := c.prepare(ctx)
	m := c.m
	c.mu.Unlock()
	if err != nil {
		return nil, nil, err
	}
	// The base table must have the columns the schema reads.
	if _, err := describe(ctx, c.db, c.dial, c.lay.baseTable); err != nil {
		if missingObject(err) {
			return nil, nil, cdc.Errorf(cdc.ErrTableNotFound, "the base table %s does not exist or is not readable by this login", c.lay.baseTable)
		}
		return nil, nil, failure("reading the base table's columns", err)
	}
	tx, err := c.beginSnapshot(ctx)
	if err != nil {
		return nil, nil, err
	}
	var raw any
	seq := c.dial.quote(m.cols[m.seq].Name)
	if err := tx.QueryRowContext(ctx, "SELECT MAX("+seq+") FROM "+c.dial.qualified(c.lay.changeTable)).Scan(&raw); err != nil {
		_ = tx.Rollback()
		return nil, nil, failure("reading the change table's end", err)
	}
	mark := floorOf(m.seqKind)
	if raw != nil {
		if mark, err = offsetOf(m.seqKind, raw); err != nil {
			_ = tx.Rollback()
			return nil, nil, err
		}
	}
	rows, err := tx.QueryContext(ctx, m.baseSQL)
	if err != nil {
		_ = tx.Rollback()
		if missingObject(err) {
			return nil, nil, cdc.Errorf(cdc.ErrColumnNotFound, "the base table %s lacks a column the change table carries: %s", c.lay.baseTable, failure("reading the table", err))
		}
		return nil, nil, failure("reading the table", err)
	}
	fields, types := m.schema.Fields, m.types
	stream := func(yield func(*frame.Frame, error) bool) {
		defer func() {
			_ = rows.Close()
			_ = tx.Rollback()
		}()
		batch := frame.NewSized(fields, snapshotBatchRows)
		meter := c.cfg.NewRowMeter()
		vals := make([]any, len(fields))
		ptrs := make([]any, len(fields))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		row := make([]frame.Value, len(fields))
		for rows.Next() {
			if err := rows.Scan(ptrs...); err != nil {
				yield(nil, failure("reading the table", err))
				return
			}
			for i, f := range fields {
				v, err := toValue(vals[i], f, types[i])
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
			yield(nil, failure("reading the table", err))
			return
		}
		if batch.NumRows() > 0 {
			yield(batch, nil)
		}
	}
	return stream, mark, nil
}

// Stream implements cdc.Connector.
func (c *conn) Stream(ctx context.Context, from cdc.Offset) iter.Seq2[cdc.ChangeBatch, error] {
	return func(yield func(cdc.ChangeBatch, error) bool) {
		var start Offset
		fromGiven, inclusive := false, false
		if from != nil {
			o, ok := from.(Offset)
			if !ok {
				yield(cdc.ChangeBatch{}, cdc.Errorf(cdc.ErrBadOffset, "%s is not a changetable offset", cdc.Format(from)))
				return
			}
			start, fromGiven = o, true
			c.yielded.raise(o)
			c.acked.raise(o)
		}
		backoff := c.cfg.RetryMin
		for ctx.Err() == nil {
			progressed, err := c.session(ctx, start, fromGiven, inclusive, yield)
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
			c.log.Warn("the connection was lost; reconnecting", "error", failure("stream", err).Error(), "after", backoff.String())
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			if backoff *= 2; backoff > c.cfg.RetryMax {
				backoff = c.cfg.RetryMax
			}
			if a := c.acked.get(); !a.IsZero() {
				start, fromGiven, inclusive = a, true, false
			}
			if c.cfg.OnReconnect != nil {
				c.cfg.OnReconnect()
			}
		}
	}
}

var errConsumerStopped = errors.New("the consumer stopped")

// startPosition is where a stream with no offset begins: the end of the change
// table, or the first row at or after the replay time.
func (c *conn) startPosition(ctx context.Context, m *meta) (pos Offset, inclusive bool, err error) {
	seq := c.dial.quote(m.cols[m.seq].Name)
	tbl := c.dial.qualified(c.lay.changeTable)
	if !c.cfg.StartAfter.IsZero() {
		col := ""
		switch {
		case m.ts >= 0:
			col = c.dial.quote(m.cols[m.ts].Name)
		case m.seqKind == kindTime:
			col = seq
		default:
			return Offset{}, false, cdc.Errorf(cdc.ErrOptionInvalid,
				"a replay from a time needs a commit-time column: name tsColumn, or use a timestamp sequence (this change table's sequence is %s)", m.seqKind)
		}
		var raw any
		if err := c.db.QueryRowContext(ctx, "SELECT MIN("+seq+") FROM "+tbl+" WHERE "+col+" >= "+c.dial.param(1), c.cfg.StartAfter.UTC()).Scan(&raw); err != nil {
			return Offset{}, false, failure("mapping a time to a position", err)
		}
		if raw != nil {
			o, err := offsetOf(m.seqKind, raw)
			return o, true, err
		}
	}
	var raw any
	if err := c.db.QueryRowContext(ctx, "SELECT MAX("+seq+") FROM "+tbl).Scan(&raw); err != nil { // nosemgrep: go.lang.security.audit.database.string-formatted-query.string-formatted-query -- identifiers are quoted by dial.quote/dial.qualified; values are bound
		return Offset{}, false, failure("reading the change table's end", err)
	}
	if raw == nil {
		return floorOf(m.seqKind), false, nil
	}
	o, err := offsetOf(m.seqKind, raw)
	return o, false, err
}

// session runs one connection's worth of polling until it fails or the
// consumer stops.
func (c *conn) session(ctx context.Context, start Offset, fromGiven, inclusive bool, yield func(cdc.ChangeBatch, error) bool) (progressed bool, err error) {
	c.mu.Lock()
	err = c.prepare(ctx)
	m := c.m
	c.mu.Unlock()
	if err != nil {
		return false, err
	}
	if fromGiven {
		if rerr := c.Resumable(ctx, start); rerr != nil {
			return false, rerr
		}
	}
	batcher := cdc.NewBatcher(c.cfg.Batch)
	deliver := func(b cdc.ChangeBatch) bool {
		progressed = true
		if e, ok := b.End.(Offset); ok {
			c.yielded.raise(e)
		}
		return yield(b, nil)
	}
	stop := func(e error) (bool, error) {
		if b, ok := batcher.Flush(); ok {
			if !deliver(b) {
				return progressed, nil
			}
		}
		return progressed, e
	}

	pos := start
	if !fromGiven {
		if pos, inclusive, err = c.startPosition(ctx, m); err != nil {
			return false, err
		}
	}
	idle, polls, shapeRetries := 0, 0, 0
	for {
		if polls > 0 && polls%schemaEvery == 0 {
			c.mu.Lock()
			rerr := c.refresh(ctx, false)
			m = c.m
			c.mu.Unlock()
			if rerr != nil {
				if cdc.IsFatal(rerr) {
					return stop(rerr)
				}
				return progressed, rerr
			}
		}
		polls++
		n, last, rerr := c.readNew(ctx, m, pos, inclusive, batcher, deliver)
		if errors.Is(rerr, errShapeChanged) {
			if shapeRetries++; shapeRetries > 3 {
				return progressed, fmt.Errorf("the change table's columns keep changing between reads")
			}
			// Read the columns again and poll again from the same position:
			// nothing was read with the old shape.
			c.mu.Lock()
			serr := c.refresh(ctx, false)
			m = c.m
			c.mu.Unlock()
			if serr != nil {
				if cdc.IsFatal(serr) {
					return stop(serr)
				}
				return progressed, serr
			}
			continue
		}
		if rerr != nil {
			if ctx.Err() != nil || errors.Is(rerr, errConsumerStopped) {
				return progressed, nil
			}
			if cdc.IsFatal(rerr) {
				return stop(rerr)
			}
			// A failed read may be a column that went away: look at the table's
			// shape before treating it as a lost connection.
			c.mu.Lock()
			serr := c.refresh(ctx, false)
			m = c.m
			c.mu.Unlock()
			if serr != nil && cdc.IsFatal(serr) {
				return stop(serr)
			}
			return progressed, rerr
		}
		shapeRetries = 0
		if n > 0 {
			pos, inclusive = last, false
			idle = 0
		} else {
			idle++
		}
		if b, due := batcher.Due(time.Now()); due {
			if !deliver(b) {
				return progressed, nil
			}
		}
		if _, pending := batcher.Deadline(); !pending && !pos.IsZero() {
			c.caught.raise(pos)
		}

		wait := c.poll
		switch {
		case idle > 20:
			wait *= 4
		case idle > 5:
			wait *= 2
		}
		if wait > maxIdleWait && wait > c.poll {
			wait = max(maxIdleWait, c.poll)
		}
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

// errShapeChanged says a poll met a change table whose columns are not the
// ones the connector built its schema from. The rows are not read with the
// stale shape: the connector reads the table's columns again and polls again
// from the same position.
var errShapeChanged = errors.New("the change table's columns changed")

// sameShape says a poll's result has the columns the meta was built from.
func sameShape(m *meta, names []string, types []*sql.ColumnType) bool {
	if len(names) != len(m.cols) {
		return false
	}
	for i, c := range m.cols {
		if names[i] != c.Name || strings.ToUpper(types[i].DatabaseTypeName()) != c.Type {
			return false
		}
	}
	return true
}

// readNew reads every change row after pos in one statement, which is one
// consistent view of the table: the rows of a transaction that committed
// before the statement began are all in it, so the last transaction in the
// result is complete. It returns the rows read and the sequence of the last.
func (c *conn) readNew(ctx context.Context, m *meta, pos Offset, inclusive bool, batcher *cdc.Batcher, deliver func(cdc.ChangeBatch) bool) (int, Offset, error) {
	query := m.pollSQL
	if inclusive {
		query = m.pollSQLFirst
	}
	rows, err := c.db.QueryContext(ctx, query, pos.bind())
	if err != nil {
		if strings.Contains(err.Error(), "cached plan must not change result type") {
			return 0, Offset{}, errShapeChanged // pgx: the table was altered under its cached statement
		}
		return 0, Offset{}, failure("polling the change table", err)
	}
	defer rows.Close()
	names, err := rows.Columns()
	if err != nil {
		return 0, Offset{}, failure("polling the change table", err)
	}
	ctypes, err := rows.ColumnTypes()
	if err != nil {
		return 0, Offset{}, failure("polling the change table", err)
	}
	if !sameShape(m, names, ctypes) {
		return 0, Offset{}, errShapeChanged
	}

	nData := len(m.data)
	raw := make([]any, len(m.cols))
	ptrs := make([]any, len(raw))
	for i := range raw {
		ptrs[i] = &raw[i]
	}
	keyIdx := make([]int, 0, len(c.cfg.Keys))
	for _, name := range c.cfg.Keys {
		keyIdx = append(keyIdx, m.schema.FieldIndex(name))
	}

	asm := newAssembler(c.cfg.Table, m.schema, m.tx >= 0)
	asm.buf = cdc.NewTxBuffer(c.cfg.Memory)
	count := 0
	var last Offset
	yielded := c.yielded.get()
	feed := func(tx *cdc.Tx) bool {
		if tx == nil {
			return true
		}
		if e := tx.End.(Offset); !yielded.IsZero() && e.Compare(yielded) <= 0 {
			return true // handed over before a reconnect
		}
		if !c.cfg.StartAfter.IsZero() && tx.CommitTime.Before(c.cfg.StartAfter) {
			return true
		}
		for _, b := range batcher.Add(*tx, m.schema, time.Now()) {
			if !deliver(b) {
				return false
			}
		}
		return true
	}
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return count, last, failure("reading a change row", err)
		}
		seq, err := offsetOf(m.seqKind, raw[m.seq])
		if err != nil {
			return count, last, err
		}
		code := textOf(raw[m.op])
		class, ok := c.lay.classify(code)
		if !ok {
			return count, last, cdc.Errorf(cdc.ErrBadValue, "%s: the operation code %q at %s is not one of the codes the document maps (insert, update, delete)", c.lay.changeTable, code, seq)
		}
		r := changeRow{Seq: seq, Class: class, Values: make([]frame.Value, nData)}
		if m.tx >= 0 {
			r.Tx = txKeyOf(raw[m.tx])
		}
		switch {
		case m.ts >= 0:
			if t, ok := raw[m.ts].(time.Time); ok {
				r.Commit = t.UTC()
			}
		case m.seqKind == kindTime:
			r.Commit = seq.tm
		}
		if r.Commit.IsZero() {
			r.Commit = time.Now().UTC()
		}
		for i := 0; i < nData; i++ {
			v, err := toValue(raw[m.data[i]], m.schema.Fields[i], m.types[i])
			if err != nil {
				return count, last, err
			}
			r.Values[i] = v
		}
		if class == classUpdate && m.hasBefore {
			before := make([]frame.Value, nData)
			anyKey := false
			for i := 0; i < nData; i++ {
				if m.before[i] < 0 {
					before[i] = frame.NullOf(m.schema.Fields[i].Kind)
					continue
				}
				v, err := toValue(raw[m.before[i]], m.schema.Fields[i], m.types[i])
				if err != nil {
					return count, last, err
				}
				before[i] = v
			}
			for _, ki := range keyIdx {
				if ki >= 0 && !before[ki].Null {
					anyKey = true
				}
			}
			if anyKey {
				r.Before = before
			}
		}
		count++
		last = seq
		tx, err := asm.add(r)
		if err != nil {
			return count, last, err
		}
		if !feed(tx) {
			return count, last, errConsumerStopped
		}
	}
	if err := rows.Err(); err != nil {
		return count, last, failure("reading a change row", err)
	}
	tx, err := asm.flush()
	if err != nil {
		return count, last, err
	}
	if !feed(tx) {
		return count, last, errConsumerStopped
	}
	return count, last, nil
}
