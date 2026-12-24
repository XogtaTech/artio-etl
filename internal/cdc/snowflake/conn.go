package snowflake

import (
	"context"
	"database/sql"
	"errors"
	"iter"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/memory"
	"github.com/xogtatech/artio-etl/internal/sources"
)

const (
	snapshotBatchRows = 8192
	// defaultPoll is how often CHANGES is polled. Ten seconds and not the
	// one second the log-reading drivers use: every poll is a query on a
	// warehouse, which Snowflake bills by the second the warehouse is running
	// (with a 60 second minimum each time it resumes), so a fast poll is a
	// bill, not just load. See docs/CDC.md for the trade-off.
	defaultPoll = 10 * time.Second
	minPoll     = time.Second
)

type offsetCell struct {
	mu sync.Mutex
	v  Offset
}

func (c *offsetCell) get() Offset { c.mu.Lock(); defer c.mu.Unlock(); return c.v }

func (c *offsetCell) raise(o Offset) {
	c.mu.Lock()
	if o.T.After(c.v.T) {
		c.v = o
	}
	c.mu.Unlock()
}

// shape is the table's columns as the stream reads them.
type shape struct {
	schema *cdc.Schema
	types  []colType // aligned to schema.Fields
	cols   string    // the select list
	keyIdx []int     // positions of the key in schema.Fields
}

type conn struct {
	cfg    cdc.Config
	log    *slog.Logger
	schema string // of the table, as the document wrote it
	table  string
	poll   time.Duration
	onNew  bool
	db     *sql.DB

	mu       sync.Mutex // guards the fields below
	tbl      tableInfo
	cur      *shape
	version  int
	spell    map[string]string // upper-case column name -> the spelling the document uses
	warehsOK bool

	acked, yielded, caught offsetCell
	closeOnce              sync.Once
}

// open reads the driver's settings from cfg.Options: pollInterval and
// onNewColumn, both optional.
func open(cfg cdc.Config) (cdc.Connector, error) {
	dsn, err := sources.SnowflakeDSN(cfg.Connection)
	if err != nil {
		return nil, err
	}
	db, err := sql.Open("snowflake", dsn)
	if err != nil {
		return nil, cdc.Errorf(cdc.ErrUnsupportedConnection, "invalid connection configuration")
	}
	db.SetMaxOpenConns(2)
	db.SetConnMaxLifetime(30 * time.Minute)
	c, err := newConn(cfg, db)
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	return c, nil
}

// newConn builds the connector over an opened database; tests give it a fake.
func newConn(cfg cdc.Config, db *sql.DB) (*conn, error) {
	sch, tbl, ok := strings.Cut(cfg.Table, ".")
	if !ok || sch == "" || tbl == "" {
		return nil, cdc.Errorf(cdc.ErrTableNotFound, "a snowflake cdc source names its table as schema.table, not %q", cfg.Table)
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
	spell := map[string]string{}
	for n := range cfg.Declared {
		spell[strings.ToUpper(n)] = n
	}
	for _, n := range cfg.Keys {
		spell[strings.ToUpper(n)] = n
	}
	return &conn{
		cfg: cfg, log: cfg.Log.With("block", cfg.Block, "table", cfg.Table), schema: sch, table: tbl,
		poll: poll, onNew: onNew != "ignore", db: db, spell: spell,
	}, nil
}

// serverNow is the server's clock, which is the clock time travel is read on.
func (c *conn) serverNow(ctx context.Context) (time.Time, error) {
	var t time.Time
	if err := c.db.QueryRowContext(ctx, sqlNow).Scan(&t); err != nil {
		return time.Time{}, classify(err, "reading the server's time")
	}
	return t.UTC(), nil
}

// preflight checks the connection can run a poll at all.
func (c *conn) preflight(ctx context.Context) error {
	c.mu.Lock()
	ok := c.warehsOK
	c.mu.Unlock()
	if ok {
		return nil
	}
	w, err := readWarehouse(ctx, c.db)
	if err != nil {
		return classify(err, "reading the current warehouse")
	}
	if err := checkWarehouse(w); err != nil {
		return err
	}
	c.mu.Lock()
	c.warehsOK = true
	c.mu.Unlock()
	return nil
}

func (c *conn) wants(name string) bool {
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

// buildShape turns the table's columns into the schema a stream reads, and
// compares it with the previous one: a type change or a dropped key stops the
// stream, anything else (a column added, a column that is not the key
// dropped) is a new schema version.
func (c *conn) buildShape(cols []column, prev *shape, version int) (*shape, bool, error) {
	s := &cdc.Schema{Table: c.cfg.Table, Version: version, Types: map[string]string{}, Identity: "full"}
	sh := &shape{schema: s}
	var exprs []string
	baseline := map[string]bool{}
	if prev != nil {
		for _, f := range prev.schema.Fields {
			baseline[f.Name] = true
		}
	}
	for _, cc := range cols {
		name := cc.Name
		if sp, ok := c.spell[strings.ToUpper(name)]; ok {
			name = sp
		}
		if prev != nil {
			// Checked before the mapping: a column that became a type this
			// driver does not read is a type change first.
			if was, ok := prev.schema.Types[name]; ok && was != cc.Type.key() {
				return nil, false, cdc.Errorf(cdc.ErrTypeChanged, "column %q of %s was %s and is now %s; the stream stops rather than write a mixed column", name, c.cfg.Table, was, cc.Type.key())
			}
		}
		f, err := fieldFor(c.cfg.Table, name, cc.Type, c.cfg.Declared[name])
		if err != nil {
			skip := cdc.CodeOf(err) == cdc.ErrUnsupportedType && !c.wants(name) &&
				(len(c.cfg.Declared) > 0 || (prev != nil && !baseline[name] && !c.onNew))
			if skip {
				c.log.Warn("leaving out a column of an unsupported type that the block does not project", "column", name, "type", cc.Type.Name)
				continue
			}
			return nil, false, err
		}
		s.Fields = append(s.Fields, f)
		s.Types[name] = cc.Type.key()
		sh.types = append(sh.types, cc.Type)
		exprs = append(exprs, selectExpr(quoteIdent(cc.Name), cc.Type, f))
	}
	for _, k := range c.cfg.Keys {
		ix := s.FieldIndex(k)
		if ix < 0 {
			if prev != nil && prev.schema.FieldIndex(k) >= 0 {
				return nil, false, cdc.Errorf(cdc.ErrKeyDropped, "the key column %q of %s was dropped, so changes can no longer be matched to rows", k, c.cfg.Table)
			}
			return nil, false, cdc.Errorf(cdc.ErrColumnNotFound, "the merge key %q is not a column of %s", k, c.cfg.Table)
		}
		s.Key = append(s.Key, k)
		sh.keyIdx = append(sh.keyIdx, ix)
	}
	if len(s.Key) == 0 {
		return nil, false, cdc.Errorf(cdc.ErrNoKey, "%s: the target names no merge key, and a change cannot be matched to a row without one", c.cfg.Table)
	}
	for _, f := range s.Fields {
		s.IdentityColumns = append(s.IdentityColumns, f.Name)
	}
	sh.cols = strings.Join(exprs, ", ")
	changed := prev == nil
	if prev != nil {
		for _, f := range prev.schema.Fields {
			if _, ok := s.Types[f.Name]; !ok {
				changed = true
			}
		}
		if len(s.Fields) != len(prev.schema.Fields) {
			changed = true
		}
	}
	return sh, changed, nil
}

// refresh reads the table and its columns, checks every prerequisite and
// rebuilds the shape. On a typed error the shape is left as it was.
func (c *conn) refresh(ctx context.Context) (*shape, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	ti, err := resolveTable(ctx, c.db, c.schema, c.table)
	if err != nil {
		if c.cur != nil && cdc.CodeOf(err) == cdc.ErrTableNotFound {
			return nil, cdc.Errorf(cdc.ErrTableDropped, "%s no longer exists (dropped, renamed or no longer visible to this role)", c.cfg.Table)
		}
		return nil, err
	}
	if err := checkTable(ti); err != nil {
		return nil, err
	}
	cols, err := readColumns(ctx, c.db, ti)
	if err != nil {
		return nil, err
	}
	next := c.version + 1
	if c.cur == nil {
		next = 1
	}
	sh, changed, err := c.buildShape(cols, c.cur, next)
	if err != nil {
		return nil, err
	}
	c.tbl = ti
	if changed || c.cur == nil {
		c.cur, c.version = sh, next
	}
	return c.cur, nil
}

// Schema implements cdc.Connector.
func (c *conn) Schema(ctx context.Context, table string) (*cdc.Schema, error) {
	if table != c.cfg.Table {
		return nil, cdc.Errorf(cdc.ErrTableNotFound, "this connector reads %s, not %s", c.cfg.Table, table)
	}
	if err := c.preflight(ctx); err != nil {
		return nil, err
	}
	sh, err := c.refresh(ctx)
	if err != nil {
		return nil, err
	}
	return sh.schema, nil
}

// Head implements cdc.Connector: the server's clock, which is the end of the
// history a poll can read.
func (c *conn) Head(ctx context.Context) (cdc.Offset, error) {
	t, err := c.serverNow(ctx)
	if err != nil {
		return nil, err
	}
	return At(t), nil
}

// Distance implements cdc.Connector: seconds.
func (c *conn) Distance(from, to cdc.Offset) int64 {
	a, ok1 := from.(Offset)
	b, ok2 := to.(Offset)
	if !ok1 || !ok2 {
		return 0
	}
	return distance(a, b)
}

// CaughtUp implements cdc.Caughter: the `to` of the last poll that returned
// with nothing pending, so a quiet table reads as caught up to a moment ago.
func (c *conn) CaughtUp() cdc.Offset {
	if o := c.caught.get(); !o.IsZero() {
		return o
	}
	return nil
}

// Ack implements cdc.Connector. Time travel is kept on Snowflake's own
// retention clock, not by what a consumer has read, so there is nothing to
// tell the server; the position is kept for resuming after a reconnect.
func (c *conn) Ack(_ context.Context, o cdc.Offset) error {
	p, ok := o.(Offset)
	if !ok {
		return cdc.Errorf(cdc.ErrBadOffset, "%s is not a snowflake offset", cdc.Format(o))
	}
	c.acked.raise(p)
	return nil
}

// Close implements cdc.Connector.
func (c *conn) Close() error {
	c.closeOnce.Do(func() { _ = c.db.Close() })
	return nil
}

// within says whether time travel still holds a position.
func within(ti tableInfo, now time.Time, from Offset) error {
	oldest := now.Add(-time.Duration(ti.RetentionDays) * 24 * time.Hour)
	if from.T.Before(oldest) {
		return cdc.Errorf(cdc.ErrPositionUnavailable,
			"%s is older than the %d day(s) of time travel %s keeps (oldest readable point: %s): CHANGES cannot read from it. "+
				"The retention is DATA_RETENTION_TIME_IN_DAYS; raise it with ALTER TABLE %s SET DATA_RETENTION_TIME_IN_DAYS = <days>, "+
				"or read the table again with snapshot \"when-needed\" or empty the target",
			cdc.Format(from), ti.RetentionDays, ti.ref(), oldest.UTC().Format(time.RFC3339), ti.ref())
	}
	return nil
}

// Resumable implements cdc.Connector: the table's time travel must still hold
// the position. Time travel is a window of DATA_RETENTION_TIME_IN_DAYS behind
// now, so a stream stopped for longer than that has lost its place even when
// the table saw no changes in the gap.
func (c *conn) Resumable(ctx context.Context, from cdc.Offset) error {
	p, ok := from.(Offset)
	if !ok {
		return cdc.Errorf(cdc.ErrBadOffset, "%s is not a snowflake offset", cdc.Format(from))
	}
	if err := c.preflight(ctx); err != nil {
		return err
	}
	if _, err := c.refresh(ctx); err != nil {
		return err
	}
	now, err := c.serverNow(ctx)
	if err != nil {
		return err
	}
	c.mu.Lock()
	ti := c.tbl
	c.mu.Unlock()
	return within(ti, now, p)
}

// Snapshot implements cdc.Connector.
//
// t0 is the server's CURRENT_TIMESTAMP(), read first; the table is then read
// AT(TIMESTAMP => t0), which Snowflake serves from time travel as the table
// was at that instant however long the read takes and however much is written
// meanwhile; and the stream starts at t0, so its first poll is CHANGES from
// t0. Rows plus the changes after t0 are the table's history with no gap; a
// transaction stamped exactly t0 may be in both, which the merge makes
// idempotent.
func (c *conn) Snapshot(ctx context.Context, table string) (frame.Stream, cdc.Offset, error) {
	if table != c.cfg.Table {
		return nil, nil, cdc.Errorf(cdc.ErrTableNotFound, "this connector reads %s, not %s", c.cfg.Table, table)
	}
	if err := c.preflight(ctx); err != nil {
		return nil, nil, err
	}
	sh, err := c.refresh(ctx)
	if err != nil {
		return nil, nil, err
	}
	c.mu.Lock()
	ref := c.tbl.ref()
	c.mu.Unlock()
	t0, err := c.serverNow(ctx)
	if err != nil {
		return nil, nil, err
	}
	rows, err := c.db.QueryContext(ctx, snapshotQuery(ref, sh.cols, t0))
	if err != nil {
		return nil, nil, classify(err, "reading the table")
	}
	fields, types := sh.schema.Fields, sh.types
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
				yield(nil, failure("reading the table", err))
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
			yield(nil, classify(err, "reading the table"))
			return
		}
		if batch.NumRows() > 0 {
			yield(batch, nil)
		}
	}
	return stream, At(t0), nil
}

// Stream implements cdc.Connector.
func (c *conn) Stream(ctx context.Context, from cdc.Offset) iter.Seq2[cdc.ChangeBatch, error] {
	return func(yield func(cdc.ChangeBatch, error) bool) {
		var start Offset
		if from != nil {
			p, ok := from.(Offset)
			if !ok {
				yield(cdc.ChangeBatch{}, cdc.Errorf(cdc.ErrBadOffset, "%s is not a snowflake offset", cdc.Format(from)))
				return
			}
			start = p
			c.yielded.raise(p)
			c.acked.raise(p)
		}
		backoff := c.cfg.RetryMin
		for ctx.Err() == nil {
			progressed, err := c.session(ctx, start, yield)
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
			c.log.Warn("snowflake connection lost; reconnecting", "error", err.Error(), "after", backoff.String())
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			if backoff *= 2; backoff > c.cfg.RetryMax {
				backoff = c.cfg.RetryMax
			}
			// Resume from what has been handed over: the consumer applies each
			// batch it is given or the whole run stops, so re-reading from the
			// committed offset would only deliver changes it already holds.
			if y := c.yielded.get(); !y.IsZero() {
				start = y
			}
			if c.cfg.OnReconnect != nil {
				c.cfg.OnReconnect()
			}
		}
	}
}

var errConsumerStopped = errors.New("the consumer stopped")

// session runs one connection's worth of polling until it fails or the
// consumer stops.
func (c *conn) session(ctx context.Context, start Offset, yield func(cdc.ChangeBatch, error) bool) (progressed bool, err error) {
	if err = c.preflight(ctx); err != nil {
		return false, err
	}
	if _, err = c.refresh(ctx); err != nil {
		return false, err
	}
	now, err := c.serverNow(ctx)
	if err != nil {
		return false, err
	}
	pos := start
	if pos.IsZero() {
		// "The source's own position": now, or the time a replay asks for.
		pos = At(now)
		if !c.cfg.StartAfter.IsZero() {
			pos = At(c.cfg.StartAfter)
		}
	}
	c.mu.Lock()
	ti := c.tbl
	c.mu.Unlock()
	if err = within(ti, now, pos); err != nil {
		return false, err
	}

	batcher := cdc.NewBatcher(c.cfg.Batch)
	deliver := func(b cdc.ChangeBatch) bool {
		progressed = true
		c.yielded.raise(b.End.(Offset))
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
	for {
		to, terr := c.serverNow(ctx)
		if terr != nil {
			if ctx.Err() != nil {
				return progressed, nil
			}
			return progressed, terr
		}
		if to.After(pos.T) {
			sh, rerr := c.refresh(ctx)
			if rerr != nil {
				if ctx.Err() != nil {
					return progressed, nil
				}
				if cdc.IsFatal(rerr) {
					return stop(rerr)
				}
				return progressed, rerr
			}
			c.mu.Lock()
			ti = c.tbl
			c.mu.Unlock()
			if rerr := within(ti, to, pos); rerr != nil {
				return stop(rerr)
			}
			changes, qerr := c.readChanges(ctx, ti.ref(), sh, pos.T, to)
			if qerr != nil {
				if ctx.Err() != nil {
					return progressed, nil
				}
				if cdc.IsFatal(qerr) {
					return stop(qerr)
				}
				return progressed, qerr
			}
			if len(changes) > 0 {
				tx := cdc.Tx{CommitTime: to, End: At(to), Changes: changes}
				for _, b := range batcher.Add(tx, sh.schema, time.Now()) {
					if !deliver(b) {
						return progressed, nil
					}
				}
			}
			pos = At(to)
			if _, pending := batcher.Deadline(); !pending {
				c.caught.raise(pos)
			}
		}
		if b, due := batcher.Due(time.Now()); due {
			if !deliver(b) {
				return progressed, nil
			}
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

// readChanges runs one CHANGES query and pairs its rows into changes.
func (c *conn) readChanges(ctx context.Context, ref string, sh *shape, from, to time.Time) ([]cdc.Change, error) {
	rows, err := c.db.QueryContext(ctx, changesQuery(ref, sh.cols, from, to))
	if err != nil {
		return nil, classify(err, "reading the changes of "+c.cfg.Table)
	}
	defer rows.Close()
	n := len(sh.schema.Fields)
	raw := make([]any, n+3)
	ptrs := make([]any, n+3)
	for i := range raw {
		ptrs[i] = &raw[i]
	}
	var got []changeRow
	var held int64
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return nil, classify(err, "reading the changes of "+c.cfg.Table)
		}
		r := changeRow{Values: make([]frame.Value, n)}
		for i := 0; i < n; i++ {
			v, err := toValue(raw[i], sh.schema.Fields[i], sh.types[i])
			if err != nil {
				return nil, err
			}
			r.Values[i] = v
		}
		r.Action = asText(raw[n])
		r.IsUpdate = asBool(raw[n+1])
		r.RowID = asText(raw[n+2])
		got = append(got, r)
		// The two rows of an update are paired over the whole poll, and a poll
		// has no boundary inside it to stop at.
		if c.cfg.Memory.Batch > 0 {
			held += memory.SizeOfRow(r.Values)
			if err := c.cfg.Memory.Hold("one poll of "+c.cfg.Table, held, "Raise --memory, or poll more often (pollInterval)"); err != nil {
				return nil, err
			}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, classify(err, "reading the changes of "+c.cfg.Table)
	}
	return pairChanges(got, sh.schema, sh.keyIdx, sourceAt(c.cfg.Table, to))
}

func asText(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		return string(x)
	}
	return ""
}

func asBool(v any) bool {
	switch x := v.(type) {
	case bool:
		return x
	case int64:
		return x != 0
	case string:
		return strings.EqualFold(x, "true") || x == "1"
	case []byte:
		return strings.EqualFold(string(x), "true") || string(x) == "1"
	}
	return false
}
