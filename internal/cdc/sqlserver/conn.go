package sqlserver

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"strings"
	"sync"
	"time"

	mssql "github.com/microsoft/go-mssqldb"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/sources"
)

const (
	snapshotBatchRows = 8192
	// defaultPoll is how often the change tables are polled.
	defaultPoll = time.Second
	minPoll     = 50 * time.Millisecond
	// maxIdleWait bounds the idle backoff, so a quiet table is still noticed
	// within seconds.
	maxIdleWait = 5 * time.Second
	// captureWait is how long a snapshot waits for a capture job that has not
	// scanned the log yet.
	captureWait = 60 * time.Second
)

// staleGrace is how long a running stream keeps delivering from a capture
// instance an ALTER TABLE has made stale, waiting for the operator to create
// the second one the error names, before it stops with CDC_CAPTURE_STALE. A
// variable so tests can shorten it.
var staleGrace = 30 * time.Second

// segment is one capture instance as the stream reads it.
type segment struct {
	inst   instanceInfo
	schema *cdc.Schema
	types  []colType // aligned to schema.Fields
	query  string    // the change query: parameters from_lsn and to_lsn
	cols   string    // the select list for a table read
}

// lsnCell is an LSN several goroutines read and raise.
type lsnCell struct {
	mu sync.Mutex
	v  LSN
}

func (c *lsnCell) get() LSN { c.mu.Lock(); defer c.mu.Unlock(); return c.v }

func (c *lsnCell) raise(l LSN) {
	c.mu.Lock()
	if l.Compare(c.v) > 0 {
		c.v = l
	}
	c.mu.Unlock()
}

type conn struct {
	cfg    cdc.Config
	log    *slog.Logger
	schema string // of the table
	table  string
	pinned string // capture instance named by the document, or ""
	poll   time.Duration
	db     *sql.DB

	mu       sync.Mutex // guards the fields below
	cat      catalogRows
	segs     []segment
	versions map[string]int
	baseline map[string]bool
	modify   time.Time

	acked, yielded, caught lsnCell
	closeOnce              sync.Once
}

// open reads the driver's settings from cfg.Options: captureInstance and
// pollInterval, both optional.
func open(cfg cdc.Config) (cdc.Connector, error) {
	dsn, err := sources.SQLServerDSN(cfg.Connection)
	if err != nil {
		return nil, err
	}
	sch, tbl, ok := strings.Cut(cfg.Table, ".")
	if !ok || sch == "" || tbl == "" {
		return nil, cdc.Errorf("MISSING_TABLE", "a sqlserver cdc source names its table as schema.table, not %q", cfg.Table)
	}
	poll, err := cfg.Options.Duration(DriverName, cdc.OptPollInterval, defaultPoll, minPoll)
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
	db, err := sql.Open("sqlserver", dsn)
	if err != nil {
		return nil, cdc.Errorf("CONNECTION_UNAVAILABLE", "invalid connection configuration")
	}
	db.SetMaxOpenConns(4)
	db.SetConnMaxLifetime(30 * time.Minute)
	return &conn{
		cfg: cfg, log: cfg.Log.With("block", cfg.Block, "table", cfg.Table), schema: sch, table: tbl,
		pinned: cfg.Options.Get(cdc.OptCaptureInstance), poll: poll, db: db, versions: map[string]int{},
	}, nil
}

// failure turns a driver error into one that never carries the connection
// string or a row.
func failure(what string, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) {
		return fmt.Errorf("%s: %w", what, context.Canceled)
	}
	var me mssql.Error
	if errors.As(err, &me) {
		return fmt.Errorf("%s: %s (error %d)", what, me.Message, me.Number)
	}
	return fmt.Errorf("%s: %s", what, scrub(err.Error()))
}

func scrub(s string) string {
	if i := strings.Index(s, "sqlserver://"); i >= 0 {
		return s[:i] + "(connection string withheld)"
	}
	return s
}

func (c *conn) requirements() requirements {
	return requirements{Schema: c.schema, Table: c.table, Pinned: c.pinned, Keys: c.cfg.Keys, Declared: c.cfg.Declared, Baseline: c.baseline}
}

// refresh reads the catalog, checks every prerequisite and rebuilds the
// segments. On a typed error the segments are left as they were, so a stream
// can keep delivering from them while it decides what the error means.
func (c *conn) refresh(ctx context.Context) error {
	cat, err := readCatalog(ctx, c.db, c.schema, c.table)
	if err != nil {
		return err
	}
	r := c.requirements()
	insts, err := plan(cat, r)
	if err != nil {
		return err
	}
	segs := make([]segment, 0, len(insts))
	for _, in := range insts {
		s, err := c.buildSegment(in, cat)
		if err != nil {
			return err
		}
		segs = append(segs, s)
	}
	// Types must agree wherever two instances share a column, or a switch
	// between them would change a column's meaning mid-stream.
	for i := 1; i < len(segs); i++ {
		for _, f := range segs[i].schema.Fields {
			if prev, ok := segs[i-1].schema.Types[f.Name]; ok && prev != segs[i].schema.Types[f.Name] {
				return cdc.Errorf(cdc.ErrTypeChanged, "column %q of %s is %s in capture instance %s and %s in %s",
					f.Name, c.cfg.Table, prev, segs[i-1].inst.Name, segs[i].schema.Types[f.Name], segs[i].inst.Name)
			}
		}
	}
	if c.baseline == nil {
		c.baseline = map[string]bool{}
		for _, b := range cat.Base {
			c.baseline[b.Name] = true
		}
	}
	c.cat, c.segs, c.modify = cat, segs, cat.ModifyDate
	return nil
}

func (c *conn) buildSegment(in instanceInfo, cat catalogRows) (segment, error) {
	if _, ok := c.versions[in.Name]; !ok {
		c.versions[in.Name] = len(c.versions) + 1
	}
	s := &cdc.Schema{Table: c.cfg.Table, Version: c.versions[in.Name], Types: map[string]string{}, Identity: "full"}
	seg := segment{inst: in}
	var exprs []string
	for _, cc := range in.Columns {
		f, err := fieldFor(c.cfg.Table, cc.Name, cc.Type, c.cfg.Declared[cc.Name])
		if err != nil {
			if cdc.CodeOf(err) == cdc.ErrUnsupportedType && len(c.cfg.Declared) > 0 && !(requirements{Declared: c.cfg.Declared, Keys: c.cfg.Keys}).wants(cc.Name) {
				c.log.Warn("leaving out a column of an unsupported type that the block does not project", "column", cc.Name, "type", cc.Type.Name)
				continue
			}
			return seg, err
		}
		s.Fields = append(s.Fields, f)
		s.Types[cc.Name] = cc.Type.key()
		seg.types = append(seg.types, cc.Type)
		exprs = append(exprs, selectExpr(quoteName(cc.Name), cc.Type))
	}
	s.Key = c.cfg.Keys
	if len(s.Key) == 0 {
		s.Key = cat.PK
	}
	if len(s.Key) == 0 {
		return seg, cdc.Errorf(cdc.ErrNoKey, "%s has no primary key and the target names no merge key, so a change cannot be matched to a row", c.cfg.Table)
	}
	for _, f := range s.Fields {
		s.IdentityColumns = append(s.IdentityColumns, f.Name)
	}
	seg.schema = s
	seg.cols = strings.Join(exprs, ", ")
	seg.query = fmt.Sprintf(
		"SELECT c.[__$start_lsn], c.[__$seqval], c.[__$operation], m.tran_end_time, %s "+
			"FROM cdc.%s(@p1, @p2, N'all update old') c "+
			"LEFT JOIN cdc.lsn_time_mapping m ON m.start_lsn = c.[__$start_lsn] "+
			"ORDER BY c.[__$start_lsn], c.[__$seqval], c.[__$operation]",
		strings.Join(prefixed(exprs, in.Columns, s), ", "), quoteName("fn_cdc_get_all_changes_"+in.Name))
	return seg, nil
}

// prefixed qualifies each column in the select list with the function's alias.
func prefixed(exprs []string, cols []capturedCol, s *cdc.Schema) []string {
	out := make([]string, 0, len(exprs))
	k := 0
	for _, cc := range cols {
		if s.FieldIndex(cc.Name) < 0 {
			continue
		}
		out = append(out, strings.Replace(exprs[k], quoteName(cc.Name), "c."+quoteName(cc.Name), 1))
		k++
	}
	return out
}

func (c *conn) latest() (*segment, error) {
	if len(c.segs) == 0 {
		return nil, cdc.Errorf(cdc.ErrTableNotEnabled, "%s has no usable capture instance", c.cfg.Table)
	}
	return &c.segs[len(c.segs)-1], nil
}

// Schema implements cdc.Connector.
func (c *conn) Schema(ctx context.Context, table string) (*cdc.Schema, error) {
	if table != c.cfg.Table {
		return nil, cdc.Errorf(cdc.ErrTableNotFound, "this connector reads %s, not %s", c.cfg.Table, table)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.refresh(ctx); err != nil {
		return nil, err
	}
	seg, err := c.latest()
	if err != nil {
		return nil, err
	}
	return seg.schema, nil
}

// head is one poll's view of the server: the capture job's high-water mark, the
// server's offset from UTC (capture times are local) and the table's last DDL.
type head struct {
	max    LSN
	offset time.Duration
	modify time.Time
}

func (c *conn) pollHead(ctx context.Context, objectID int64) (head, error) {
	var h head
	var maxRaw []byte
	var off int
	var mod sql.NullTime
	err := c.db.QueryRowContext(ctx, `SELECT sys.fn_cdc_get_max_lsn(), DATEDIFF(MINUTE, GETUTCDATE(), GETDATE()),
		(SELECT modify_date FROM sys.tables WHERE object_id = @p1)`, objectID).Scan(&maxRaw, &off, &mod)
	if err != nil {
		return h, err
	}
	h.max, _ = fromBytes(maxRaw)
	h.offset = time.Duration(off) * time.Minute
	h.modify = mod.Time
	return h, nil
}

// Head implements cdc.Connector.
func (c *conn) Head(ctx context.Context) (cdc.Offset, error) {
	var maxRaw []byte
	if err := c.db.QueryRowContext(ctx, `SELECT sys.fn_cdc_get_max_lsn()`).Scan(&maxRaw); err != nil {
		return nil, failure("reading the capture job's position", err)
	}
	l, ok := fromBytes(maxRaw)
	if !ok || l.IsZero() {
		return nil, nil
	}
	return l, nil
}

// Distance implements cdc.Connector: the difference of two LSNs as a number.
// It is NOT bytes of log (SQL Server does not say how big a range of log is);
// it is zero when caught up and grows with the log between the positions, so
// its unit is LagPositions, an order and not a size.
func (c *conn) Distance(from, to cdc.Offset) int64 {
	a, ok1 := from.(LSN)
	b, ok2 := to.(LSN)
	if !ok1 || !ok2 {
		return 0
	}
	return Delta(a, b)
}

// CaughtUp implements cdc.Caughter.
func (c *conn) CaughtUp() cdc.Offset {
	if l := c.caught.get(); !l.IsZero() {
		return l
	}
	return nil
}

// Ack implements cdc.Connector. SQL Server's change tables are recycled by the
// cleanup job on a retention clock, not by what a consumer has read, so there
// is nothing to tell the server; the position is kept for resuming after a
// reconnect.
func (c *conn) Ack(_ context.Context, o cdc.Offset) error {
	l, ok := o.(LSN)
	if !ok {
		return cdc.Errorf(cdc.ErrBadOffset, "%s is not a sqlserver offset", cdc.Format(o))
	}
	c.acked.raise(l)
	return nil
}

// Close implements cdc.Connector.
func (c *conn) Close() error {
	c.closeOnce.Do(func() { _ = c.db.Close() })
	return nil
}

// Resumable implements cdc.Connector: the change table must still hold the
// position after from. The cleanup job deletes changes older than the
// retention (3 days by default) and moves the instance's low-water mark up
// with them, so a stream stopped for longer than that has lost its place even
// when its own table saw no changes in the gap.
func (c *conn) Resumable(ctx context.Context, from cdc.Offset) error {
	l, ok := from.(LSN)
	if !ok {
		return cdc.Errorf(cdc.ErrBadOffset, "%s is not a sqlserver offset", cdc.Format(from))
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.refresh(ctx); err != nil {
		return err
	}
	first := c.segs[0].inst
	if l.Increment().Compare(first.MinLSN) < 0 {
		return cdc.Errorf(cdc.ErrPositionUnavailable,
			"%s is before the oldest change capture instance %s still holds (%s): the cleanup job deleted the changes after it "+
				"(retention is set with sys.sp_cdc_change_job @job_type = 'cleanup', @retention = <minutes>). Read the table again with snapshot \"when-needed\" or empty the target",
			cdc.Format(from), first.Name, cdc.Format(first.MinLSN))
	}
	return nil
}

// Snapshot implements cdc.Connector.
//
// The table is read in one transaction under SNAPSHOT isolation, so the rows
// are the table as of one instant however long the read takes and however
// much is written meanwhile. The stream's starting point is the capture job's
// high-water mark (sys.fn_cdc_get_max_lsn()) read BEFORE that transaction
// begins and again as its first statement; the earlier of the two is used.
// The capture job only ever trails the log, so the mark is at or before the
// log position of the snapshot: every change after the snapshot has a
// __$start_lsn above the mark (no gap), and the changes between the mark and
// the snapshot are in both and are applied again, which the merge makes
// idempotent (no overlap that matters).
//
// A database with ALLOW_SNAPSHOT_ISOLATION off falls back to SERIALIZABLE,
// which is as consistent and takes range locks that block writers to the table
// for the whole read; the stream warns when it does. Turn the option on with
// ALTER DATABASE <db> SET ALLOW_SNAPSHOT_ISOLATION ON.
func (c *conn) Snapshot(ctx context.Context, table string) (frame.Stream, cdc.Offset, error) {
	if table != c.cfg.Table {
		return nil, nil, cdc.Errorf(cdc.ErrTableNotFound, "this connector reads %s, not %s", c.cfg.Table, table)
	}
	c.mu.Lock()
	err := c.refresh(ctx)
	var seg segment
	var snapIso bool
	var objectID int64
	if err == nil {
		l, _ := c.latest()
		seg, snapIso, objectID = *l, c.cat.SnapshotIsolation, c.cat.ObjectID
	}
	c.mu.Unlock()
	if err != nil {
		return nil, nil, err
	}

	// The mark, before the transaction.
	var mark LSN
	deadline := time.Now().Add(captureWait)
	for {
		h, err := c.pollHead(ctx, objectID)
		if err != nil {
			return nil, nil, failure("reading the capture job's position", err)
		}
		if !h.max.IsZero() {
			mark = h.max
			break
		}
		if time.Now().After(deadline) {
			return nil, nil, cdc.Errorf(cdc.ErrCaptureNotStarted,
				"the capture job has not scanned the log after %s, so there is no position to start the stream from. Check that SQL Server Agent is running and the job cdc.%s_capture is not failing (sys.dm_cdc_errors)",
				captureWait, c.cat.Database)
		}
		select {
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}

	iso := sql.LevelSnapshot
	if !snapIso {
		iso = sql.LevelSerializable
		c.log.Warn("ALLOW_SNAPSHOT_ISOLATION is off: the snapshot is read under SERIALIZABLE, which blocks writers to the table until it is read. "+
			"Run: ALTER DATABASE CURRENT SET ALLOW_SNAPSHOT_ISOLATION ON", "table", c.cfg.Table)
	}
	tx, err := c.db.BeginTx(ctx, &sql.TxOptions{Isolation: iso})
	if err != nil {
		return nil, nil, failure("snapshot transaction", err)
	}
	var inRaw []byte
	if err := tx.QueryRowContext(ctx, `SELECT sys.fn_cdc_get_max_lsn()`).Scan(&inRaw); err != nil {
		_ = tx.Rollback()
		return nil, nil, failure("reading the capture job's position", err)
	}
	if in, ok := fromBytes(inRaw); ok && !in.IsZero() && in.Compare(mark) < 0 {
		mark = in
	}
	// A change table starts at its own low-water mark; a mark before it means
	// the capture job has not yet reached this instance, and the stream starts
	// where the instance does.
	if floor := seg.inst.MinLSN.Decrement(); mark.Compare(floor) < 0 {
		mark = floor
	}

	query := fmt.Sprintf("SELECT %s FROM %s.%s", seg.cols, quoteName(c.schema), quoteName(c.table)) // #nosec G201 -- identifiers are quoted by quoteName and values are bound parameters
	rows, err := tx.QueryContext(ctx, query)
	if err != nil {
		_ = tx.Rollback()
		return nil, nil, failure("reading the table", err)
	}
	fields, types := seg.schema.Fields, seg.types
	stream := func(yield func(*frame.Frame, error) bool) {
		defer func() {
			_ = rows.Close()
			_ = tx.Rollback()
		}()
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
			yield(nil, failure("reading the table", err))
			return
		}
		if batch.NumRows() > 0 {
			yield(batch, nil)
		}
	}
	return stream, mark, nil
}

// lsnAtTime is the first position at or after a time (UTC), or zero.
func (c *conn) lsnAtTime(ctx context.Context, t time.Time, offset time.Duration) (LSN, error) {
	var raw []byte
	local := t.UTC().Add(offset)
	err := c.db.QueryRowContext(ctx, `SELECT sys.fn_cdc_map_time_to_lsn(N'smallest greater than or equal', @p1)`,
		time.Date(local.Year(), local.Month(), local.Day(), local.Hour(), local.Minute(), local.Second(), local.Nanosecond(), time.UTC)).Scan(&raw)
	if err != nil {
		return LSN{}, failure("mapping a time to a position", err)
	}
	l, _ := fromBytes(raw)
	return l, nil
}

// Stream implements cdc.Connector.
func (c *conn) Stream(ctx context.Context, from cdc.Offset) iter.Seq2[cdc.ChangeBatch, error] {
	return func(yield func(cdc.ChangeBatch, error) bool) {
		var start LSN
		fromGiven := false
		if from != nil {
			l, ok := from.(LSN)
			if !ok {
				yield(cdc.ChangeBatch{}, cdc.Errorf(cdc.ErrBadOffset, "%s is not a sqlserver offset", cdc.Format(from)))
				return
			}
			start, fromGiven = l, true
			c.yielded.raise(l)
			c.acked.raise(l)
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
			c.log.Warn("sql server connection lost; reconnecting", "error", failure("stream", err).Error(), "after", backoff.String())
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			if backoff *= 2; backoff > c.cfg.RetryMax {
				backoff = c.cfg.RetryMax
			}
			// Resume from what the consumer has made durable; transactions
			// past it that were already handed over are dropped by the session.
			if a := c.acked.get(); !a.IsZero() {
				start, fromGiven = a, true
			}
			if c.cfg.OnReconnect != nil {
				c.cfg.OnReconnect()
			}
		}
	}
}

// session runs one connection's worth of polling until it fails or the
// consumer stops.
func (c *conn) session(ctx context.Context, start LSN, fromGiven bool, yield func(cdc.ChangeBatch, error) bool) (progressed bool, err error) {
	// What the catalog says now: this also proves the server is reachable.
	c.mu.Lock()
	err = c.refresh(ctx)
	objectID, modify := c.cat.ObjectID, c.modify
	c.mu.Unlock()
	if err != nil {
		return false, err
	}

	batcher := cdc.NewBatcher(c.cfg.Batch)
	deliver := func(b cdc.ChangeBatch) bool {
		progressed = true
		c.yielded.raise(b.End.(LSN))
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

	h, err := c.pollHead(ctx, objectID)
	if err != nil {
		return false, err
	}
	pos := start
	if !fromGiven {
		// "The source's own position": the end of what has been captured, or
		// the first position at or after the time a replay asks for.
		pos = h.max
		if !c.cfg.StartAfter.IsZero() {
			l, lerr := c.lsnAtTime(ctx, c.cfg.StartAfter, h.offset)
			if lerr != nil {
				return false, lerr
			}
			if l.IsZero() {
				pos = h.max
			} else {
				pos = l.Decrement()
			}
		}
	}
	var staleSince time.Time
	idle := 0
	for {
		now := time.Now()
		if h, err = c.pollHead(ctx, objectID); err != nil {
			if ctx.Err() != nil {
				return progressed, nil
			}
			return progressed, err
		}

		// A change to the table's shape: compare it with the capture instance.
		c.mu.Lock()
		changed := !h.modify.Equal(modify) || !staleSince.IsZero()
		c.mu.Unlock()
		if changed {
			c.mu.Lock()
			rerr := c.refresh(ctx)
			if rerr == nil {
				modify = c.modify
				if !staleSince.IsZero() {
					c.log.Info("switched to the new capture instance", "instance", c.segs[len(c.segs)-1].inst.Name)
				}
				staleSince = time.Time{}
			}
			c.mu.Unlock()
			if rerr != nil {
				if cdc.CodeOf(rerr) == cdc.ErrCaptureStale && c.pinned == "" {
					if staleSince.IsZero() {
						staleSince = now
						c.log.Warn("the table was altered and its capture instance no longer matches it; "+
							"still delivering from the old one for a short while, waiting for a second capture instance", "grace", staleGrace.String(), "error", rerr.Error())
					}
					if now.Sub(staleSince) >= staleGrace {
						return stop(rerr)
					}
				} else {
					return stop(rerr)
				}
			}
		}

		// Read everything the capture job has finished since pos.
		got := false
		for !h.max.IsZero() && h.max.Compare(pos) > 0 {
			c.mu.Lock()
			segs := c.segs
			c.mu.Unlock()
			lo := pos.Increment()
			si := -1
			for i := range segs {
				if segs[i].inst.MinLSN.Compare(lo) <= 0 {
					si = i
				}
			}
			if si < 0 {
				if len(segs) > 0 && h.max.Compare(segs[0].inst.MinLSN) < 0 {
					break // the capture job has not reached the instance yet
				}
				return stop(cdc.Errorf(cdc.ErrPositionUnavailable,
					"%s is before the oldest change capture instance %s still holds (%s): the cleanup job deleted the changes after it",
					cdc.Format(pos), segs[0].inst.Name, cdc.Format(segs[0].inst.MinLSN)))
			}
			hi := h.max
			if si+1 < len(segs) {
				if bound := segs[si+1].inst.MinLSN.Decrement(); bound.Compare(hi) < 0 {
					hi = bound
				}
			}
			if hi.Compare(lo) < 0 {
				break
			}
			n, rerr := c.readRange(ctx, &segs[si], lo, hi, h.offset, batcher, deliver)
			if rerr != nil {
				if ctx.Err() != nil {
					return progressed, nil
				}
				if errors.Is(rerr, errConsumerStopped) {
					return progressed, nil
				}
				return progressed, c.rangeError(ctx, rerr, lo, &segs[si])
			}
			got = got || n > 0
			pos = hi
		}
		if got {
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

var errConsumerStopped = errors.New("the consumer stopped")

// readRange reads the changes in [lo, hi] of one capture instance, assembles
// transactions and feeds them to the batcher. hi is a position the capture
// job has fully processed, so every transaction that ends at or below it is
// complete, and the last one in the range is closed when the rows run out.
func (c *conn) readRange(ctx context.Context, seg *segment, lo, hi LSN, offset time.Duration, batcher *cdc.Batcher, deliver func(cdc.ChangeBatch) bool) (int, error) {
	rows, err := c.db.QueryContext(ctx, seg.query, lo[:], hi[:])
	if err != nil {
		return 0, err
	}
	defer rows.Close()

	n := len(seg.schema.Fields)
	raw := make([]any, 4+n)
	ptrs := make([]any, 4+n)
	var lsnB, seqB []byte
	var op int64
	var tm sql.NullTime
	ptrs[0], ptrs[1], ptrs[2], ptrs[3] = &lsnB, &seqB, &op, &tm
	for i := 0; i < n; i++ {
		ptrs[4+i] = &raw[4+i]
	}
	asm := newAssembler(c.cfg.Table, seg.schema)
	asm.buf = cdc.NewTxBuffer(c.cfg.Memory)
	count := 0
	feed := func(tx *cdc.Tx) bool {
		if tx == nil {
			return true
		}
		if l := tx.End.(LSN); l.Compare(c.yielded.get()) <= 0 {
			return true // handed over before a reconnect
		}
		if !c.cfg.StartAfter.IsZero() && tx.CommitTime.Before(c.cfg.StartAfter) {
			return true
		}
		count += tx.Len()
		for _, b := range batcher.Add(*tx, seg.schema, time.Now()) {
			if !deliver(b) {
				return false
			}
		}
		return true
	}
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return count, err
		}
		r := changeRow{Op: int(op), Values: make([]frame.Value, n)}
		var ok bool
		if r.LSN, ok = fromBytes(lsnB); !ok {
			return count, cdc.Errorf(cdc.ErrProtocol, "%s: a __$start_lsn of %d bytes", c.cfg.Table, len(lsnB))
		}
		copy(r.SeqVal[:], seqB)
		if tm.Valid {
			r.Commit = tm.Time.Add(-offset).UTC()
		} else {
			r.Commit = time.Now().UTC()
		}
		for i := 0; i < n; i++ {
			v, err := toValue(raw[4+i], seg.schema.Fields[i], seg.types[i])
			if err != nil {
				return count, err
			}
			r.Values[i] = v
		}
		tx, err := asm.add(r)
		if err != nil {
			return count, err
		}
		if !feed(tx) {
			return count, errConsumerStopped
		}
	}
	if err := rows.Err(); err != nil {
		return count, err
	}
	tx, err := asm.flush()
	if err != nil {
		return count, err
	}
	if !feed(tx) {
		return count, errConsumerStopped
	}
	return count, nil
}

// rangeError classifies a failed read of the change table. A position the
// function refuses (error 313) or an instance that is gone (208) is the
// cleanup job's or an operator's doing: typed, not retried.
func (c *conn) rangeError(ctx context.Context, err error, lo LSN, seg *segment) error {
	if cdc.IsFatal(err) {
		return err
	}
	var me mssql.Error
	if errors.As(err, &me) && (me.Number == 313 || me.Number == 208) {
		c.mu.Lock()
		rerr := c.refresh(ctx)
		c.mu.Unlock()
		if rerr != nil && cdc.IsFatal(rerr) {
			return rerr
		}
		return cdc.Errorf(cdc.ErrPositionUnavailable,
			"capture instance %s no longer holds the log from %s (SQL Server error %d: %s); the cleanup job removed it or the instance was dropped",
			seg.inst.Name, cdc.Format(lo), me.Number, me.Message)
	}
	if errors.As(err, &me) && (me.Number == 229 || me.Number == 297 || me.Number == 300) {
		return cdc.Errorf(cdc.ErrPrivilege, "the login cannot read the change table of %s: %s (error %d). Grant it SELECT on the capture instance or membership in its gating role",
			c.cfg.Table, me.Message, me.Number)
	}
	return err
}
