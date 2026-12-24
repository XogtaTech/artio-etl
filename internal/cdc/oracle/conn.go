package oracle

import (
	"context"
	"database/sql"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"hash/fnv"
	"iter"
	"log/slog"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	go_ora "github.com/sijms/go-ora/v2"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/sources"
)

const (
	snapshotBatchRows = 8192
	// defaultPoll is how long a cycle waits after the last one finished.
	defaultPoll = time.Second
	minPoll     = 50 * time.Millisecond
	// maxIdleWait bounds the idle backoff.
	maxIdleWait = 5 * time.Second
	// prefetchRows is how many rows a fetch brings; go-ora's default is 25.
	prefetchRows = 5000
)

// sessionInit makes every session read and print values the one way the
// parser expects: ISO dates, a point for the decimal separator, UTC.
//
// The order matters: setting NLS_CALENDAR (or NLS_TERRITORY) resets the date
// formats to that calendar's defaults, which LogMiner then prints dates in
// (TO_DATE('03-FEB-20', 'DD-MON-RR'), the time lost), so they come after it.
var sessionInit = []string{
	`ALTER SESSION SET NLS_CALENDAR = 'GREGORIAN'`,
	`ALTER SESSION SET NLS_DATE_FORMAT = 'YYYY-MM-DD HH24:MI:SS'`,
	`ALTER SESSION SET NLS_TIMESTAMP_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF'`,
	`ALTER SESSION SET NLS_TIMESTAMP_TZ_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF TZH:TZM'`,
	`ALTER SESSION SET NLS_NUMERIC_CHARACTERS = '.,'`,
	`ALTER SESSION SET TIME_ZONE = '+00:00'`,
}

// initConnector runs statements on every new session of a pool.
type initConnector struct {
	inner sqldriver.Connector
	stmts []string
}

func (c initConnector) Connect(ctx context.Context) (sqldriver.Conn, error) {
	cn, err := c.inner.Connect(ctx)
	if err != nil {
		return nil, err
	}
	ex, ok := cn.(sqldriver.ExecerContext)
	if !ok {
		cn.Close()
		return nil, errors.New("the oracle driver cannot run a statement on a new session")
	}
	for _, s := range c.stmts {
		if _, err := ex.ExecContext(ctx, s, nil); err != nil {
			cn.Close()
			return nil, fmt.Errorf("%s: %w", s, err)
		}
	}
	return cn, nil
}

func (c initConnector) Driver() sqldriver.Driver { return c.inner.Driver() }

// cell is a value several goroutines read and raise.
type scnCell struct {
	mu sync.Mutex
	v  SCN
}

func (c *scnCell) get() SCN { c.mu.Lock(); defer c.mu.Unlock(); return c.v }

func (c *scnCell) raise(s SCN) {
	c.mu.Lock()
	if s.Commit > c.v.Commit || (s.Commit == c.v.Commit && c.v.Floor != 0 && (s.Floor == 0 || s.Floor < c.v.Floor)) {
		c.v = s
	}
	c.mu.Unlock()
}

type headCell struct {
	mu   sync.Mutex
	scn  uint64
	when time.Time
}

type conn struct {
	cfg          cdc.Config
	log          *slog.Logger
	owner, table string
	pdb          string
	poll         time.Duration
	heartbeat    time.Duration // how often an idle stream commits its SCN; 0 is never
	mine, data   *sql.DB

	mu      sync.Mutex // guards the fields below
	sh      *shape
	cat     catalogRows
	version int

	acked, yielded, caught scnCell
	// fed is the highest commit SCN the running session has put in its batcher:
	// what is in the batcher is not yielded yet, and the next cycle's range
	// overlaps the last one's by an SCN. Only the session's goroutine uses it.
	fed       uint64
	head      headCell
	streaming atomic.Bool
	closeOnce sync.Once

	hooks testHooks
}

// testHooks let the live tests stand in for states of the database that are
// too brief to arrange: nil in production.
type testHooks struct {
	// redoCap caps what probe reports as on disk: redo that is committed
	// but not yet written by LGWR.
	redoCap func() uint64
	// hideOpen, when it returns true, makes probe list no open transaction
	// and call its listing complete: a listing that missed one.
	hideOpen func() bool
}

// identOf reads an identifier of the document: upper-cased, as Oracle folds
// an unquoted name, unless it is quoted.
func identOf(s string) string {
	s = strings.TrimSpace(s)
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		return s[1 : len(s)-1]
	}
	return strings.ToUpper(s)
}

var pdbName = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_$#]{0,127}$`)

// open reads the driver's settings from cfg.Options: pollInterval and pdb,
// both optional.
func open(cfg cdc.Config) (cdc.Connector, error) {
	dsn, err := sources.OracleDSN(cfg.Connection)
	if err != nil {
		return nil, err
	}
	owner, table, ok := strings.Cut(cfg.Table, ".")
	if !ok || owner == "" || table == "" {
		return nil, cdc.Errorf(cdc.ErrTableNotFound, "an oracle cdc source names its table as owner.table, not %q", cfg.Table)
	}
	poll, err := cfg.Options.Duration(DriverName, cdc.OptPollInterval, defaultPoll, minPoll)
	if err != nil {
		return nil, err
	}
	beat, err := heartbeatInterval(cfg.Options)
	if err != nil {
		return nil, err
	}
	pdb := cfg.Options.Get(OptPDB)
	if pdb != "" && !pdbName.MatchString(pdb) {
		return nil, cdc.Errorf(cdc.ErrOptionInvalid, "option %q of the oracle driver is %q; it is a pluggable database name", OptPDB, pdb)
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
	u, err := url.Parse(dsn)
	if err != nil {
		return nil, cdc.Errorf("CONNECTION_UNAVAILABLE", "invalid connection configuration")
	}
	q := u.Query()
	if q.Get("PREFETCH_ROWS") == "" {
		q.Set("PREFETCH_ROWS", fmt.Sprint(prefetchRows))
	}
	u.RawQuery = q.Encode()
	dsn = u.String()

	c := &conn{
		cfg: cfg, log: cfg.Log.With("block", cfg.Block, "table", cfg.Table),
		owner: identOf(owner), table: identOf(table), pdb: strings.ToUpper(pdb), poll: poll, heartbeat: beat,
	}
	c.mine = sql.OpenDB(initConnector{inner: go_ora.NewConnector(dsn), stmts: sessionInit})
	c.mine.SetMaxOpenConns(4)
	c.mine.SetConnMaxLifetime(30 * time.Minute)
	c.data = c.mine
	if c.pdb != "" {
		c.data = sql.OpenDB(initConnector{inner: go_ora.NewConnector(dsn), stmts: append([]string{`ALTER SESSION SET CONTAINER = ` + quoteName(c.pdb)}, sessionInit...)})
		c.data.SetMaxOpenConns(4)
		c.data.SetConnMaxLifetime(30 * time.Minute)
	}
	return c, nil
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
	if code := oraCode(err); code != 0 {
		return fmt.Errorf("%s: %s", what, firstLine(oraText(err)))
	}
	return fmt.Errorf("%s: %s", what, scrub(err.Error()))
}

func firstLine(s string) string {
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		return s[:i]
	}
	return s
}

func scrub(s string) string {
	if i := strings.Index(s, "oracle://"); i >= 0 {
		return s[:i] + "(connection string withheld)"
	}
	return s
}

func (c *conn) requirements() requirements {
	return requirements{Owner: c.owner, Table: c.table, PDB: c.pdb, Keys: c.cfg.Keys, Declared: c.cfg.Declared}
}

// loadShape reads the catalog, checks every prerequisite and builds the shape
// of the table as it is now.
func (c *conn) loadShape(ctx context.Context) (*shape, catalogRows, error) {
	r := c.requirements()
	cat, err := readCatalog(ctx, c.mine, c.data, r)
	if err != nil {
		if cdc.IsFatal(err) {
			return nil, cat, err
		}
		return nil, cat, failure("reading the dictionary", err)
	}
	if err := checkTable(cat, r); err != nil {
		return nil, cat, err
	}
	sh, err := buildShape(cat, r, c.version+1)
	return sh, cat, err
}

// reload makes the table's current shape the stream's, refusing a change the
// stream cannot follow. It returns whether the shape is a new version.
func (c *conn) reload(ctx context.Context) (bool, error) {
	next, cat, err := c.loadShape(ctx)
	if err != nil {
		if cdc.CodeOf(err) == cdc.ErrColumnNotFound {
			// A merge key the stream was reading that is gone is a drop, not a
			// misspelling.
			c.mu.Lock()
			had := c.sh != nil
			c.mu.Unlock()
			if had {
				return false, cdc.Errorf(cdc.ErrKeyDropped, "the key column of %s the target merges on was dropped (%s)", c.cfg.Table, err.(*cdc.Error).Message)
			}
		}
		return false, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cat = cat
	if len(next.skipped) > 0 {
		c.log.Warn("leaving out columns the connector cannot read and the block does not project", "columns", strings.Join(next.skipped, ","))
	}
	if c.sh == nil {
		c.version = 1
		next.schema.Version = 1
		c.sh = next
		return true, nil
	}
	if err := c.sh.compare(next, c.requirements()); err != nil {
		return false, err
	}
	if c.sh.same(next) {
		next.schema.Version = c.sh.schema.Version
		c.sh = next
		return false, nil
	}
	c.version++
	next.schema.Version = c.version
	c.sh = next
	return true, nil
}

func (c *conn) shapeNow() *shape {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sh
}

// Schema implements cdc.Connector.
func (c *conn) Schema(ctx context.Context, table string) (*cdc.Schema, error) {
	if !strings.EqualFold(table, c.cfg.Table) {
		return nil, cdc.Errorf(cdc.ErrTableNotFound, "this connector reads %s, not %s", c.cfg.Table, table)
	}
	if _, err := c.reload(ctx); err != nil {
		return nil, err
	}
	return c.shapeNow().schema, nil
}

// headInfo is one look at the database: its SCN now, the SCN a mining cycle
// that starts from this look must start at (the floor), the SCN up to which
// the redo is on disk, and the offset of the database's clock from UTC.
type headInfo struct {
	scn   uint64
	floor uint64
	// durable is the SCN up to which every redo record is on disk, so
	// LogMiner can read it (see probe). It can be below scn.
	durable uint64
	// oldest is the start SCN of the oldest transaction open on the table, 0
	// for none.
	oldest uint64
	// complete says the listing accounted for every lock on the table; when
	// it did not, floor says nothing (see probe).
	complete bool
	offset   time.Duration
}

// probe reads the SCN, then the open transactions on the table, then the SCN
// again, in that order and no other. The second SCN is where this look ends
// (ENDSCN of the cycle); the floor is what the next cycle must start from.
//
// Any transaction that commits after the second SCN began either before the
// transactions were read (then it was open, listed, and its start is at or
// after the oldest listed) or after (then its first change is at or after the
// first SCN). Reading the transactions after the end SCN instead leaves a
// window, one round trip wide, in which a transaction that commits and is
// cleaned up is neither listed nor before the end SCN, and its early
// statements fall before the next cycle's start.
//
// "Open" has to include a transaction that is committing. A transaction can
// leave V$TRANSACTION before its commit SCN is taken: the burst test caught
// one, at a log switch, that the listing did not show although its last
// statements and its commit were logged at SCNs after the listing, so it was
// neither listed nor below the end SCN, and its first statements fell below
// the floor. Its lock on the table (V$LOCKED_OBJECT) is released only at the
// end of the commit, so the listing starts from the locks: a lock whose
// transaction V$TRANSACTION does not show makes the listing incomplete, and
// the cycle keeps the floor it had (the two views are not read at one
// instant, so a transaction starting or ending during the read does that
// too; it costs a cycle a wider range, no more). Should a listing miss one
// all the same, cycle's START_SCN check catches it.
//
// Last it reads the on-disk SCN (V$THREAD.LAST_REDO_CHANGE#: every redo
// record at or below it is in the log files; 23ai refreshes it about every
// 3 s, not on every LGWR write, so it lags while redo is written). A commit is complete in memory, gone from V$TRANSACTION and visible
// to other sessions, before LGWR has written its redo: the committing
// session waits for that afterwards ("log file sync"). So CURRENT_SCN can be
// past commits whose redo LogMiner cannot read yet, and a cycle that mined up
// to it would miss them for good (session explains how the cycle uses it).
func (c *conn) probe(ctx context.Context, q querier) (headInfo, error) {
	var h headInfo
	var first uint64
	if err := q.QueryRowContext(ctx, `SELECT CURRENT_SCN FROM V$DATABASE`).Scan(&first); err != nil {
		return h, err
	}
	c.mu.Lock()
	objID, conID := c.cat.Table.ObjectID, c.cat.tableConID()
	c.mu.Unlock()
	oldest, complete, err := openOnTable(ctx, q, objID, int64(conID))
	if err != nil {
		return h, err
	}
	if c.hooks.hideOpen != nil && c.hooks.hideOpen() {
		oldest, complete = 0, true
	}
	var off float64
	if err := q.QueryRowContext(ctx, `SELECT CURRENT_SCN, ROUND((CAST(SYSTIMESTAMP AS DATE) - CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS DATE)) * 86400) FROM V$DATABASE`).Scan(&h.scn, &off); err != nil {
		return h, err
	}
	// The lowest of the open threads': a RAC database writes one log per
	// instance, and a commit is readable only once its own thread has it.
	var durable sql.NullInt64
	if err := q.QueryRowContext(ctx, `SELECT MIN(LAST_REDO_CHANGE#) FROM V$THREAD WHERE STATUS = 'OPEN'`).Scan(&durable); err != nil {
		return h, err
	}
	if !durable.Valid || durable.Int64 <= 0 {
		return h, errors.New("V$THREAD has no open redo thread")
	}
	h.durable = uint64(durable.Int64)
	if c.hooks.redoCap != nil {
		h.durable = min(h.durable, c.hooks.redoCap())
	}
	h.offset = time.Duration(off) * time.Second
	h.oldest, h.complete = oldest, complete
	h.floor = first
	if oldest != 0 && oldest-1 < h.floor {
		h.floor = oldest - 1
	}
	h.floor = min(h.floor, h.scn)
	return h, nil
}

// openOnTable lists the locks on the table with the transactions that hold
// them: the oldest start SCN among them (0 for none), and whether every lock
// had its transaction. A lock with no transaction number (XID 0.0.0) belongs
// to a transaction that has changed nothing yet, whose changes are all to
// come, and is left out.
func openOnTable(ctx context.Context, q querier, objID, conID int64) (oldest uint64, complete bool, err error) {
	rows, err := q.QueryContext(ctx, `SELECT l.XIDUSN, l.XIDSLOT, l.XIDSQN, t.START_SCN FROM V$LOCKED_OBJECT l
		LEFT JOIN V$TRANSACTION t ON t.XIDUSN = l.XIDUSN AND t.XIDSLOT = l.XIDSLOT AND t.XIDSQN = l.XIDSQN
		WHERE l.OBJECT_ID = :1 AND l.CON_ID = :2`, objID, conID)
	if err != nil {
		return 0, false, err
	}
	defer rows.Close()
	complete = true
	for rows.Next() {
		var usn, slot, sqn int64
		var start sql.NullInt64
		if err := rows.Scan(&usn, &slot, &sqn, &start); err != nil {
			return 0, false, err
		}
		switch {
		case usn == 0 && slot == 0 && sqn == 0:
		case !start.Valid || start.Int64 <= 0:
			complete = false
		case oldest == 0 || uint64(start.Int64) < oldest:
			oldest = uint64(start.Int64)
		}
	}
	return oldest, complete, rows.Err()
}

// probeComplete probes until the listing is complete, for the places that
// start from one probe and have no earlier floor to keep: a snapshot and a
// stream that starts at the end of the log.
func (c *conn) probeComplete(ctx context.Context, q querier) (headInfo, error) {
	for tries := 0; ; tries++ {
		h, err := c.probe(ctx, q)
		if err != nil || h.complete {
			return h, err
		}
		if tries == 200 {
			return h, errors.New("the transactions open on the table could not be listed completely (a lock on it stayed without its transaction)")
		}
		select {
		case <-ctx.Done():
			return h, ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// Head implements cdc.Connector. While a stream runs it is the SCN of the
// latest probe the cycles have read past (session): the database's SCN moves
// on its own, so the live value would never equal where a caught-up stream
// stands.
func (c *conn) Head(ctx context.Context) (cdc.Offset, error) {
	c.head.mu.Lock()
	scn, when := c.head.scn, c.head.when
	c.head.mu.Unlock()
	if c.streaming.Load() && scn != 0 && time.Since(when) < 10*time.Second+10*c.poll {
		return mk(scn, 0), nil
	}
	var n uint64
	if err := c.mine.QueryRowContext(ctx, `SELECT CURRENT_SCN FROM V$DATABASE`).Scan(&n); err != nil {
		return nil, failure("reading the current SCN", err)
	}
	return mk(n, 0), nil
}

// Distance implements cdc.Connector: the difference of two SCNs. Oracle
// advances the SCN with every commit and on its own clock, so it is an order,
// not a size (the unit is "scn").
func (c *conn) Distance(from, to cdc.Offset) int64 {
	a, ok1 := from.(SCN)
	b, ok2 := to.(SCN)
	if !ok1 || !ok2 || b.Commit <= a.Commit {
		return 0
	}
	if d := b.Commit - a.Commit; d < 1<<62 {
		return int64(d)
	}
	return 1 << 62
}

// CaughtUp implements cdc.Caughter.
func (c *conn) CaughtUp() cdc.Offset {
	if s := c.caught.get(); s.Commit != 0 {
		return mk(s.Commit, 0)
	}
	return nil
}

// Ack implements cdc.Connector. The redo logs are kept by the database's own
// retention, not by what a consumer has read, so there is nothing to tell it;
// the position is kept for resuming after a reconnect.
func (c *conn) Ack(_ context.Context, o cdc.Offset) error {
	s, ok := o.(SCN)
	if !ok {
		return cdc.Errorf(cdc.ErrBadOffset, "%s is not an oracle offset", cdc.Format(o))
	}
	c.acked.raise(s)
	return nil
}

// Close implements cdc.Connector.
func (c *conn) Close() error {
	c.closeOnce.Do(func() {
		if c.data != c.mine {
			_ = c.data.Close()
		}
		_ = c.mine.Close()
	})
	return nil
}

// Resumable implements cdc.Connector: the redo logs the database still holds
// must reach back to the position.
func (c *conn) Resumable(ctx context.Context, from cdc.Offset) error {
	s, ok := from.(SCN)
	if !ok {
		return cdc.Errorf(cdc.ErrBadOffset, "%s is not an oracle offset", cdc.Format(from))
	}
	logs, err := listLogs(ctx, c.mine)
	if err != nil {
		return failure("reading the redo logs", err)
	}
	var head uint64
	if err := c.mine.QueryRowContext(ctx, `SELECT CURRENT_SCN FROM V$DATABASE`).Scan(&head); err != nil {
		return failure("reading the current SCN", err)
	}
	if _, err := planLogs(logs, s.From(), max(head, s.From())); err != nil {
		return err
	}
	return nil
}

// Snapshot implements cdc.Connector.
//
// The stream's starting point is an SCN read from V$DATABASE, and the table
// is read AS OF that SCN: a flashback query, so the rows are the table as of
// one instant however long the read takes and however much is written
// meanwhile, with no lock and nothing held on the writers. The stream mines
// from the next commit. No gap: every commit above the SCN is mined. No
// overlap: every commit at or below it is in the rows. A transaction that was
// open at the SCN and commits after it has statements before the SCN; the
// offset carries the floor (the oldest open transaction on the table) so the
// stream reads from there.
func (c *conn) Snapshot(ctx context.Context, table string) (frame.Stream, cdc.Offset, error) {
	if !strings.EqualFold(table, c.cfg.Table) {
		return nil, nil, cdc.Errorf(cdc.ErrTableNotFound, "this connector reads %s, not %s", c.cfg.Table, table)
	}
	if _, err := c.reload(ctx); err != nil {
		return nil, nil, err
	}
	sh := c.shapeNow()

	dc, err := c.data.Conn(ctx)
	if err != nil {
		return nil, nil, failure("opening the snapshot session", err)
	}
	query := fmt.Sprintf("SELECT %s FROM %s.%s AS OF SCN :1", sh.selectList(), quoteName(c.owner), quoteName(c.table)) // #nosec G201 -- identifiers are quoted by quoteName and values are bound parameters
	var (
		scn, floor uint64
		rows       *sql.Rows
	)
	// The probe's SCN is the snapshot's and its floor the stream's start (see
	// probe: a transaction that commits after the SCN is read from the floor).
	// A table altered in the last second or two cannot be read as of the
	// present (ORA-01466: the SCN has to be later than the DDL's time at the
	// resolution the SCN-to-time map has); a moment later it can.
	for tries := 0; ; tries++ {
		h, err := c.probeComplete(ctx, c.mine)
		if err != nil {
			dc.Close()
			return nil, nil, failure("reading the current SCN", err)
		}
		scn, floor = h.scn, h.floor
		rows, err = dc.QueryContext(ctx, query, int64(scn)) // #nosec G115 -- scn is CURRENT_SCN read from V$DATABASE: an SCN Oracle reports stays under its reasonable-SCN limit (at most 96K a second since 1988, about 2^47), and ParseSCN refuses a resumed one at 2^63 or more
		if err == nil {
			break
		}
		if oraCode(err) == 1466 && tries < 30 {
			select {
			case <-ctx.Done():
				dc.Close()
				return nil, nil, ctx.Err()
			case <-time.After(time.Second):
			}
			continue
		}
		dc.Close()
		if oraCode(err) == 1555 {
			return nil, nil, cdc.Errorf(cdc.ErrSnapshotTooOld, "the undo for SCN %d is gone (ORA-01555); raise UNDO_RETENTION", scn)
		}
		return nil, nil, failure("reading the table", err)
	}
	fields := sh.schema.Fields
	stream := func(yield func(*frame.Frame, error) bool) {
		defer func() {
			_ = rows.Close()
			_ = dc.Close()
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
				yield(nil, snapshotErr(err, scn))
				return
			}
			for i := range fields {
				v, err := sh.cell(raw[i], i)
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
			yield(nil, snapshotErr(err, scn))
			return
		}
		if batch.NumRows() > 0 {
			yield(batch, nil)
		}
	}
	return stream, mk(scn, floor), nil
}

func snapshotErr(err error, scn uint64) error {
	if oraCode(err) == 1555 {
		return cdc.Errorf(cdc.ErrSnapshotTooOld, "the copy of the table outlasted the undo for SCN %d (ORA-01555 snapshot too old); raise UNDO_RETENTION or copy from a quieter moment", scn)
	}
	return failure("reading the table", err)
}

// Stream implements cdc.Connector.
func (c *conn) Stream(ctx context.Context, from cdc.Offset) iter.Seq2[cdc.ChangeBatch, error] {
	return func(yield func(cdc.ChangeBatch, error) bool) {
		var start SCN
		fromGiven := false
		if from != nil {
			s, ok := from.(SCN)
			if !ok {
				yield(cdc.ChangeBatch{}, cdc.Errorf(cdc.ErrBadOffset, "%s is not an oracle offset", cdc.Format(from)))
				return
			}
			start, fromGiven = s, true
			c.yielded.raise(mk(s.Commit, 0))
			c.acked.raise(s)
		}
		c.streaming.Store(true)
		defer c.streaming.Store(false)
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
			c.log.Warn("oracle connection lost; reconnecting", "error", failure("stream", err).Error(), "after", backoff.String())
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			if backoff *= 2; backoff > c.cfg.RetryMax {
				backoff = c.cfg.RetryMax
			}
			// Resume from what the consumer has made durable; transactions past
			// it that were already handed over are dropped by the session.
			if a := c.acked.get(); a.Commit != 0 {
				start, fromGiven = a, true
			}
			if c.cfg.OnReconnect != nil {
				c.cfg.OnReconnect()
			}
		}
	}
}

// group is the statements of the transactions that committed at one SCN.
type group struct {
	commit uint64
	time   time.Time
	xid    string
	ddl    []string
	buf    cdc.TxBuffer
	schema *cdc.Schema
}

var errConsumerStopped = errors.New("the consumer stopped")

// session runs one connection's worth of polling until it fails or the
// consumer stops.
func (c *conn) session(ctx context.Context, start SCN, fromGiven bool, yield func(cdc.ChangeBatch, error) bool) (progressed bool, err error) {
	mc, err := c.mine.Conn(ctx)
	if err != nil {
		return false, err
	}
	defer mc.Close()
	// The catalog, again: this also proves the database is reachable, and a
	// table dropped or a logging setting changed while the stream was down is
	// found before a cycle runs.
	if _, err := c.reload(ctx); err != nil {
		return false, err
	}

	var threads int
	if err := mc.QueryRowContext(ctx, `SELECT COUNT(*) FROM V$THREAD WHERE ENABLED IN ('PUBLIC', 'PRIVATE')`).Scan(&threads); err == nil && threads > 1 {
		c.log.Warn("this is a RAC database: every redo thread is mined, but the connector has only been run against a single instance, "+
			"and a commit on one thread can be read after a later commit on another", "threads", threads)
	}
	c.fed = 0
	batcher := cdc.NewBatcher(c.cfg.Batch)
	lastCommit := time.Now() // the last time this stream handed anything over
	deliver := func(b cdc.ChangeBatch) bool {
		progressed = true
		lastCommit = time.Now()
		c.yielded.raise(mk(b.End.(SCN).Commit, 0))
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

	h, err := c.probeComplete(ctx, mc)
	if err != nil {
		return false, err
	}
	scanFrom := start.From()
	if !fromGiven {
		// "The source's own position": the end of the log now, or the SCN of
		// the time a replay asks for.
		scanFrom = h.floor
		if !c.cfg.StartAfter.IsZero() {
			n, terr := c.scnAt(ctx, mc, c.cfg.StartAfter, h.offset)
			if terr != nil {
				return false, terr
			}
			scanFrom = min(scanFrom, n)
		}
	}
	// Where the next cycle may start. A probe's floor covers every
	// transaction that commits after the probe's SCN, but a cycle only mines
	// to the on-disk SCN (end, below), which can be below it: a transaction
	// that committed between end and the probe's SCN is neither listed nor
	// read yet, and its statements may be below the probe's floor. The floor
	// that covers it is that of the latest probe whose SCN is at or below
	// end (the anchor: the transaction committed after that probe's SCN, so
	// it was listed by it or began after it). Probes not yet covered by the
	// on-disk SCN wait in pending.
	anchor := probeMark{scn: start.Commit, floor: start.From()}
	if !fromGiven {
		anchor = probeMark{scn: h.scn, floor: scanFrom}
	}
	var pending []probeMark
	var mined uint64 // the end of the last cycle that mined
	idle := 0
	for {
		cycleStart := time.Now()
		h, err = c.probe(ctx, mc)
		if err != nil {
			if ctx.Err() != nil {
				return progressed, nil
			}
			return progressed, err
		}
		// Mine only to the on-disk SCN: a commit at or below it is in the
		// redo LogMiner reads, so a cycle never passes over one it could not
		// see. (The offset filter below, COMMIT_SCN > delivered, would
		// otherwise drop it for good once a later commit is delivered, and
		// the next cycle's floor is above its statements anyway.)
		end := min(h.scn, h.durable)
		floor := h.floor
		if !h.complete {
			floor = min(floor, scanFrom) // keep the floor in force (see probe)
		}
		pending = addProbe(pending, probeMark{scn: h.scn, floor: floor})
		// The head a caught-up stream is measured against is the SCN of the
		// latest probe the cycles have read past: everything that committed
		// by then is read. (The probe's own SCN would stay ahead of what the
		// cycles can read while the on-disk SCN lags, and an exit when caught
		// up would leave before reading a commit made just before it.)
		for _, p := range pending {
			if p.scn <= end {
				c.head.mu.Lock()
				c.head.scn, c.head.when = p.scn, time.Now()
				c.head.mu.Unlock()
			}
		}
		anchor, pending = promote(anchor, pending, end)
		next := max(min(anchor.floor, end), scanFrom)

		got := 0
		c.log.Debug("mining cycle", "from", scanFrom, "end", end, "scn", h.scn, "next", next, "yielded", c.yielded.get().Commit, "fed", c.fed)
		// A cycle whose end has not moved has nothing new to read: no redo
		// was written since the last one.
		if end > scanFrom && end > mined {
			mined = end
			n, merr := c.cycle(ctx, mc, scanFrom, next, end, h.offset, batcher, deliver, stop)
			if merr != nil {
				if ctx.Err() != nil {
					return progressed, nil
				}
				if errors.Is(merr, errConsumerStopped) {
					return progressed, nil
				}
				var st *stopError
				if errors.As(merr, &st) {
					return st.progressed, st.err
				}
				return progressed, merr
			}
			got = n
		}
		scanFrom = next
		if got > 0 {
			idle = 0
		} else {
			idle++
		}
		if b, due := batcher.Due(time.Now()); due {
			if !deliver(b) {
				return progressed, nil
			}
		}
		_, pending := batcher.Deadline()
		if !pending {
			c.caught.raise(mk(end, 0))
		}
		// An idle stream still commits where it has read to, so the redo it
		// no longer needs can be archived and deleted (heartbeat.go).
		if off, ok := idleBeat(beatInput{Got: got, Pending: pending, Oldest: h.oldest, End: end, Next: next,
			Delivered: max(c.yielded.get().Commit, c.fed), Since: time.Since(lastCommit), Interval: c.heartbeat}); ok {
			c.log.Debug("idle heartbeat", "offset", off.Payload())
			if !deliver(cdc.ChangeBatch{Schema: c.shapeNow().schema, End: off}) {
				return progressed, nil
			}
		}

		// A cycle costs the database a START_LOGMNR even when nothing changed,
		// so an idle table is polled half as often after ten empty cycles; the
		// first change after that waits at most twice the interval.
		wait := c.poll - time.Since(cycleStart)
		if idle > 10 {
			wait = 2*c.poll - time.Since(cycleStart)
		}
		if wait > maxIdleWait && wait > c.poll {
			wait = max(maxIdleWait, c.poll)
		}
		if dl, ok := batcher.Deadline(); ok {
			if d := time.Until(dl); d < wait {
				wait = d
			}
		}
		if wait < 0 {
			wait = 0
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

// probeMark is a probe's SCN and floor: every transaction that commits after
// scn has its statements at or after floor.
type probeMark struct{ scn, floor uint64 }

// maxPending bounds the probes kept while the on-disk SCN lags (an idle
// database writes no redo, so it can lag for as long as it stays idle).
const maxPending = 64

// addProbe appends a probe, replacing the newest one when the list is full:
// dropping a probe only makes a later promote pick an older anchor, whose
// floor is lower, which reads more but misses nothing.
func addProbe(ps []probeMark, p probeMark) []probeMark {
	if len(ps) > 0 && ps[len(ps)-1].scn >= p.scn {
		return ps
	}
	if len(ps) >= maxPending {
		ps[len(ps)-1] = p
		return ps
	}
	return append(ps, p)
}

// promote makes the latest pending probe whose SCN is at or below end the
// anchor and drops it and those before it.
func promote(anchor probeMark, ps []probeMark, end uint64) (probeMark, []probeMark) {
	i := 0
	for i < len(ps) && ps[i].scn <= end {
		if ps[i].scn >= anchor.scn {
			anchor = ps[i]
		}
		i++
	}
	return anchor, append(ps[:0], ps[i:]...)
}

// stopError carries a typed error out of a cycle after the pending batch has
// been flushed.
type stopError struct {
	err        error
	progressed bool
}

func (e *stopError) Error() string { return e.err.Error() }

// scnAt maps a time to the SCN of that moment. TIMESTAMP_TO_SCN reads the
// database's own clock, so the UTC time is moved by the clock's offset first.
func (c *conn) scnAt(ctx context.Context, q querier, t time.Time, offset time.Duration) (uint64, error) {
	var n uint64
	local := t.UTC().Add(offset)
	local = time.Date(local.Year(), local.Month(), local.Day(), local.Hour(), local.Minute(), local.Second(), 0, time.UTC)
	err := q.QueryRowContext(ctx, `SELECT TIMESTAMP_TO_SCN(CAST(:1 AS DATE)) FROM DUAL`, local).Scan(&n)
	if err != nil {
		return 0, failure("mapping a time to an SCN (the database keeps that mapping for about five days)", err)
	}
	return n, nil
}

// cycle mines [from, end] once: it names the logs, opens a LogMiner session,
// reads the table's statements and closes the session. It returns the number
// of changes read. next is the floor the following cycle starts at, which is
// also what the offsets of the last transaction carry.
//
// A transaction of the table that committed in the range but began before
// from comes back without its early statements, and LogMiner says so: its
// rows carry START_SCN 0 (the start was not read). The floor exists so that
// never happens; when it does anyway the cycle is mined again from further
// back (each time twice as far) until the transaction is whole, rather than
// handing over half of it.
func (c *conn) cycle(ctx context.Context, mc *sql.Conn, from, next, end uint64, offset time.Duration,
	batcher *cdc.Batcher, deliver func(cdc.ChangeBatch) bool, stop func(error) (bool, error)) (int, error) {

	total, gone, step := 0, 0, max(end-from, 1024)
	for {
		logs, err := listLogs(ctx, mc)
		if err != nil {
			return total, err
		}
		plan, err := planLogs(logs, from, end)
		if err != nil {
			return total, err
		}
		if len(plan) == 0 {
			return total, nil
		}
		if _, err := mc.ExecContext(ctx, addLogsBlock(plan)); err != nil {
			if isLogGone(err) && gone < 2 {
				gone++
				continue // a log switch or a purge raced the listing; list again
			}
			return total, c.minerError("naming the redo logs", err, from)
		}
		n, err := c.mineRange(ctx, mc, from, next, end, offset, batcher, deliver, stop)
		total += n
		var part *partialError
		switch {
		case err != nil && isLogGone(err) && gone < 2:
			gone++
			continue
		case errors.As(err, &part):
			oldest, _ := oldestAvailable(logs)
			if from <= oldest {
				return total, cdc.Errorf(cdc.ErrPositionUnavailable,
					"transaction %s on %s committed at SCN %d began before the oldest redo log still available (SCN %d), so its first statements cannot be read", part.xid, c.cfg.Table, part.commit, oldest)
			}
			lower := oldest
			if from-oldest > step {
				lower = from - step
			}
			c.log.Warn("a transaction began before the mined range; mining it again from further back",
				"xid", part.xid, "commit", part.commit, "from", from, "again", lower)
			from, step = lower, step*2
			continue
		}
		return total, err
	}
}

// partialError is a transaction LogMiner returned without its start.
type partialError struct {
	xid    string
	commit uint64
}

func (e *partialError) Error() string {
	return fmt.Sprintf("transaction %s (commit SCN %d) began before the mined range", e.xid, e.commit)
}

func isLogGone(err error) bool {
	switch oraCode(err) {
	case 1291, 308, 1284, 1285, 1289, 1294, 1295, 17503:
		return true
	}
	return false
}

// minerError classifies a failure of LogMiner itself.
func (c *conn) minerError(what string, err error, from uint64) error {
	switch code := oraCode(err); {
	case isLogGone(err):
		return cdc.Errorf(cdc.ErrPositionUnavailable,
			"a redo log needed from SCN %d is gone (ORA-%05d): archived logs were deleted before the stream read them. Read the table again with snapshot \"when-needed\" or empty the target; keep archived logs longer than the stream may be down", from, code)
	case code == 1031 || code == 942 || code == 1306 || code == 6550 || code == 1307:
		return cdc.Errorf(cdc.ErrPrivilege, "%s: the login cannot run LogMiner (ORA-%05d). GRANT LOGMINING, EXECUTE ON SYS.DBMS_LOGMNR and SELECT ANY TRANSACTION (or SELECT_CATALOG_ROLE and EXECUTE_CATALOG_ROLE) to %s",
			what, code, c.cat.user())
	}
	return failure(what, err)
}

// mineRange starts LogMiner over the named logs and feeds the rows to the
// batcher. last is the offset floor.
func (c *conn) mineRange(ctx context.Context, mc *sql.Conn, from, next, end uint64, offset time.Duration,
	batcher *cdc.Batcher, deliver func(cdc.ChangeBatch) bool, stop func(error) (bool, error)) (int, error) {

	start := fmt.Sprintf(`BEGIN DBMS_LOGMNR.START_LOGMNR(STARTSCN => %d, ENDSCN => %d, OPTIONS => DBMS_LOGMNR.DICT_FROM_ONLINE_CATALOG + DBMS_LOGMNR.COMMITTED_DATA_ONLY + DBMS_LOGMNR.NO_ROWID_IN_STMT + DBMS_LOGMNR.NO_SQL_DELIMITER); END;`, from, end)
	if _, err := mc.ExecContext(ctx, start); err != nil {
		return 0, c.minerError("starting LogMiner", err, from)
	}
	defer func() {
		ectx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		_, _ = mc.ExecContext(ectx, `BEGIN DBMS_LOGMNR.END_LOGMNR; END;`)
	}()

	c.mu.Lock()
	conID, objID := c.cat.tableConID(), c.cat.Table.ObjectID
	c.mu.Unlock()
	delivered := max(c.yielded.get().Commit, c.fed)
	// By name, and by the table's object number: once a table is renamed
	// LogMiner prints every row of it, the ones before the rename too, under
	// the new name, and only the DDL keeps the old; DATA_OBJ# is the table's
	// number through a rename and a truncate (a partitioned table's rows carry
	// their partitions' numbers, which the name still finds).
	rows, err := mc.QueryContext(ctx, `SELECT COMMIT_SCN, XID, OPERATION_CODE, CSF, COMMIT_TIMESTAMP, SQL_REDO, START_SCN FROM V$LOGMNR_CONTENTS
		WHERE ((SEG_OWNER = :1 AND TABLE_NAME = :2) OR DATA_OBJ# = :3) AND SRC_CON_ID = :4 AND OPERATION_CODE IN (1, 2, 3, 5) AND COMMIT_SCN > :5 AND COMMIT_SCN <= :6`,
		c.owner, c.table, objID, conID, int64(delivered), int64(end)) // #nosec G115 -- delivered and end are SCNs read from Oracle or a resumed offset: an SCN Oracle reports stays under its reasonable-SCN limit (at most 96K a second since 1988, about 2^47), and ParseSCN refuses a resumed one at 2^63 or more
	if err != nil {
		return 0, c.minerError("reading V$LOGMNR_CONTENTS", err, from)
	}
	defer rows.Close()

	count := 0
	feed := &rowFeed{
		offset: offset,
		mem:    c.cfg.Memory,
		decode: func(text string) (cdc.Change, bool, error) {
			st, err := parseRedo(text)
			if err != nil {
				return cdc.Change{}, false, err
			}
			// The query is already the table's (see above); a statement that
			// names another table is the same one after a rename.
			sh := c.shapeNow()
			ch, err := sh.decode(st)
			ch.Source.Table = c.cfg.Table
			return ch, true, err
		},
		schema: func() *cdc.Schema { return c.shapeNow().schema },
		emit: func(g *group, last bool) error {
			floor := from
			if last {
				floor = next
			}
			n, err := c.emit(ctx, g, floor, batcher, deliver, stop)
			count += n
			return err
		},
	}
	var commit sql.NullInt64
	var xid []byte
	var op, csf int
	var ct sql.NullTime
	var redo sql.NullString
	var began sql.NullInt64
	for rows.Next() {
		if err := rows.Scan(&commit, &xid, &op, &csf, &ct, &redo, &began); err != nil {
			return count, failure("reading V$LOGMNR_CONTENTS", err)
		}
		// COMMITTED_DATA_ONLY gives a transaction's start SCN only when its
		// start is in the range: a change without one is of a transaction
		// that began before from (see cycle). The group it belongs to has
		// not been emitted yet, so nothing of it is handed over.
		if op != 5 && (!began.Valid || began.Int64 <= 0 || uint64(began.Int64) < from) {
			return count, &partialError{xid: fmt.Sprintf("%x", xid), commit: uint64(commit.Int64)} // #nosec G115 -- commit is COMMIT_SCN scanned into an int64 and filtered COMMIT_SCN > delivered >= 0, so it is positive
		}
		var when time.Time
		if ct.Valid {
			when = ct.Time
		}
		if err := feed.add(minerRow{Commit: uint64(commit.Int64), XID: xid, Op: op, CSF: csf == 1, Time: when, Redo: redo.String}); err != nil { // #nosec G115 -- commit is COMMIT_SCN scanned into an int64 and filtered COMMIT_SCN > delivered >= 0, so it is positive
			return count, err
		}
	}
	if err := rows.Err(); err != nil {
		return count, c.minerError("reading V$LOGMNR_CONTENTS", err, from)
	}
	if err := feed.end(); err != nil {
		return count, err
	}
	return count, nil
}

// minerRow is one row of V$LOGMNR_CONTENTS.
type minerRow struct {
	Commit uint64
	XID    []byte
	Op     int
	// CSF says the statement continues in the next row (SQL_REDO is cut at
	// 4000 bytes).
	CSF bool
	// Time is COMMIT_TIMESTAMP as the database's clock prints it.
	Time time.Time
	Redo string
}

// rowFeed turns the rows of a LogMiner session into groups: the statements of
// the transactions that committed at one SCN. COMMITTED_DATA_ONLY returns
// transactions whole and in commit order; the feed joins a statement split
// over rows, refuses rows out of order, and closes a group when the commit SCN
// moves. Transactions that share a commit SCN are one group, so a batch is
// never cut between them (the offset is the SCN, and a restart skips what is
// at or below it).
type rowFeed struct {
	offset time.Duration
	decode func(text string) (cdc.Change, bool, error)
	schema func() *cdc.Schema
	emit   func(g *group, last bool) error
	mem    cdc.Memory // what a group may hold in memory

	buf  strings.Builder
	cur  *group
	last uint64
}

func (f *rowFeed) add(r minerRow) error {
	if r.CSF {
		f.buf.WriteString(r.Redo)
		return nil
	}
	text := r.Redo
	if f.buf.Len() > 0 {
		f.buf.WriteString(r.Redo)
		text = f.buf.String()
		f.buf.Reset()
	}
	if r.Commit < f.last {
		return cdc.Errorf(cdc.ErrProtocol, "LogMiner returned commit SCN %d after %d: rows are not in commit order", r.Commit, f.last)
	}
	f.last = r.Commit
	if f.cur != nil && f.cur.commit != r.Commit {
		g := f.cur
		f.cur = nil
		if err := f.emit(g, false); err != nil {
			return err
		}
	}
	if f.cur == nil {
		f.cur = &group{commit: r.Commit, xid: fmt.Sprintf("%x", r.XID), buf: cdc.NewTxBuffer(f.mem)}
		if !r.Time.IsZero() {
			t := r.Time
			f.cur.time = time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), 0, time.UTC).Add(-f.offset)
		}
	}
	if r.Op == 5 {
		f.cur.ddl = append(f.cur.ddl, text)
		return nil
	}
	ch, relevant, err := f.decode(text)
	if err != nil {
		return err
	}
	if !relevant {
		return nil
	}
	if err := f.cur.buf.Add(ch); err != nil {
		return err
	}
	f.cur.schema = f.schema()
	return nil
}

// end closes the group in progress: the last of the cycle.
func (f *rowFeed) end() error {
	if f.cur == nil {
		return nil
	}
	g := f.cur
	f.cur = nil
	return f.emit(g, true)
}

var (
	ddlDrop     = regexp.MustCompile(`(?is)^\s*drop\s+table\b`)
	ddlTruncate = regexp.MustCompile(`(?is)^\s*truncate\s+table\b`)
	ddlRename   = regexp.MustCompile(`(?is)^\s*(alter\s+table\s+.*\brename\s+to\b|rename\s+)`)
)

// emit hands one commit's statements on: a transaction to the batcher, or
// for DDL on the table, the schema change it makes.
func (c *conn) emit(ctx context.Context, g *group, floor uint64, batcher *cdc.Batcher, deliver func(cdc.ChangeBatch) bool, stop func(error) (bool, error)) (int, error) {
	if g.commit <= max(c.yielded.get().Commit, c.fed) {
		return 0, nil // handed over before a reconnect, or already in the batcher
	}
	if !c.cfg.StartAfter.IsZero() && !g.time.IsZero() && g.time.Before(c.cfg.StartAfter) {
		return 0, nil
	}
	end := mk(g.commit, floor)
	halt := func(err error) error {
		p, e := stop(err)
		return &stopError{err: e, progressed: p}
	}
	if len(g.ddl) > 0 {
		sh := c.shapeNow()
		var truncated bool
		for _, text := range g.ddl {
			switch {
			case ddlDrop.MatchString(text):
				return 0, halt(cdc.Errorf(cdc.ErrTableDropped, "%s was dropped while streaming", c.cfg.Table))
			case ddlRename.MatchString(text):
				return 0, halt(cdc.Errorf(cdc.ErrTableRenamed, "%s was renamed while streaming; the stream follows a table by name", c.cfg.Table))
			case ddlTruncate.MatchString(text):
				truncated = true
			}
		}
		if truncated {
			tx := cdc.Tx{ID: txID(g), CommitTime: g.time, End: end, Changes: []cdc.Change{{Op: cdc.Truncate, Schema: sh.schema,
				Source: cdc.Source{Table: c.cfg.Table, TxID: txID(g), CommitTime: g.time, Position: end}}}}
			c.fed = g.commit
			for _, b := range batcher.Add(tx, sh.schema, time.Now()) {
				if !deliver(b) {
					return 0, errConsumerStopped
				}
			}
			return 1, nil
		}
		if _, err := c.reload(ctx); err != nil {
			if cdc.IsFatal(err) {
				return 0, halt(err)
			}
			return 0, err
		}
		return 0, nil
	}
	n := g.buf.Len()
	if n == 0 {
		return 0, nil
	}
	c.log.Debug("transaction", "commit", g.commit, "changes", n, "floor", floor)
	tx, err := g.buf.Tx(txID(g), g.time, end)
	if err != nil {
		return 0, err
	}
	c.fed = g.commit
	for _, b := range batcher.Add(tx, g.schema, time.Now()) {
		if !deliver(b) {
			return 0, errConsumerStopped
		}
	}
	return n, nil
}

func txID(g *group) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(g.xid))
	return h.Sum32() ^ uint32(g.commit) // #nosec G115 -- the commit SCN's low 32 bits are mixed into a 32-bit FNV hash on purpose; the id is informational, the full SCN is the transaction's End offset
}
