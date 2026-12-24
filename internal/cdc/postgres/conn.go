package postgres

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/sources"
)

// snapshotBatchRows is how many rows one snapshot frame holds.
const snapshotBatchRows = 8192

type conn struct {
	cfg  cdc.Config
	dsn  string
	log  *slog.Logger
	nspc string
	tbl  string
	dec  *decoder

	mu   sync.Mutex // guards ctrl
	ctrl *pgx.Conn

	// repl is a replication connection already open: the one that created the
	// slot and exported the snapshot, which the stream then continues on.
	repl *pgconn.PgConn

	sendMu    sync.Mutex
	live      *pgconn.PgConn // the session's connection, for an immediate Ack
	acked     atomic.Uint64  // highest LSN the consumer has made durable
	sentAck   atomic.Uint64  // highest LSN reported to the server
	yielded   atomic.Uint64  // highest transaction end handed to the consumer
	caught    atomic.Uint64  // server end of log at the last keepalive with nothing pending
	closeOnce sync.Once
}

func open(cfg cdc.Config) (cdc.Connector, error) {
	dsn, err := sources.PostgresDSN(cfg.Connection)
	if err != nil {
		return nil, err
	}
	nspc, tbl, ok := strings.Cut(cfg.Table, ".")
	if !ok || nspc == "" || tbl == "" {
		return nil, cdc.Errorf("MISSING_TABLE", "a postgres cdc source names its table as schema.table, not %q", cfg.Table)
	}
	if strings.TrimSpace(cfg.Publication) == "" {
		return nil, cdc.Errorf(cdc.ErrOptionMissing, "the postgres driver needs the option %q and the document did not give it", "publication")
	}
	if strings.TrimSpace(cfg.Slot) == "" {
		return nil, cdc.Errorf(cdc.ErrOptionMissing, "the postgres driver needs the option %q and the document did not give it", "slot")
	}
	cfg.Batch = cfg.Batch.Defaults()
	if cfg.Heartbeat <= 0 {
		cfg.Heartbeat = 10 * time.Second
	}
	if cfg.RetryMin <= 0 {
		cfg.RetryMin = 250 * time.Millisecond
	}
	if cfg.RetryMax <= 0 {
		cfg.RetryMax = 30 * time.Second
	}
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	dec := newDecoder(cfg.Table, cfg.Declared, cfg.Keys)
	dec.mem = cfg.Memory
	return &conn{
		cfg: cfg, dsn: dsn, log: cfg.Log.With("slot", cfg.Slot),
		nspc: nspc, tbl: tbl,
		dec: dec,
	}, nil
}

// failure turns a driver error into one that never carries the DSN or a row:
// the connection string holds a password.
func failure(what string, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) {
		return fmt.Errorf("%s: %w", what, context.Canceled)
	}
	var pe *pgconn.PgError
	if errors.As(err, &pe) {
		return fmt.Errorf("%s: %s (SQLSTATE %s)", what, pe.Message, pe.Code)
	}
	return fmt.Errorf("%s: %v", what, scrub(err.Error()))
}

// scrub drops a connection string from an error's text.
func scrub(s string) string {
	if i := strings.Index(s, "postgres://"); i >= 0 {
		return s[:i] + "(connection string withheld)"
	}
	return s
}

func (c *conn) control(ctx context.Context) (*pgx.Conn, error) {
	if c.ctrl != nil && !c.ctrl.IsClosed() {
		return c.ctrl, nil
	}
	cc, err := pgx.Connect(ctx, c.dsn)
	if err != nil {
		return nil, cdc.Errorf("CONNECTION_UNAVAILABLE", "%v", failure("postgres", err))
	}
	c.ctrl = cc
	return cc, nil
}

func (c *conn) dialRepl(ctx context.Context) (*pgconn.PgConn, error) {
	cfg, err := pgconn.ParseConfig(c.dsn)
	if err != nil {
		return nil, cdc.Errorf("CONNECTION_UNAVAILABLE", "invalid connection URL")
	}
	cfg.RuntimeParams["replication"] = "database"
	rc, err := pgconn.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, failure("replication connection", err)
	}
	return rc, nil
}

type querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// readSchema reads the table's shape, key and replica identity from the
// catalog, through q, which may be the snapshot's own transaction.
func (c *conn) readSchema(ctx context.Context, q querier) (*cdc.Schema, error) {
	ident := pgx.Identifier{c.nspc, c.tbl}.Sanitize()
	rows, err := q.Query(ctx, `
		SELECT a.attname, a.atttypid::int8, a.atttypmod, c.relreplident::text
		FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid
		WHERE a.attrelid = $1::regclass AND a.attnum > 0 AND NOT a.attisdropped
		ORDER BY a.attnum`, ident)
	if err != nil {
		if strings.Contains(err.Error(), "does not exist") {
			return nil, cdc.Errorf(cdc.ErrTableNotFound, "%s does not exist", c.cfg.Table)
		}
		return nil, failure("reading the table's columns", err)
	}
	var fields []frame.Field
	types := map[string]string{}
	var replident string
	for rows.Next() {
		var name string
		var oid, typmod int64
		if err := rows.Scan(&name, &oid, &typmod, &replident); err != nil {
			rows.Close()
			return nil, failure("reading the table's columns", err)
		}
		fields = append(fields, fieldFor(name, uint32(oid), int32(typmod), c.cfg.Declared[name])) // #nosec G115 -- oid is pg_attribute.atttypid, an unsigned 32-bit oid cast to int8; typmod is atttypmod, an int4
		types[name] = typeKey(uint32(oid), int32(typmod))                                         // #nosec G115 -- oid is pg_attribute.atttypid, an unsigned 32-bit oid cast to int8; typmod is atttypmod, an int4
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		if strings.Contains(err.Error(), "does not exist") {
			return nil, cdc.Errorf(cdc.ErrTableNotFound, "%s does not exist", c.cfg.Table)
		}
		return nil, failure("reading the table's columns", err)
	}
	if len(fields) == 0 {
		return nil, cdc.Errorf(cdc.ErrTableNotFound, "%s has no columns or does not exist", c.cfg.Table)
	}

	// The primary key and the replica-identity index.
	krows, err := q.Query(ctx, `
		SELECT a.attname, i.indisprimary, i.indisreplident
		FROM pg_index i
		JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord) ON true
		JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
		WHERE i.indrelid = $1::regclass AND (i.indisprimary OR i.indisreplident)
		ORDER BY k.ord`, ident)
	if err != nil {
		return nil, failure("reading the table's key", err)
	}
	var pk, ri []string
	for krows.Next() {
		var name string
		var isPK, isRI bool
		if err := krows.Scan(&name, &isPK, &isRI); err != nil {
			krows.Close()
			return nil, failure("reading the table's key", err)
		}
		if isPK {
			pk = append(pk, name)
		}
		if isRI {
			ri = append(ri, name)
		}
	}
	krows.Close()
	if err := krows.Err(); err != nil {
		return nil, failure("reading the table's key", err)
	}

	s := &cdc.Schema{Table: c.cfg.Table, Version: 1, Fields: fields, Types: types}
	flagged := pk
	switch replident {
	case "f":
		s.Identity, s.IdentityColumns = "full", names(fields)
	case "i":
		s.Identity, s.IdentityColumns, flagged = "index", ri, ri
	case "n":
		s.Identity = "nothing"
	default:
		s.Identity, s.IdentityColumns = "default", pk
	}
	s.Key = flagged
	if len(c.cfg.Keys) > 0 {
		s.Key = c.cfg.Keys
	}
	return s, nil
}

// Schema implements cdc.Connector.
func (c *conn) Schema(ctx context.Context, table string) (*cdc.Schema, error) {
	if table != c.cfg.Table {
		return nil, cdc.Errorf(cdc.ErrTableNotFound, "this connector reads %s, not %s", c.cfg.Table, table)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	cc, err := c.control(ctx)
	if err != nil {
		return nil, err
	}
	s, err := c.readSchema(ctx, cc)
	if err != nil {
		return nil, err
	}
	if err := CheckIdentity(s, c.cfg.Keys); err != nil {
		return nil, err
	}
	if c.dec.schema == nil {
		c.dec.schema = s
	}
	return s, nil
}

// ensurePublication creates the publication when it is absent and checks the
// table is in it and that it publishes what a merge needs.
func (c *conn) ensurePublication(ctx context.Context) error {
	cc, err := c.control(ctx)
	if err != nil {
		return err
	}
	var ins, upd, del bool
	err = cc.QueryRow(ctx,
		`SELECT pubinsert, pubupdate, pubdelete FROM pg_publication WHERE pubname = $1`, c.cfg.Publication).
		Scan(&ins, &upd, &del)
	if errors.Is(err, pgx.ErrNoRows) {
		sql := fmt.Sprintf("CREATE PUBLICATION %s FOR TABLE %s",
			pgx.Identifier{c.cfg.Publication}.Sanitize(), pgx.Identifier{c.nspc, c.tbl}.Sanitize())
		if _, err := cc.Exec(ctx, sql); err != nil {
			return cdc.Errorf(cdc.ErrPublication, "publication %q does not exist and could not be created: %v; create it with: %s",
				c.cfg.Publication, failure("create publication", err), sql)
		}
		c.log.Info("created publication", "publication", c.cfg.Publication)
		return nil
	}
	if err != nil {
		return failure("reading the publication", err)
	}
	if !ins || !upd || !del {
		return cdc.Errorf(cdc.ErrPublication, "publication %q does not publish every insert, update and delete; a merge cannot follow a table that hides some of them", c.cfg.Publication)
	}
	var n int
	if err := cc.QueryRow(ctx,
		`SELECT count(*) FROM pg_publication_tables WHERE pubname = $1 AND schemaname = $2 AND tablename = $3`,
		c.cfg.Publication, c.nspc, c.tbl).Scan(&n); err != nil {
		return failure("reading the publication's tables", err)
	}
	if n == 0 {
		return cdc.Errorf(cdc.ErrNotPublished, "%s is not in publication %q; run: ALTER PUBLICATION %s ADD TABLE %s",
			c.cfg.Table, c.cfg.Publication, pgx.Identifier{c.cfg.Publication}.Sanitize(), pgx.Identifier{c.nspc, c.tbl}.Sanitize())
	}
	return nil
}

type slotState struct {
	exists    bool
	active    bool
	confirmed pglogrepl.LSN
	restart   pglogrepl.LSN
	status    string
}

func (c *conn) slot(ctx context.Context) (slotState, error) {
	cc, err := c.control(ctx)
	if err != nil {
		return slotState{}, err
	}
	var confirmed, restart *string
	var status *string
	var active bool
	err = cc.QueryRow(ctx, `
		SELECT confirmed_flush_lsn::text, restart_lsn::text, wal_status, active
		FROM pg_replication_slots WHERE slot_name = $1 AND slot_type = 'logical' AND database = current_database()`,
		c.cfg.Slot).Scan(&confirmed, &restart, &status, &active)
	if errors.Is(err, pgx.ErrNoRows) {
		return slotState{}, nil
	}
	if err != nil {
		return slotState{}, failure("reading the replication slot", err)
	}
	st := slotState{exists: true, active: active}
	if confirmed != nil {
		st.confirmed, _ = pglogrepl.ParseLSN(*confirmed)
	}
	if restart != nil {
		st.restart, _ = pglogrepl.ParseLSN(*restart)
	}
	if status != nil {
		st.status = *status
	}
	return st, nil
}

// Snapshot implements cdc.Connector.
//
// The slot is created on a replication connection with EXPORT_SNAPSHOT: the
// server gives back the slot's consistent point, the log position from which
// the slot will stream, and a snapshot that sees exactly the rows committed
// before it. The table is read inside that snapshot, so every row is either in
// the read or in a change after the consistent point, and never both.
func (c *conn) Snapshot(ctx context.Context, table string) (frame.Stream, cdc.Offset, error) {
	if table != c.cfg.Table {
		return nil, nil, cdc.Errorf(cdc.ErrTableNotFound, "this connector reads %s, not %s", c.cfg.Table, table)
	}
	c.mu.Lock()
	err := c.ensurePublication(ctx)
	var st slotState
	if err == nil {
		st, err = c.slot(ctx)
	}
	c.mu.Unlock()
	if err != nil {
		return nil, nil, err
	}
	if st.exists {
		// A slot left by an earlier attempt starts somewhere the new snapshot
		// does not, so it is replaced. Only a slot of this name, which this
		// block owns.
		if st.active {
			return nil, nil, cdc.Errorf(cdc.ErrSlotActive, "replication slot %q is in use by another process", c.cfg.Slot)
		}
		c.mu.Lock()
		cc, err := c.control(ctx)
		if err == nil {
			_, err = cc.Exec(ctx, `SELECT pg_drop_replication_slot($1)`, c.cfg.Slot)
		}
		c.mu.Unlock()
		if err != nil {
			return nil, nil, failure("dropping the old replication slot", err)
		}
	}
	if c.repl != nil {
		_ = c.repl.Close(ctx)
		c.repl = nil
	}
	rc, err := c.dialRepl(ctx)
	if err != nil {
		return nil, nil, err
	}
	res, err := pglogrepl.CreateReplicationSlot(ctx, rc, c.cfg.Slot, "pgoutput",
		pglogrepl.CreateReplicationSlotOptions{SnapshotAction: "EXPORT_SNAPSHOT", Mode: pglogrepl.LogicalReplication})
	if err != nil {
		_ = rc.Close(ctx)
		return nil, nil, failure("creating the replication slot", err)
	}
	lsn, err := pglogrepl.ParseLSN(res.ConsistentPoint)
	if err != nil {
		_ = rc.Close(ctx)
		return nil, nil, cdc.Errorf(cdc.ErrProtocol, "the server gave an unreadable consistent point %q", res.ConsistentPoint)
	}
	c.repl = rc

	sc, err := pgx.Connect(ctx, c.dsn)
	if err != nil {
		return nil, nil, cdc.Errorf("CONNECTION_UNAVAILABLE", "%v", failure("snapshot connection", err))
	}
	tx, err := sc.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		sc.Close(ctx)
		return nil, nil, failure("snapshot transaction", err)
	}
	if _, err := tx.Exec(ctx, fmt.Sprintf("SET TRANSACTION SNAPSHOT '%s'", strings.ReplaceAll(res.SnapshotName, "'", ""))); err != nil {
		_ = tx.Rollback(ctx)
		sc.Close(ctx)
		return nil, nil, failure("importing the slot's snapshot", err)
	}
	schema, err := c.readSchema(ctx, tx)
	if err == nil {
		err = CheckIdentity(schema, c.cfg.Keys)
	}
	if err != nil {
		_ = tx.Rollback(ctx)
		sc.Close(ctx)
		return nil, nil, err
	}
	// The stream's first Relation message is compared with this: the shape the
	// snapshot saw.
	c.dec.schema = schema

	cols := make([]string, len(schema.Fields))
	for i, f := range schema.Fields {
		cols[i] = pgx.Identifier{f.Name}.Sanitize()
	}
	query := fmt.Sprintf("SELECT %s FROM %s", strings.Join(cols, ", "), pgx.Identifier{c.nspc, c.tbl}.Sanitize())
	rows, err := tx.Query(ctx, query, pgx.QueryResultFormats{pgx.TextFormatCode})
	if err != nil {
		_ = tx.Rollback(ctx)
		sc.Close(ctx)
		return nil, nil, failure("reading the table", err)
	}

	stream := func(yield func(*frame.Frame, error) bool) {
		defer func() {
			rows.Close()
			_ = tx.Rollback(context.Background())
			sc.Close(context.Background())
		}()
		batch := frame.NewSized(schema.Fields, snapshotBatchRows)
		meter := c.cfg.NewRowMeter()
		row := make([]frame.Value, len(schema.Fields))
		for rows.Next() {
			raw := rows.RawValues()
			for i, f := range schema.Fields {
				if raw[i] == nil {
					row[i] = frame.NullOf(f.Kind)
				} else {
					row[i] = parseValue(string(raw[i]), f)
				}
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
				batch = frame.NewSized(schema.Fields, snapshotBatchRows)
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
	return stream, LSN(lsn), nil
}

// Resumable implements cdc.Connector.
func (c *conn) Resumable(ctx context.Context, from cdc.Offset) error {
	l, ok := from.(LSN)
	if !ok {
		return cdc.Errorf(cdc.ErrBadOffset, "%s is not a postgres offset", cdc.Format(from))
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	st, err := c.slot(ctx)
	if err != nil {
		return err
	}
	switch {
	case !st.exists:
		return cdc.Errorf(cdc.ErrPositionUnavailable,
			"replication slot %q does not exist, so the log from %s is gone", c.cfg.Slot, cdc.Format(from))
	case st.status == "lost":
		return cdc.Errorf(cdc.ErrPositionUnavailable,
			"replication slot %q lost its WAL (max_slot_wal_keep_size was exceeded); the log from %s is gone", c.cfg.Slot, cdc.Format(from))
	case st.confirmed > pglogrepl.LSN(l):
		return cdc.Errorf(cdc.ErrPositionUnavailable,
			"%s is behind replication slot %q's confirmed position %s: Postgres has already been told it may recycle the log before it, "+
				"and a slot cannot be moved back. Replay is possible only from a position at or after %s",
			cdc.Format(from), c.cfg.Slot, st.confirmed, st.confirmed)
	}
	return nil
}

// Head implements cdc.Connector.
func (c *conn) Head(ctx context.Context) (cdc.Offset, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	cc, err := c.control(ctx)
	if err != nil {
		return nil, err
	}
	var s string
	if err := cc.QueryRow(ctx, `SELECT pg_current_wal_lsn()::text`).Scan(&s); err != nil {
		return nil, failure("reading the end of the log", err)
	}
	return ParseLSN(s)
}

// CaughtUp implements cdc.Caughter.
func (c *conn) CaughtUp() cdc.Offset { return LSN(c.caught.Load()) }

// Distance implements cdc.Connector.
func (c *conn) Distance(from, to cdc.Offset) int64 {
	a, ok1 := from.(LSN)
	b, ok2 := to.(LSN)
	if !ok1 || !ok2 || b < a {
		return 0
	}
	if d := uint64(b - a); d <= math.MaxInt64 {
		return int64(d) // #nosec G115 -- d <= MaxInt64, checked on the line above
	}
	return math.MaxInt64
}

// Ack implements cdc.Connector. The standby status update is sent at once
// when a session is live, and otherwise by the next session's first message.
func (c *conn) Ack(ctx context.Context, o cdc.Offset) error {
	l, ok := o.(LSN)
	if !ok {
		return cdc.Errorf(cdc.ErrBadOffset, "%s is not a postgres offset", cdc.Format(o))
	}
	for {
		cur := c.acked.Load()
		if uint64(l) <= cur || c.acked.CompareAndSwap(cur, uint64(l)) {
			break
		}
	}
	c.sendStatus(false)
	return nil
}

// sendStatus reports the acked position to the server if there is a live
// connection and something new to say (or force).
func (c *conn) sendStatus(force bool) {
	c.sendMu.Lock()
	defer c.sendMu.Unlock()
	if c.live == nil {
		return
	}
	a := c.acked.Load()
	if a == 0 || (!force && a <= c.sentAck.Load()) {
		return
	}
	err := pglogrepl.SendStandbyStatusUpdate(context.Background(), c.live, pglogrepl.StandbyStatusUpdate{
		WALWritePosition: pglogrepl.LSN(a), WALFlushPosition: pglogrepl.LSN(a), WALApplyPosition: pglogrepl.LSN(a),
	})
	if err == nil {
		c.sentAck.Store(a)
	}
}

// Close implements cdc.Connector.
func (c *conn) Close() error {
	c.closeOnce.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		c.sendMu.Lock()
		c.live = nil
		c.sendMu.Unlock()
		if c.repl != nil {
			_ = c.repl.Close(ctx)
		}
		c.mu.Lock()
		if c.ctrl != nil {
			_ = c.ctrl.Close(ctx)
		}
		c.mu.Unlock()
	})
	return nil
}

// Stream implements cdc.Connector.
func (c *conn) Stream(ctx context.Context, from cdc.Offset) iter.Seq2[cdc.ChangeBatch, error] {
	return func(yield func(cdc.ChangeBatch, error) bool) {
		start := pglogrepl.LSN(0)
		if from != nil {
			l, ok := from.(LSN)
			if !ok {
				yield(cdc.ChangeBatch{}, cdc.Errorf(cdc.ErrBadOffset, "%s is not a postgres offset", cdc.Format(from)))
				return
			}
			start = pglogrepl.LSN(l)
			if start > pglogrepl.LSN(c.yielded.Load()) {
				c.yielded.Store(uint64(start))
			}
			if start > pglogrepl.LSN(c.acked.Load()) {
				// What the consumer starts from is already durable.
				c.acked.Store(uint64(start))
			}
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
			var pe *pgconn.PgError
			if errors.As(err, &pe) && (pe.Code == "42704" || pe.Code == "58P01") {
				yield(cdc.ChangeBatch{}, cdc.Errorf(cdc.ErrPositionUnavailable,
					"the log the stream needs is gone from the server (%s)", pe.Message))
				return
			}
			if progressed {
				backoff = c.cfg.RetryMin
			}
			c.log.Warn("replication connection lost; reconnecting", "error", failure("stream", err).Error(), "after", backoff.String())
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			if backoff *= 2; backoff > c.cfg.RetryMax {
				backoff = c.cfg.RetryMax
			}
			// Resume from what the consumer has made durable; anything past
			// that which was already handed over is filtered by the session.
			start = pglogrepl.LSN(c.acked.Load())
			if c.cfg.OnReconnect != nil {
				c.cfg.OnReconnect()
			}
		}
	}
}

// session runs one replication connection until it fails or the consumer
// stops. progressed says it delivered something, so a long-lived connection's
// eventual failure does not inherit the backoff of an earlier flap.
func (c *conn) session(ctx context.Context, start pglogrepl.LSN, yield func(cdc.ChangeBatch, error) bool) (progressed bool, err error) {
	rc := c.repl
	c.repl = nil
	if rc == nil {
		if rc, err = c.dialRepl(ctx); err != nil {
			return false, err
		}
	}
	defer func() {
		c.sendMu.Lock()
		c.live = nil
		c.sendMu.Unlock()
		ctx2, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = rc.Close(ctx2)
		cancel()
	}()

	if start == 0 {
		// No position given: the slot's own, creating it when it is not there.
		c.mu.Lock()
		st, serr := c.slot(ctx)
		if serr == nil && !st.exists {
			if serr = c.ensurePublication(ctx); serr == nil {
				c.mu.Unlock()
				res, cerr := pglogrepl.CreateReplicationSlot(ctx, rc, c.cfg.Slot, "pgoutput",
					pglogrepl.CreateReplicationSlotOptions{Mode: pglogrepl.LogicalReplication})
				c.mu.Lock()
				if cerr != nil {
					serr = failure("creating the replication slot", cerr)
				} else {
					start, _ = pglogrepl.ParseLSN(res.ConsistentPoint)
				}
			}
		} else if serr == nil {
			start = st.confirmed
		}
		c.mu.Unlock()
		if serr != nil {
			return false, serr
		}
	}

	err = pglogrepl.StartReplication(ctx, rc, c.cfg.Slot, start, pglogrepl.StartReplicationOptions{
		Mode: pglogrepl.LogicalReplication,
		PluginArgs: []string{
			"proto_version '1'",
			"publication_names '" + strings.ReplaceAll(c.cfg.Publication, "'", "''") + "'",
		},
	})
	if err != nil {
		return false, err
	}
	c.sendMu.Lock()
	c.live = rc
	c.sendMu.Unlock()
	c.sentAck.Store(0)
	c.sendStatus(true)

	batcher := cdc.NewBatcher(c.cfg.Batch)
	lastBeat := time.Now()
	deliver := func(b cdc.ChangeBatch) bool {
		progressed = true
		c.yielded.Store(uint64(b.End.(LSN)))
		return yield(b, nil)
	}

	for {
		now := time.Now()
		wake := now.Add(250 * time.Millisecond)
		if dl, ok := batcher.Deadline(); ok && dl.Before(wake) {
			wake = dl
		}
		rctx, cancel := context.WithDeadline(ctx, wake)
		raw, rerr := rc.ReceiveMessage(rctx)
		cancel()
		if rerr != nil {
			if ctx.Err() != nil {
				return progressed, nil
			}
			if !pgconn.Timeout(rerr) {
				return progressed, rerr
			}
		}
		now = time.Now()
		if b, due := batcher.Due(now); due {
			if !deliver(b) {
				return progressed, nil
			}
		}
		if now.Sub(lastBeat) >= c.cfg.Heartbeat/2 {
			c.sendStatus(true)
			lastBeat = now
		} else {
			c.sendStatus(false)
		}
		if rerr != nil {
			continue
		}
		cd, ok := raw.(*pgproto3.CopyData)
		if !ok || len(cd.Data) == 0 {
			continue
		}
		switch cd.Data[0] {
		case pglogrepl.PrimaryKeepaliveMessageByteID:
			pkm, perr := pglogrepl.ParsePrimaryKeepaliveMessage(cd.Data[1:])
			if perr != nil {
				return progressed, perr
			}
			if _, pending := batcher.Deadline(); !pending {
				c.caught.Store(uint64(pkm.ServerWALEnd))
			}
			if pkm.ReplyRequested {
				c.sendStatus(true)
				lastBeat = now
			}
		case pglogrepl.XLogDataByteID:
			xld, perr := pglogrepl.ParseXLogData(cd.Data[1:])
			if perr != nil {
				return progressed, perr
			}
			done, derr := c.dec.handle(xld.WALData)
			if derr != nil {
				return progressed, derr
			}
			if done == nil {
				continue
			}
			// A transaction at or before what was already handed over is one
			// the server sent again after a reconnect.
			if uint64(done.tx.End.(LSN)) <= c.yielded.Load() {
				continue
			}
			if !c.cfg.StartAfter.IsZero() && done.tx.CommitTime.Before(c.cfg.StartAfter) {
				continue
			}
			for _, b := range batcher.Add(done.tx, done.schema, now) {
				if !deliver(b) {
					return progressed, nil
				}
			}
		}
	}
}
