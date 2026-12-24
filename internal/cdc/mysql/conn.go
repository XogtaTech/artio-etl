package mysql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"hash/fnv"
	"iter"
	"log/slog"
	"net"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	mysqldriver "github.com/go-sql-driver/mysql"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// snapshotBatchRows is how many rows one snapshot frame holds.
const snapshotBatchRows = 8192

type conn struct {
	cfg cdc.Config
	log *slog.Logger
	db  string
	tbl string

	host, port, user, pass string
	tlsName                string
	serverID               uint32

	dec *decoder

	mu        sync.Mutex // guards ctrl and the preflight facts
	decMu     sync.Mutex // guards dec
	ctrl      *sql.DB
	pre       *facts
	collation map[uint64]string

	yielded atomic.Pointer[offsetBox] // the End of the last batch handed to the consumer
	acked   atomic.Pointer[offsetBox] // what the consumer has made durable
	caught  atomic.Pointer[offsetBox] // what the stream has received, when nothing is pending

	sizeMu sync.Mutex
	sizes  map[string]int64 // binary log sizes at the last Head, for Distance

	syncMu sync.Mutex
	syncer *replication.BinlogSyncer

	closeOnce sync.Once
}

type offsetBox struct{ o cdc.Offset }

// facts are the server settings the connector depends on.
type facts struct {
	version  string
	serverID uint32
	gtid     bool
}

func open(cfg cdc.Config) (cdc.Connector, error) {
	db, tbl, ok := strings.Cut(cfg.Table, ".")
	if !ok || db == "" || tbl == "" {
		return nil, cdc.Errorf("MISSING_TABLE", "a mysql cdc source names its table as database.table, not %q", cfg.Table)
	}
	host, port, user, pass, tlsName, props, err := parseConnection(cfg)
	if err != nil {
		return nil, err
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
	c := &conn{cfg: cfg, db: db, tbl: tbl, host: host, port: port, user: user, pass: pass, tlsName: tlsName,
		dec: newDecoder(db, tbl, cfg.Declared, cfg.Keys), sizes: map[string]int64{}}
	c.dec.mem = cfg.Memory
	if c.serverID, err = serverIDFor(cfg, props); err != nil {
		return nil, err
	}
	c.log = cfg.Log.With("table", cfg.Table, "serverId", c.serverID)
	return c, nil
}

// serverIDFor picks the replica's server id: the block's serverId option, or
// the connection's serverId property; with neither, one is derived from the
// block and table, so a block keeps its id across restarts (a restart then
// replaces its own stale registration instead of adding another).
func serverIDFor(cfg cdc.Config, props map[string]string) (uint32, error) {
	if n, err := cfg.Options.Uint32(DriverName, cdc.OptServerID); err != nil || n > 0 {
		return n, err
	}
	if v := strings.TrimSpace(props["serverId"]); v != "" {
		n, err := strconv.ParseUint(v, 10, 32)
		if err != nil || n == 0 {
			return 0, cdc.Errorf(cdc.ErrOptionInvalid, "the connection's serverId property is %q; it is an integer from 1 to 4294967295", v)
		}
		return uint32(n), nil
	}
	h := fnv.New32a()
	h.Write([]byte(cfg.Block + "/" + cfg.Table))
	if id := h.Sum32() % 4_000_000_000; id >= 1000 {
		return id, nil
	}
	return 1000 + h.Sum32()%1000, nil
}

// parseConnection reads the connection the way a table read of it does:
// mysql://user:password@host:port/db, credentials in the URL or in the
// properties, an optional jdbc: prefix.
func parseConnection(cfg cdc.Config) (host, port, user, pass, tlsName string, props map[string]string, err error) {
	c := cfg.Connection
	raw := strings.TrimPrefix(strings.TrimSpace(c.URL), "jdbc:")
	u, perr := url.Parse(raw)
	if perr != nil {
		return "", "", "", "", "", nil, cdc.Errorf("CONNECTION_UNAVAILABLE", "invalid connection URL")
	}
	if u.Scheme != "mysql" && u.Scheme != "mariadb" {
		return "", "", "", "", "", nil, cdc.Errorf(cdc.ErrUnsupportedConnection, "a mysql cdc source needs a mysql:// connection URL")
	}
	user, pass = c.Properties["user"], c.Properties["password"]
	if u.User != nil {
		if u.User.Username() != "" {
			user = u.User.Username()
		}
		if p, ok := u.User.Password(); ok {
			pass = p
		}
	}
	host, port = u.Hostname(), u.Port()
	if port == "" {
		port = "3306"
	}
	tlsName = u.Query().Get("tls")
	if tlsName == "" {
		tlsName = u.Query().Get("ssl-mode")
	}
	if _, err := tlsMode(tlsName); err != nil {
		return "", "", "", "", "", nil, err
	}
	return host, port, user, pass, tlsName, c.Properties, nil
}

// failure turns a driver error into one that never carries the password.
func failure(what string, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) {
		return fmt.Errorf("%s: %w", what, context.Canceled)
	}
	var me *mysql.MyError
	if errors.As(err, &me) {
		return fmt.Errorf("%s: %s (MySQL error %d)", what, me.Message, me.Code)
	}
	var de *mysqldriver.MySQLError
	if errors.As(err, &de) {
		return fmt.Errorf("%s: %s (MySQL error %d)", what, de.Message, de.Number)
	}
	return fmt.Errorf("%s: %v", what, err)
}

// typed maps the errors a server gives that no retry cures to typed ones.
func typed(what string, err error) error {
	var code uint16
	var msg string
	var me *mysql.MyError
	var de *mysqldriver.MySQLError
	switch {
	case errors.As(err, &me):
		code, msg = me.Code, me.Message
	case errors.As(err, &de):
		code, msg = de.Number, de.Message
	default:
		return failure(what, err)
	}
	switch code {
	case 1045:
		return cdc.Errorf(cdc.ErrPrivilege, "%s: the server refused the credential: %s", what, msg)
	case 1044, 1142, 1227, 1370, 1143:
		return cdc.Errorf(cdc.ErrPrivilege, "%s: %s. The connector's user needs REPLICATION SLAVE and REPLICATION CLIENT on *.*, "+
			"and SELECT and LOCK TABLES on the table: GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'user'@'%%'; "+
			"GRANT SELECT, LOCK TABLES ON `%s`.* TO 'user'@'%%'", what, msg, "<database>")
	case 1236:
		return cdc.Errorf(cdc.ErrPositionUnavailable, "%s: the server cannot send the log from the requested position: %s", what, msg)
	case 1146:
		return cdc.Errorf(cdc.ErrTableNotFound, "%s: %s", what, msg)
	}
	return failure(what, err)
}

func (c *conn) dsnConfig() *mysqldriver.Config {
	cfg := mysqldriver.NewConfig()
	cfg.User, cfg.Passwd = c.user, c.pass
	cfg.Net, cfg.Addr = "tcp", net.JoinHostPort(c.host, c.port)
	cfg.ParseTime = false
	cfg.Loc = time.UTC
	cfg.Collation = "utf8mb4_general_ci"
	cfg.AllowNativePasswords = true
	cfg.MaxAllowedPacket = 0
	cfg.Params = map[string]string{"time_zone": "'+00:00'", "sql_mode": "''"}
	switch m, _ := tlsMode(c.tlsName); m {
	case tlsVerified:
		cfg.TLSConfig = "true"
	case tlsUnverified:
		cfg.TLSConfig = "skip-verify"
	}
	return cfg
}

func (c *conn) openDB(maxConns int) (*sql.DB, error) {
	connector, err := mysqldriver.NewConnector(c.dsnConfig())
	if err != nil {
		return nil, cdc.Errorf("CONNECTION_UNAVAILABLE", "invalid connection: %v", err)
	}
	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(maxConns)
	db.SetConnMaxLifetime(0)
	return db, nil
}

func (c *conn) control(ctx context.Context) (*sql.DB, error) {
	if c.ctrl != nil {
		return c.ctrl, nil
	}
	db, err := c.openDB(2)
	if err != nil {
		return nil, err
	}
	pctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := db.PingContext(pctx); err != nil {
		db.Close()
		return nil, cdc.Errorf("CONNECTION_UNAVAILABLE", "%v", typed("mysql", err))
	}
	c.ctrl = db
	return db, nil
}

type querier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

func ident(s string) string { return "`" + strings.ReplaceAll(s, "`", "``") + "`" }

func (c *conn) qtable() string { return ident(c.db) + "." + ident(c.tbl) }

// preflight checks the server is set up to be followed, and reads its
// collations. It runs once.
func (c *conn) preflight(ctx context.Context, db *sql.DB) (*facts, error) {
	if c.pre != nil {
		return c.pre, nil
	}
	var logBin int
	var format, image, gtidMode, version string
	var serverID uint32
	var rowMeta, valueOpts sql.NullString
	err := db.QueryRowContext(ctx, `SELECT @@global.log_bin, @@global.binlog_format, @@global.binlog_row_image,
		@@global.gtid_mode, @@global.server_id, @@global.version FROM DUAL`).
		Scan(&logBin, &format, &image, &gtidMode, &serverID, &version)
	if err != nil {
		return nil, typed("reading the server's replication settings", err)
	}
	// Absent on servers that predate them.
	_ = db.QueryRowContext(ctx, `SELECT @@global.binlog_row_metadata`).Scan(&rowMeta)
	_ = db.QueryRowContext(ctx, `SELECT @@global.binlog_row_value_options`).Scan(&valueOpts)
	switch {
	case logBin == 0:
		return nil, cdc.Errorf(cdc.ErrBinlogDisabled, "the server has the binary log off (log_bin=0); change data capture reads it. Start mysqld with --log-bin and --server-id")
	case !strings.EqualFold(format, "ROW"):
		return nil, cdc.Errorf(cdc.ErrBinlogFormat, "binlog_format is %s; a row-level change stream needs ROW. Run: SET GLOBAL binlog_format = 'ROW'", format)
	case !strings.EqualFold(image, "FULL"):
		return nil, errRowImage(c.cfg.Table, fmt.Sprintf("binlog_row_image is %s", image))
	case strings.Contains(strings.ToUpper(valueOpts.String), "PARTIAL_JSON"):
		return nil, errRowImage(c.cfg.Table, "binlog_row_value_options is PARTIAL_JSON")
	}
	if c.cfg.Memory.Batch > 0 {
		var packed int
		if err := db.QueryRowContext(ctx, `SELECT @@global.binlog_transaction_compression`).Scan(&packed); err == nil && packed != 0 {
			c.log.Warn("binlog_transaction_compression is on: the server sends a transaction as one compressed event, which the client unpacks in memory " +
				"whole before the memory budget can spill it")
		}
	}
	if serverID == c.serverID {
		c.serverID = serverID ^ 0x5a5a5a5a
		if c.serverID == 0 {
			c.serverID = serverID + 1
		}
	}
	c.collation = map[uint64]string{}
	rows, err := db.QueryContext(ctx, `SELECT ID, CHARACTER_SET_NAME FROM information_schema.COLLATIONS`)
	if err != nil {
		return nil, typed("reading the server's collations", err)
	}
	for rows.Next() {
		var id uint64
		var cs string
		if err := rows.Scan(&id, &cs); err != nil {
			rows.Close()
			return nil, failure("reading the server's collations", err)
		}
		c.collation[id] = cs
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, failure("reading the server's collations", err)
	}
	collations := c.collation
	c.decMu.Lock()
	c.dec.collation = func(id uint64) string {
		if cs, ok := collations[id]; ok {
			return cs // nosemgrep: trailofbits.go.missing-unlock-before-return.missing-unlock-before-return -- every branch unlocks before it returns or launches work
		}
		return staticCollation(id) // nosemgrep: trailofbits.go.missing-unlock-before-return.missing-unlock-before-return -- every branch unlocks before it returns or launches work
	}
	c.decMu.Unlock()
	if !strings.EqualFold(rowMeta.String, "FULL") {
		c.log.Info("binlog_row_metadata is not FULL: column names come from information_schema and the table's DDL is followed by parsing it; "+
			"SET GLOBAL binlog_row_metadata = 'FULL' to read the table's shape from the log instead", "binlog_row_metadata", rowMeta.String)
	}
	c.pre = &facts{version: version, serverID: serverID, gtid: strings.EqualFold(gtidMode, "ON")}
	return c.pre, nil
}

// readTable reads the table's columns, key, engine and default character set.
func (c *conn) readTable(ctx context.Context, q querier) (*shape, string, error) {
	var engine, ttype, tcoll sql.NullString
	err := q.QueryRowContext(ctx, `SELECT ENGINE, TABLE_TYPE, TABLE_COLLATION FROM information_schema.TABLES
		WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?`, c.db, c.tbl).Scan(&engine, &ttype, &tcoll)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, "", cdc.Errorf(cdc.ErrTableNotFound, "%s does not exist", c.cfg.Table)
	}
	if err != nil {
		return nil, "", typed("reading the table", err)
	}
	if ttype.String != "BASE TABLE" {
		return nil, "", cdc.Errorf(cdc.ErrTableNotFound, "%s is a %s; the binary log holds changes to base tables only", c.cfg.Table, strings.ToLower(ttype.String))
	}
	if !strings.EqualFold(engine.String, "InnoDB") {
		return nil, "", cdc.Errorf(cdc.ErrEngine, "%s uses the %s engine; a consistent snapshot of it needs InnoDB (ALTER TABLE %s ENGINE=InnoDB)",
			c.cfg.Table, engine.String, c.cfg.Table)
	}
	def := ""
	if tcoll.String != "" {
		_ = q.QueryRowContext(ctx, `SELECT CHARACTER_SET_NAME FROM information_schema.COLLATIONS WHERE COLLATION_NAME = ?`, tcoll.String).Scan(&def)
	}
	c.decMu.Lock()
	c.dec.defCharset = def
	c.decMu.Unlock()

	rows, err := q.QueryContext(ctx, `SELECT COLUMN_NAME, COLUMN_TYPE, CHARACTER_SET_NAME, EXTRA FROM information_schema.COLUMNS
		WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? ORDER BY ORDINAL_POSITION`, c.db, c.tbl)
	if err != nil {
		return nil, "", typed("reading the table's columns", err)
	}
	var cols []colDesc
	for rows.Next() {
		var name, ctype string
		var cs, extra sql.NullString
		if err := rows.Scan(&name, &ctype, &cs, &extra); err != nil {
			rows.Close()
			return nil, "", failure("reading the table's columns", err)
		}
		d, ok := parseTypeText(name, ctype)
		if !ok {
			rows.Close()
			return nil, "", cdc.Errorf(cdc.ErrUnsupportedType, "column %q of %s has type %s, which this connector does not read", name, c.cfg.Table, ctype)
		}
		if cs.Valid && (d.Kind == "string" || d.Kind == "enum" || d.Kind == "set") {
			d.Charset = cs.String
		}
		if strings.Contains(strings.ToUpper(extra.String), "VIRTUAL GENERATED") {
			rows.Close()
			return nil, "", cdc.Errorf(cdc.ErrGeneratedColumn, "column %q of %s is a virtual generated column, which the binary log does not carry with its rows; "+
				"make it STORED or drop it from the table", name, c.cfg.Table)
		}
		cols = append(cols, d)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, "", failure("reading the table's columns", err)
	}
	if len(cols) == 0 {
		return nil, "", cdc.Errorf(cdc.ErrTableNotFound, "%s has no columns or does not exist", c.cfg.Table)
	}
	krows, err := q.QueryContext(ctx, `SELECT COLUMN_NAME FROM information_schema.STATISTICS
		WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND INDEX_NAME = 'PRIMARY' ORDER BY SEQ_IN_INDEX`, c.db, c.tbl)
	if err != nil {
		return nil, "", typed("reading the table's key", err)
	}
	var pk []string
	for krows.Next() {
		var n string
		if err := krows.Scan(&n); err != nil {
			krows.Close()
			return nil, "", failure("reading the table's key", err)
		}
		pk = append(pk, n)
	}
	krows.Close()
	if err := krows.Err(); err != nil {
		return nil, "", failure("reading the table's key", err)
	}
	s, err := c.dec.build(cols, pk)
	if err != nil {
		return nil, "", err
	}
	return &shape{schema: s, cols: cols, pk: pk}, engine.String, nil
}

// Schema implements cdc.Connector.
func (c *conn) Schema(ctx context.Context, table string) (*cdc.Schema, error) {
	if table != c.cfg.Table {
		return nil, cdc.Errorf(cdc.ErrTableNotFound, "this connector reads %s, not %s", c.cfg.Table, table)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	db, err := c.control(ctx)
	if err != nil {
		return nil, err
	}
	if _, err := c.preflight(ctx, db); err != nil {
		return nil, err
	}
	sh, _, err := c.readTable(ctx, db)
	if err != nil {
		return nil, err
	}
	c.decMu.Lock()
	if c.dec.schema == nil {
		c.dec.schema, c.dec.shape = sh.schema, sh
	}
	c.decMu.Unlock()
	return sh.schema, nil
}

// gtidExecuted reads @@global.gtid_executed.
func gtidExecuted(ctx context.Context, q querier, name string) (*GTIDSet, error) {
	var s string
	if err := q.QueryRowContext(ctx, `SELECT @@global.`+name).Scan(&s); err != nil {
		return nil, typed("reading "+name, err)
	}
	return ParseGTIDSet(s)
}

// binlogStatus reads the current file and position: SHOW BINARY LOG STATUS
// (8.2 and later) or SHOW MASTER STATUS.
func binlogStatus(ctx context.Context, q querier) (FilePos, error) {
	var lastErr error
	for _, stmt := range []string{"SHOW BINARY LOG STATUS", "SHOW MASTER STATUS"} {
		rows, err := q.QueryContext(ctx, stmt)
		if err != nil {
			lastErr = err
			continue
		}
		cols, _ := rows.Columns()
		var out FilePos
		ok := false
		if rows.Next() {
			vals := make([]sql.RawBytes, len(cols))
			ptrs := make([]any, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				rows.Close()
				return FilePos{}, failure(stmt, err)
			}
			pos, _ := strconv.ParseUint(string(vals[1]), 10, 32)
			out, ok = FilePos{File: string(vals[0]), Pos: uint32(pos)}, true
		}
		rows.Close()
		if !ok {
			return FilePos{}, cdc.Errorf(cdc.ErrBinlogDisabled, "%s returned nothing: the binary log is off", stmt)
		}
		return out, nil
	}
	return FilePos{}, typed("reading the binary log position", lastErr)
}

// Snapshot implements cdc.Connector.
//
// The consistency mechanism, and why it is safe:
//
//  1. Session A takes LOCK TABLES db.t READ. That is a metadata lock the
//     table's writers cannot share: it waits for every transaction that has
//     written to t to finish committing, and from then until UNLOCK no
//     transaction can write t. Every other table is untouched, and reads of t
//     proceed. (The wait is bounded by lock_wait_timeout.)
//  2. With t frozen, A reads @@global.gtid_executed (or SHOW BINARY LOG STATUS
//     without GTIDs) -> G. Every transaction that touched t has committed and is
//     in G; none that will touch t is.
//  3. Session B runs START TRANSACTION WITH CONSISTENT SNAPSHOT and touches t,
//     which takes t's metadata lock for the life of the transaction (so DDL on t
//     waits for the read instead of changing the table under it) and reads the
//     table's columns. B's read view therefore holds exactly the transactions in
//     G that touched t.
//  4. A unlocks. The writers are held for the milliseconds steps 2-3 take.
//  5. B reads the table in its read view, as long as that takes, with writers
//     running; the stream then starts from G. Rows = t as of G, and the stream
//     = every transaction not in G, so no change is missed and none is applied
//     twice.
//
// FLUSH TABLES WITH READ LOCK gives the same guarantee but stops commits on the
// whole server; LOCK INSTANCE FOR BACKUP blocks DDL only, not the writes that
// matter; reading gtid_executed without a lock can race a commit that is
// visible in the engine before it is in gtid_executed, which is a duplicate.
// The table lock needs the LOCK TABLES privilege, not RELOAD.
func (c *conn) Snapshot(ctx context.Context, table string) (frame.Stream, cdc.Offset, error) {
	if table != c.cfg.Table {
		return nil, nil, cdc.Errorf(cdc.ErrTableNotFound, "this connector reads %s, not %s", c.cfg.Table, table)
	}
	c.mu.Lock()
	ctl, err := c.control(ctx)
	var facts *facts
	if err == nil {
		facts, err = c.preflight(ctx, ctl)
	}
	c.mu.Unlock()
	if err != nil {
		return nil, nil, err
	}
	db, err := c.openDB(2)
	if err != nil {
		return nil, nil, err
	}
	closeAll := func() { db.Close() }
	fail := func(err error) (frame.Stream, cdc.Offset, error) { closeAll(); return nil, nil, err }

	a, err := db.Conn(ctx)
	if err != nil {
		return fail(cdc.Errorf("CONNECTION_UNAVAILABLE", "%v", typed("snapshot connection", err)))
	}
	b, err := db.Conn(ctx)
	if err != nil {
		return fail(cdc.Errorf("CONNECTION_UNAVAILABLE", "%v", typed("snapshot connection", err)))
	}
	if _, err := a.ExecContext(ctx, `SET SESSION lock_wait_timeout = 60`); err != nil {
		return fail(typed("snapshot", err))
	}
	if _, err := b.ExecContext(ctx, `SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ`); err != nil {
		return fail(typed("snapshot", err))
	}
	if _, err := a.ExecContext(ctx, `LOCK TABLES `+c.qtable()+` READ`); err != nil {
		var de *mysqldriver.MySQLError
		if errors.As(err, &de) && de.Number == 1205 {
			return fail(cdc.Errorf(cdc.ErrSnapshotLock, "could not lock %s within 60s: a transaction that has written it is still open. "+
				"The snapshot waits for writers to the table to finish, and holds new ones for a few milliseconds", c.cfg.Table))
		}
		return fail(typed("locking the table for the snapshot", err))
	}
	locked := true
	unlock := func() {
		if locked {
			_, _ = a.ExecContext(context.Background(), `UNLOCK TABLES`)
			locked = false
		}
	}
	var start cdc.Offset
	if facts.gtid {
		g, err := gtidExecuted(ctx, a, "gtid_executed")
		if err != nil {
			unlock()
			return fail(err)
		}
		start = g
	} else {
		p, err := binlogStatus(ctx, a)
		if err != nil {
			unlock()
			return fail(err)
		}
		start = p
	}
	if _, err := b.ExecContext(ctx, `START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY`); err != nil {
		unlock()
		return fail(typed("starting the snapshot transaction", err))
	}
	var one int
	// Takes the table's metadata lock for the rest of the transaction.
	if err := b.QueryRowContext(ctx, `SELECT 1 FROM `+c.qtable()+` LIMIT 1`).Scan(&one); err != nil && !errors.Is(err, sql.ErrNoRows) {
		unlock()
		return fail(typed("reading the table", err))
	}
	sh, _, err := c.readTable(ctx, connQuerier{b})
	unlock()
	if err != nil {
		return fail(err)
	}
	// The stream's first TABLE_MAP is compared with this: the shape the snapshot saw.
	c.decMu.Lock()
	c.dec.schema, c.dec.shape, c.dec.sig = sh.schema, sh, ""
	c.decMu.Unlock()
	schema := sh.schema

	exprs := make([]string, len(sh.cols))
	for i, col := range sh.cols {
		exprs[i] = ident(col.Name)
		if col.Kind == "float" {
			// A FLOAT is stored in four bytes; the log hands it over widened to
			// eight, and so does this, exactly, where the text of the column
			// would round it to the digits MySQL prints.
			exprs[i] = "CAST(" + ident(col.Name) + " AS DOUBLE)"
		}
	}
	rows, err := b.QueryContext(ctx, "SELECT "+strings.Join(exprs, ", ")+" FROM "+c.qtable()) // #nosec G202 -- the table and expressions are quoted identifiers built by this package
	if err != nil {
		return fail(typed("reading the table", err))
	}

	stream := func(yield func(*frame.Frame, error) bool) {
		defer func() {
			rows.Close()
			_, _ = b.ExecContext(context.Background(), `ROLLBACK`)
			closeAll()
		}()
		batch := frame.NewSized(schema.Fields, snapshotBatchRows)
		meter := c.cfg.NewRowMeter()
		row := make([]frame.Value, len(schema.Fields))
		raw := make([]sql.RawBytes, len(schema.Fields))
		ptrs := make([]any, len(raw))
		for i := range raw {
			ptrs[i] = &raw[i]
		}
		for rows.Next() {
			if err := rows.Scan(ptrs...); err != nil {
				yield(nil, typed("reading the table", err))
				return
			}
			for i, f := range schema.Fields {
				v, err := normalQuery(raw[i], sh.cols[i])
				if err == nil {
					row[i], err = coerce(v, f, sh.cols[i], c.cfg.Table)
				}
				if err != nil {
					yield(nil, err)
					return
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
			yield(nil, typed("reading the table", err))
			return
		}
		if batch.NumRows() > 0 {
			yield(batch, nil)
		}
	}
	return stream, start, nil
}

// connQuerier lets a pinned connection stand where a pool does.
type connQuerier struct{ c *sql.Conn }

func (q connQuerier) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return q.c.QueryContext(ctx, query, args...)
}
func (q connQuerier) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	return q.c.QueryRowContext(ctx, query, args...)
}

// Resumable implements cdc.Connector.
//
// For a GTID offset the server must still hold every transaction it executed
// that the offset lacks (gtid_purged must be inside the offset), and must not
// be behind it (the offset must be inside gtid_executed). For a file position
// the file must still exist and be at least that long.
func (c *conn) Resumable(ctx context.Context, from cdc.Offset) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	db, err := c.control(ctx)
	if err != nil {
		return err
	}
	facts, err := c.preflight(ctx, db)
	if err != nil {
		return err
	}
	switch o := from.(type) {
	case *GTIDSet:
		if !facts.gtid {
			return cdc.Errorf(cdc.ErrBadOffset, "%s is a GTID offset but the server has gtid_mode off; its offsets are file positions", cdc.Format(from))
		}
		purged, err := gtidExecuted(ctx, db, "gtid_purged")
		if err != nil {
			return err
		}
		if !purged.Subset(o) {
			missing := purged.Minus(o)
			return cdc.Errorf(cdc.ErrPositionUnavailable,
				"the binary logs holding %s were purged (gtid_purged is %s), so the log from %s is gone. "+
					"Restart with a snapshot (snapshot: when-needed does it automatically)", missing, purged, cdc.Format(from))
		}
		exec, err := gtidExecuted(ctx, db, "gtid_executed")
		if err != nil {
			return err
		}
		if !o.Subset(exec) {
			return cdc.Errorf(cdc.ErrPositionUnavailable,
				"%s holds transactions this server has not executed (%s): the offset is from another server, or from before a restore",
				cdc.Format(from), o.Minus(exec))
		}
		return nil
	case FilePos:
		if facts.gtid {
			return cdc.Errorf(cdc.ErrBadOffset, "%s is a file position but the server runs with GTIDs; use its GTID set", cdc.Format(from))
		}
		logs, err := binaryLogs(ctx, db)
		if err != nil {
			return err
		}
		size, ok := logs[o.File]
		if !ok {
			return cdc.Errorf(cdc.ErrPositionUnavailable, "binary log %s no longer exists on the server (it has been purged or rotated away)", o.File)
		}
		if int64(o.Pos) > size {
			return cdc.Errorf(cdc.ErrPositionUnavailable, "position %d is past the end of %s (%d bytes): the offset is from another server's log", o.Pos, o.File, size)
		}
		return nil
	}
	return cdc.Errorf(cdc.ErrBadOffset, "%s is not a mysql offset", cdc.Format(from))
}

func binaryLogs(ctx context.Context, q querier) (map[string]int64, error) {
	rows, err := q.QueryContext(ctx, `SHOW BINARY LOGS`)
	if err != nil {
		return nil, typed("listing the binary logs", err)
	}
	defer rows.Close()
	cols, _ := rows.Columns()
	out := map[string]int64{}
	for rows.Next() {
		vals := make([]sql.RawBytes, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, failure("listing the binary logs", err)
		}
		n, _ := strconv.ParseInt(string(vals[1]), 10, 64)
		out[string(vals[0])] = n
	}
	return out, rows.Err()
}

// Head implements cdc.Connector.
func (c *conn) Head(ctx context.Context) (cdc.Offset, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	db, err := c.control(ctx)
	if err != nil {
		return nil, err
	}
	facts, err := c.preflight(ctx, db)
	if err != nil {
		return nil, err
	}
	if facts.gtid {
		return gtidExecuted(ctx, db, "gtid_executed")
	}
	p, err := binlogStatus(ctx, db)
	if err != nil {
		return nil, err
	}
	if logs, err := binaryLogs(ctx, db); err == nil {
		c.sizeMu.Lock()
		c.sizes = logs
		c.sizeMu.Unlock()
	}
	return p, nil
}

// CaughtUp implements cdc.Caughter.
func (c *conn) CaughtUp() cdc.Offset {
	if b := c.caught.Load(); b != nil {
		return b.o
	}
	return nil
}

// Distance implements cdc.Connector. With GTID offsets it is a count of
// transactions (the ones in `to` that `from` lacks), not bytes: a GTID set
// does not say where in a file anything is. With file positions it is bytes of
// binary log, from the sizes seen at the last Head.
func (c *conn) Distance(from, to cdc.Offset) int64 {
	switch a := from.(type) {
	case *GTIDSet:
		if b, ok := to.(*GTIDSet); ok {
			return b.Minus(a).Count()
		}
	case FilePos:
		b, ok := to.(FilePos)
		if !ok || b.Compare(a) <= 0 {
			return 0
		}
		if a.File == b.File {
			return int64(b.Pos - a.Pos)
		}
		c.sizeMu.Lock()
		defer c.sizeMu.Unlock()
		total := c.sizes[a.File] - int64(a.Pos) + int64(b.Pos)
		for n := fileNumber(a.File) + 1; n < fileNumber(b.File); n++ {
			name := a.File[:strings.LastIndexByte(a.File, '.')+1] + fmt.Sprintf("%06d", n)
			total += c.sizes[name]
		}
		return total
	}
	return 0
}

// Ack implements cdc.Connector. A MySQL server keeps no state for a replica
// that is not registered with a retention hold, so there is nothing to tell
// it; the offset is kept to resume a reconnection from, and the binary logs
// are recycled by the server's own expiry. Resumable is where a position that
// has outlived its logs is caught.
func (c *conn) Ack(_ context.Context, o cdc.Offset) error {
	switch o.(type) {
	case *GTIDSet, FilePos:
	default:
		return cdc.Errorf(cdc.ErrBadOffset, "%s is not a mysql offset", cdc.Format(o))
	}
	for {
		cur := c.acked.Load()
		if cur != nil && cur.o.Covers(o) {
			return nil
		}
		next := &offsetBox{o: o}
		if cur != nil {
			next.o = cur.o.Merge(o)
		}
		if c.acked.CompareAndSwap(cur, next) {
			return nil
		}
	}
}

// Close implements cdc.Connector.
func (c *conn) Close() error {
	c.closeOnce.Do(func() {
		c.syncMu.Lock()
		if c.syncer != nil {
			c.syncer.Close()
		}
		c.syncMu.Unlock()
		c.mu.Lock()
		if c.ctrl != nil {
			_ = c.ctrl.Close()
		}
		c.mu.Unlock()
	})
	return nil
}

// Stream implements cdc.Connector.
func (c *conn) Stream(ctx context.Context, from cdc.Offset) iter.Seq2[cdc.ChangeBatch, error] {
	return func(yield func(cdc.ChangeBatch, error) bool) {
		start, err := c.startPosition(ctx, from)
		if err != nil {
			yield(cdc.ChangeBatch{}, err)
			return
		}
		if from != nil {
			c.yielded.Store(&offsetBox{o: start})
			if cur := c.acked.Load(); cur == nil || !cur.o.Covers(start) {
				c.acked.Store(&offsetBox{o: start}) // what the consumer starts from is already durable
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
			var me *mysql.MyError
			if errors.As(err, &me) {
				if terr := typed("stream", err); cdc.IsFatal(terr) {
					yield(cdc.ChangeBatch{}, terr)
					return
				}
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
			if a := c.acked.Load(); a != nil {
				start = a.o
			}
			if c.cfg.OnReconnect != nil {
				c.cfg.OnReconnect()
			}
		}
	}
}

// startPosition resolves where a stream begins.
func (c *conn) startPosition(ctx context.Context, from cdc.Offset) (cdc.Offset, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	db, err := c.control(ctx)
	if err != nil {
		return nil, err
	}
	facts, err := c.preflight(ctx, db)
	if err != nil {
		return nil, err
	}
	if from != nil {
		switch from.(type) {
		case *GTIDSet:
			if !facts.gtid {
				return nil, cdc.Errorf(cdc.ErrBadOffset, "%s is a GTID offset but the server has gtid_mode off", cdc.Format(from))
			}
		case FilePos:
			if facts.gtid {
				return nil, cdc.Errorf(cdc.ErrBadOffset, "%s is a file position but the server runs with GTIDs", cdc.Format(from))
			}
		default:
			return nil, cdc.Errorf(cdc.ErrBadOffset, "%s is not a mysql offset", cdc.Format(from))
		}
		return from, nil
	}
	// No position given: the earliest the server holds when a start time was
	// asked for (the stream then drops what is older), else its end.
	if facts.gtid {
		if !c.cfg.StartAfter.IsZero() {
			return gtidExecuted(ctx, db, "gtid_purged")
		}
		return gtidExecuted(ctx, db, "gtid_executed")
	}
	if !c.cfg.StartAfter.IsZero() {
		logs, err := binaryLogs(ctx, db)
		if err != nil {
			return nil, err
		}
		first := ""
		for name := range logs {
			if first == "" || fileNumber(name) < fileNumber(first) {
				first = name
			}
		}
		return FilePos{File: first, Pos: 4}, nil
	}
	return binlogStatus(ctx, db)
}

// eventCache is how many events the client reads ahead: its own default (zero),
// or what a memory budget has room for. A row event is 8 KiB by default
// (binlog_row_event_max_size) and several times that decoded.
func (c *conn) eventCache() int {
	if c.cfg.Memory.Batch == 0 {
		return 0
	}
	return int(min(max(c.cfg.Memory.Batch/(128<<10), 16), 10240))
}

func (c *conn) syncerConfig() replication.BinlogSyncerConfig {
	hb := c.cfg.Heartbeat
	if hb > 5*time.Second {
		hb = 5 * time.Second
	}
	port, _ := strconv.ParseUint(c.port, 10, 16)
	cfg := replication.BinlogSyncerConfig{
		ServerID: c.serverID, Flavor: "mysql",
		Host: c.host, Port: uint16(port), User: c.user, Password: c.pass,
		Charset:                 "utf8mb4",
		ParseTime:               false,
		TimestampStringLocation: time.UTC,
		UseDecimal:              false,
		HeartbeatPeriod:         hb,
		ReadTimeout:             4 * hb,
		VerifyChecksum:          true,
		DisableRetrySync:        true, // reconnection is Stream's: it knows what was acked
		DiscardGTIDSet:          true,
		EventCacheCount:         c.eventCache(),
		Logger:                  slog.New(slog.NewTextHandler(discard{}, nil)),
	}
	cfg.TLSConfig = tlsConfig(c.host, c.tlsName)
	return cfg
}

type discard struct{}

func (discard) Write(p []byte) (int, error) { return len(p), nil }

// session runs one replication connection until it fails or the consumer
// stops. progressed says it delivered something, so a long-lived connection's
// eventual failure does not inherit the backoff of an earlier flap.
func (c *conn) session(ctx context.Context, start cdc.Offset, yield func(cdc.ChangeBatch, error) bool) (progressed bool, err error) {
	syncer := replication.NewBinlogSyncer(c.syncerConfig())
	c.syncMu.Lock()
	c.syncer = syncer
	c.syncMu.Unlock()
	defer func() {
		c.syncMu.Lock()
		c.syncer = nil
		c.syncMu.Unlock()
		syncer.Close()
	}()

	c.decMu.Lock()
	c.dec.reset(start)
	c.decMu.Unlock()
	var streamer *replication.BinlogStreamer
	switch o := start.(type) {
	case *GTIDSet:
		var gs mysql.GTIDSet
		text := o.String()
		if o.Empty() {
			text = ""
		}
		if gs, err = mysql.ParseMysqlGTIDSet(text); err != nil {
			return false, cdc.Errorf(cdc.ErrBadOffset, "%s: %v", cdc.Format(o), err)
		}
		streamer, err = syncer.StartSyncGTID(gs)
	case FilePos:
		streamer, err = syncer.StartSync(mysql.Position{Name: o.File, Pos: o.Pos})
	}
	if err != nil {
		return false, typed("starting replication", err)
	}

	batcher := cdc.NewBatcher(c.cfg.Batch)
	deliver := func(b cdc.ChangeBatch) bool {
		progressed = true
		c.yielded.Store(&offsetBox{o: b.End})
		return yield(b, nil)
	}
	var lastCommit uint64
	for {
		wake := time.Now().Add(250 * time.Millisecond)
		if dl, ok := batcher.Deadline(); ok && dl.Before(wake) {
			wake = dl
		}
		rctx, cancel := context.WithDeadline(ctx, wake)
		ev, rerr := streamer.GetEvent(rctx)
		cancel()
		now := time.Now()
		if rerr != nil {
			if ctx.Err() != nil {
				return progressed, nil
			}
			if !errors.Is(rerr, context.DeadlineExceeded) {
				return progressed, rerr
			}
		}
		if b, due := batcher.Due(now); due {
			if !deliver(b) {
				return progressed, nil
			}
		}
		if rerr != nil {
			continue
		}
		done, derr := c.decode(ev)
		if derr != nil {
			return progressed, derr
		}
		if c.dec.ncommit != lastCommit {
			lastCommit = c.dec.ncommit
			if _, pending := batcher.Deadline(); !pending && done == nil {
				c.caught.Store(&offsetBox{o: c.dec.position(ev.Header.LogPos)})
			}
		}
		if done == nil {
			continue
		}
		// A transaction already handed over is one the server sent again
		// after a reconnect.
		if y := c.yielded.Load(); y != nil && c.seen(y.o, done) {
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

func (c *conn) decode(ev *replication.BinlogEvent) (*committed, error) {
	c.decMu.Lock()
	defer c.decMu.Unlock()
	return c.dec.handle(ev)
}

// seen says the transaction is inside what was already handed over.
func (c *conn) seen(y cdc.Offset, t *committed) bool {
	switch o := y.(type) {
	case *GTIDSet:
		return t.gno > 0 && o.Contains(t.uuid, t.gno)
	case FilePos:
		return t.tx.End.(FilePos).Compare(o) <= 0
	}
	return false
}

// Transport says how the connector reaches the server, for the run's
// evidence (cdc.TransportReporter).
func (c *conn) Transport() cdc.Transport { return transport(c.tlsName) }
