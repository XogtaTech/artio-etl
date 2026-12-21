package deliver

import (
	"context"
	"crypto/tls"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	mssql "github.com/microsoft/go-mssqldb"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/sources"
)

// The database dialects a delivery writes, and how each bulk-loads inside
// the delivery's one transaction.
const (
	dialectPostgres  = "postgres"  // pgx CopyFrom on the transaction
	dialectSQLServer = "sqlserver" // mssql.CopyIn prepared on the transaction
	dialectOracle    = "oracle"    // go-ora array-bound INSERT
	dialectDB2       = "db2"       // multi-row parameterised INSERT over ODBC
)

const dbConnectTimeout = 30 * time.Second

// dbSink is a database delivery: one transaction, begun before the first
// row and committed only at the run's commit step. Nothing it writes is
// visible to another session until then, and a failure, a cancelled run or
// a process that dies rolls all of it back.
type dbSink struct {
	dialect string
	table   string // as the document names it: plain identifiers
	mode    string

	// The table's columns, as the database names them.
	tableCols []string
	// cols are the destination columns of the block's fields, in field order.
	cols []string

	pg   *pgx.Conn
	pgTx pgx.Tx

	db   *sql.DB
	tx   *sql.Tx
	bulk *sql.Stmt // sqlserver's CopyIn

	rows int64

	// transport is how the rows travel, from the connection's TLS settings
	// and, for a postgres sslmode that negotiates, from the connection made.
	transport sources.Transport
}

func openDatabase(ctx context.Context, conn contract.Connection, d *contract.Deliver, run Run) (*dbSink, error) {
	driver, target, err := sources.DSN(conn)
	if err != nil {
		// The DSN error names the scheme and never the URL.
		return nil, refused("%s", strings.TrimPrefix(err.Error(), "CONNECTION_UNAVAILABLE: "))
	}
	tr, err := sources.DSNTransport(conn)
	if err != nil {
		return nil, refused("%s", strings.TrimPrefix(err.Error(), "CONNECTION_UNAVAILABLE: "))
	}
	s := &dbSink{table: d.Table, mode: d.Mode, transport: tr}
	switch driver {
	case "pgx":
		s.dialect = dialectPostgres
	case "sqlserver":
		s.dialect = dialectSQLServer
	case "oracle":
		s.dialect = dialectOracle
	case "odbc":
		if sources.ODBCFlavour(conn) != "db2" {
			return nil, refused("a database delivery over ODBC writes db2:// connections only")
		}
		s.dialect = dialectDB2
	default:
		return nil, refused("a database delivery writes postgres, sqlserver, oracle or db2 (with -tags %s); this connection is %s",
			sources.OdbcTag, driver)
	}
	cctx, cancel := context.WithTimeout(ctx, dbConnectTimeout)
	defer cancel()
	if s.dialect == dialectPostgres {
		cfg, err := pgx.ParseConfig(target)
		if err != nil {
			return nil, refused("the connection's postgres URL does not parse")
		}
		if cfg.RuntimeParams == nil {
			cfg.RuntimeParams = map[string]string{}
		}
		cfg.RuntimeParams["timezone"] = "UTC"
		if s.pg, err = pgx.ConnectConfig(cctx, cfg); err != nil {
			return nil, dbFailure("connecting", err)
		}
		s.transport = negotiated(s.transport, s.pg.PgConn().Conn())
	} else {
		if s.db, err = sql.Open(driver, target); err != nil {
			return nil, dbFailure("connecting", err)
		}
		// One connection: the transaction is the delivery.
		s.db.SetMaxOpenConns(1)
		if err := s.db.PingContext(cctx); err != nil {
			s.close()
			return nil, dbFailure("connecting", err)
		}
	}
	if s.tableCols, err = s.probe(cctx); err != nil {
		s.close()
		return nil, err
	}
	// How the customer's database is reached is its owner's decision
	// (ADR 0004): plaintext or an unverified certificate is not refused,
	// it is warned about when the rows may be clear and recorded.
	warnTransport(run, "database table "+d.Table, s.transport)
	return s, nil
}

// negotiated settles a postgres sslmode that negotiates (allow, prefer)
// from the connection made: TLS stays unverified, a server that declined
// it leaves plaintext.
func negotiated(t sources.Transport, c net.Conn) sources.Transport {
	if !t.Negotiated {
		return t
	}
	if _, ok := c.(*tls.Conn); ok {
		t.Setting += "; the server accepted TLS"
		return t
	}
	t.Mode = sources.TransportPlaintext
	t.Setting += "; the server declined TLS"
	return t
}

// probe reads the table's columns without reading a row. The table must
// exist: the delivery creates nothing, the team that owns it does.
func (s *dbSink) probe(ctx context.Context) ([]string, error) {
	q := "SELECT * FROM " + s.table + " WHERE 1=0" // #nosec G202 -- the table is validated by deliverTable (internal/contract/deliver.go) // nosemgrep: go.lang.security.audit.database.string-formatted-query.string-formatted-query -- the table is validated by deliverTable (internal/contract/deliver.go)
	if s.pg != nil {
		rows, err := s.pg.Query(ctx, q)
		if err != nil {
			return nil, s.missingTable(err)
		}
		defer rows.Close()
		var cols []string
		for _, f := range rows.FieldDescriptions() {
			cols = append(cols, f.Name)
		}
		return cols, rows.Err()
	}
	rows, err := s.db.QueryContext(ctx, q)
	if err != nil {
		return nil, s.missingTable(err)
	}
	defer rows.Close()
	return rows.Columns()
}

func (s *dbSink) missingTable(err error) error {
	var pe *pgconn.PgError
	if errors.As(err, &pe) && pe.Code == "42P01" {
		return refused("the table %s does not exist; a delivery creates no table", s.table)
	}
	return dbFailure(fmt.Sprintf("reading the columns of %s (the table must exist)", s.table), err)
}

// matchColumns maps the block's fields onto the table's columns by name:
// exactly, else ignoring case (the database folded an unquoted name). A
// field the table lacks refuses the delivery before a row is sent; a table
// column the block lacks takes the table's default.
func matchColumns(table string, tableCols []string, fields []frame.Field) ([]string, error) {
	exact := make(map[string]string, len(tableCols))
	folded := make(map[string][]string, len(tableCols))
	for _, c := range tableCols {
		exact[c] = c
		folded[strings.ToLower(c)] = append(folded[strings.ToLower(c)], c)
	}
	out := make([]string, len(fields))
	var missing []string
	for i, f := range fields {
		if c, ok := exact[f.Name]; ok {
			out[i] = c
			continue
		}
		switch cands := folded[strings.ToLower(f.Name)]; len(cands) {
		case 1:
			out[i] = cands[0]
		case 0:
			missing = append(missing, fmt.Sprintf("%q", f.Name))
		default:
			return nil, refused("the table %s has several columns named %q in different cases", table, f.Name)
		}
	}
	if len(missing) > 0 {
		return nil, refused("the table %s has no column %s; nothing was sent", table, strings.Join(missing, ", "))
	}
	seen := map[string]bool{}
	for _, c := range out {
		if seen[c] {
			return nil, refused("two columns of the block map to the column %q of %s", c, table)
		}
		seen[c] = true
	}
	return out, nil
}

func (s *dbSink) precheck(fields []frame.Field) error {
	_, err := matchColumns(s.table, s.tableCols, fields)
	return err
}

func (s *dbSink) prepare(ctx context.Context, fields []frame.Field) error {
	cols, err := matchColumns(s.table, s.tableCols, fields)
	if err != nil {
		return err
	}
	s.cols = cols
	if s.pg != nil {
		if s.pgTx, err = s.pg.Begin(ctx); err != nil {
			return dbFailure("beginning the transaction", err)
		}
		if s.mode == "replace" {
			if _, err := s.pgTx.Exec(ctx, "DELETE FROM "+s.table); err != nil {
				return dbFailure("deleting the table's rows for replace", err)
			}
		}
		return nil
	}
	if s.tx, err = s.db.BeginTx(ctx, nil); err != nil {
		return dbFailure("beginning the transaction", err)
	}
	if s.mode == "replace" {
		if _, err := s.tx.ExecContext(ctx, "DELETE FROM "+s.table); err != nil { // #nosec G202 -- the table is validated by deliverTable (internal/contract/deliver.go)
			return dbFailure("deleting the table's rows for replace", err)
		}
	}
	if s.dialect == dialectSQLServer {
		if s.bulk, err = s.tx.PrepareContext(ctx, mssql.CopyIn(s.table, mssqlBulkOptions, s.cols...)); err != nil {
			return dbFailure("starting the bulk copy", err)
		}
	}
	return nil
}

// mssqlBulkOptions keep a null a null (not the column's default) and check
// the table's constraints, as an INSERT would.
var mssqlBulkOptions = mssql.BulkOptions{KeepNulls: true, CheckConstraints: true}

func (s *dbSink) write(ctx context.Context, f *frame.Frame) error {
	switch s.dialect {
	case dialectPostgres:
		rows := make([][]any, 0, f.NumRows())
		for _, row := range f.Rows() {
			vals := make([]any, len(row))
			for i, v := range row {
				vals[i] = sqlValue(v)
			}
			rows = append(rows, vals)
		}
		if _, err := s.pgTx.CopyFrom(ctx, pgIdentifier(s.table), s.cols, pgx.CopyFromRows(rows)); err != nil {
			return dbFailure("copying rows", err)
		}
	case dialectSQLServer:
		vals := make([]any, len(s.cols))
		for _, row := range f.Rows() {
			for i, v := range row {
				vals[i] = sqlValue(v)
			}
			if _, err := s.bulk.ExecContext(ctx, vals...); err != nil {
				return dbFailure("bulk copying rows", err)
			}
		}
	case dialectOracle:
		for lo := 0; lo < f.NumRows(); lo += oracleArrayRows {
			hi := min(lo+oracleArrayRows, f.NumRows())
			args := oracleArrays(f, lo, hi)
			if _, err := s.tx.ExecContext(ctx, insertSQL(s.dialect, s.table, s.cols, 1), args...); err != nil {
				return dbFailure("inserting rows", err)
			}
		}
	case dialectDB2:
		per := db2RowsPerStatement(len(s.cols))
		var args []any
		for _, row := range f.Rows() {
			for _, v := range row {
				args = append(args, sqlValue(v))
			}
			if len(args) == per*len(s.cols) {
				if _, err := s.tx.ExecContext(ctx, insertSQL(s.dialect, s.table, s.cols, per), args...); err != nil {
					return dbFailure("inserting rows", err)
				}
				args = args[:0]
			}
		}
		if n := len(args) / len(s.cols); n > 0 {
			if _, err := s.tx.ExecContext(ctx, insertSQL(s.dialect, s.table, s.cols, n), args...); err != nil {
				return dbFailure("inserting rows", err)
			}
		}
	}
	s.rows += int64(f.NumRows())
	return nil
}

func (s *dbSink) finish(ctx context.Context) error {
	if s.bulk != nil {
		// An Exec with no arguments sends what CopyIn has buffered.
		if _, err := s.bulk.ExecContext(ctx); err != nil {
			return dbFailure("finishing the bulk copy", err)
		}
		if err := s.bulk.Close(); err != nil {
			return dbFailure("finishing the bulk copy", err)
		}
		s.bulk = nil
	}
	return nil
}

// commit sends COMMIT. An error the database itself answered with (a
// Postgres error or a commit turned into a rollback, a SQL Server error
// number) means the transaction did not commit. Any other, a connection
// that dropped or a reply that never came, leaves the outcome open.
func (s *dbSink) commit(ctx context.Context) error {
	if s.pgTx != nil {
		err := s.pgTx.Commit(ctx)
		s.pgTx = nil
		if err != nil {
			var pe *pgconn.PgError
			if errors.As(err, &pe) || errors.Is(err, pgx.ErrTxCommitRollback) {
				return dbFailure("committing", err)
			}
			return commitUncertain(dbFailure("committing", err))
		}
		return nil
	}
	if s.tx != nil {
		err := s.tx.Commit()
		s.tx = nil
		if err != nil {
			var me mssql.Error
			if errors.As(err, &me) {
				return dbFailure("committing", err)
			}
			return commitUncertain(dbFailure("committing", err))
		}
	}
	return nil
}

// reconcile cannot settle a database commit whose answer was lost: the
// delivery writes nothing to the destination but the block's rows, and
// those cannot be told apart from rows already in the table. The outcome
// is unknown, and the run is not retried automatically.
//
// Artio enforces rules within its own boundary and leaves the design of
// downstream systems to their owners, so it creates no receipt table, key
// or other object in the customer's database to make reconciling possible.
// The choice is made visible instead: commit_unknown in the run's evidence,
// with the delivery id, and no automatic retry.
func (s *dbSink) reconcile(context.Context) outcome { return outcomeUnknown }

func (s *dbSink) abort(ctx context.Context) {
	if s.bulk != nil {
		_ = s.bulk.Close()
		s.bulk = nil
	}
	if s.pgTx != nil {
		_ = s.pgTx.Rollback(ctx)
		s.pgTx = nil
	}
	if s.tx != nil {
		_ = s.tx.Rollback()
		s.tx = nil
	}
	s.close()
}

func (s *dbSink) close() {
	if s.pg != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		// Closing the connection with a transaction open rolls it back.
		_ = s.pg.Close(ctx)
		cancel()
		s.pg = nil
	}
	if s.db != nil {
		_ = s.db.Close()
		s.db = nil
	}
}

func (s *dbSink) bytes() int64 { return 0 }

// pgIdentifier is the table as Postgres resolves an unquoted name: folded
// to lower case, then quoted part by part for COPY.
func pgIdentifier(table string) pgx.Identifier {
	parts := strings.Split(table, ".")
	for i, p := range parts {
		parts[i] = strings.ToLower(p)
	}
	return pgx.Identifier(parts)
}

// quoteIdent quotes a column name exactly as the database reported it.
func quoteIdent(dialect, name string) string {
	if dialect == dialectSQLServer {
		return "[" + strings.ReplaceAll(name, "]", "]]") + "]"
	}
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

// insertSQL is the parameterised INSERT of rows rows. Oracle binds arrays,
// one per column, so its statement names each column once; DB2 takes a
// multi-row VALUES list.
func insertSQL(dialect, table string, cols []string, rows int) string {
	var b strings.Builder
	b.WriteString("INSERT INTO ")
	b.WriteString(table)
	b.WriteString(" (")
	for i, c := range cols {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(quoteIdent(dialect, c))
	}
	b.WriteString(") VALUES ")
	n := 0
	for r := 0; r < rows; r++ {
		if r > 0 {
			b.WriteString(", ")
		}
		b.WriteString("(")
		for i := range cols {
			if i > 0 {
				b.WriteString(", ")
			}
			n++
			switch dialect {
			case dialectOracle:
				fmt.Fprintf(&b, ":%d", n)
			case dialectPostgres:
				fmt.Fprintf(&b, "$%d", n)
			case dialectSQLServer:
				fmt.Fprintf(&b, "@p%d", n)
			default:
				b.WriteString("?")
			}
		}
		b.WriteString(")")
	}
	return b.String()
}

// db2RowsPerStatement keeps a multi-row INSERT well inside DB2's parameter
// and statement limits.
func db2RowsPerStatement(cols int) int {
	if cols <= 0 {
		return 1
	}
	return max(1, min(100, 2000/cols))
}

// oracleArrayRows bounds one array-bound INSERT.
const oracleArrayRows = 5000

// oracleArrays is rows lo..hi as one typed array per column, which go-ora
// binds as a single array INSERT. Oracle has no boolean column before 23ai,
// so a bool goes as 1 or 0; a decimal as its exact text.
func oracleArrays(f *frame.Frame, lo, hi int) []any {
	args := make([]any, f.NumCols())
	for c := 0; c < f.NumCols(); c++ {
		col := f.Col(c)
		switch f.Fields[c].Kind {
		case frame.KindInt, frame.KindBool:
			a := make([]sql.NullInt64, hi-lo)
			for r := lo; r < hi; r++ {
				v := col.At(r)
				if v.Null {
					continue
				}
				n := v.I
				if v.Kind == frame.KindBool {
					n = 0
					if v.B {
						n = 1
					}
				}
				a[r-lo] = sql.NullInt64{Int64: n, Valid: true}
			}
			args[c] = a
		case frame.KindFloat:
			a := make([]sql.NullFloat64, hi-lo)
			for r := lo; r < hi; r++ {
				if v := col.At(r); !v.Null {
					a[r-lo] = sql.NullFloat64{Float64: v.F, Valid: true}
				}
			}
			args[c] = a
		case frame.KindDate, frame.KindTimestamp:
			a := make([]sql.NullTime, hi-lo)
			for r := lo; r < hi; r++ {
				if v := col.At(r); !v.Null {
					a[r-lo] = sql.NullTime{Time: v.T.UTC(), Valid: true}
				}
			}
			args[c] = a
		default:
			a := make([]sql.NullString, hi-lo)
			for r := lo; r < hi; r++ {
				if v := col.At(r); !v.Null {
					s, _ := sqlValue(v).(string)
					a[r-lo] = sql.NullString{String: s, Valid: true}
				}
			}
			args[c] = a
		}
	}
	return args
}

// dbFailure crosses from a driver to the run's result. A driver's message
// can quote a rejected value, so only its code is kept: Postgres's SQLSTATE
// and the constraint or column it names, SQL Server's error number.
func dbFailure(op string, err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return failed("%s: cancelled", op)
	}
	var pe *pgconn.PgError
	if errors.As(err, &pe) {
		detail := "SQLSTATE " + pe.Code
		if pe.ConstraintName != "" {
			detail += ", constraint " + pe.ConstraintName
		}
		if pe.ColumnName != "" {
			detail += ", column " + pe.ColumnName
		}
		return failed("%s: the database refused (%s)", op, detail)
	}
	var me mssql.Error
	if errors.As(err, &me) {
		return failed("%s: the database refused (error %d)", op, me.Number)
	}
	var pce *pgconn.ConnectError
	if errors.As(err, &pce) {
		return failed("%s: the database could not be reached", op)
	}
	return failed("%s: the database operation failed (driver details withheld)", op)
}
