// Package sources reads a block's declared source into a materialised frame.
//
// This engine's whole shape is "read it, land it, move on": there is no lazy
// plan to push a filter into later, so the projection is pushed into the
// database at read time instead. A block that declares three columns issues a
// SELECT for three columns, not a SELECT * that is trimmed afterwards.
//
// Connections are resolved by name against the connections file. The pipeline
// never carries a URL or a password, which is what lets lineage name a dataset
// as `postgresql://host/db.table` without the pipeline knowing the host.
package sources

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	_ "github.com/ClickHouse/clickhouse-go/v2"
	_ "github.com/databricks/databricks-sql-go"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	_ "github.com/microsoft/go-mssqldb"
	_ "github.com/sijms/go-ora/v2"
	_ "github.com/snowflakedb/gosnowflake/v2"
	_ "github.com/trinodb/trino-go-client/trino"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
)

func openJDBC(
	src contract.Source, cols []contract.Column, conns *contract.Connections,
	opt ReadOptions,
) (*Streamed, error) {
	for _, c := range cols {
		if k := frame.FieldFromContract(c.Name, c.Type).Kind; k == frame.KindList || k == frame.KindMap || k == frame.KindStruct {
			// The type mapping below would call this text, and the column
			// would land as a string column holding a rendering of the value
			// under a declaration that promised an array or a map.
			return nil, fmt.Errorf(
				"UNSUPPORTED_SOURCE: column %q is declared %s, and a %s source reads scalar columns only; "+
					"declare it string to land the value as JSON text", c.Name, c.Type, src.Kind)
		}
	}
	conn, ok := conns.Connections[src.Connection]
	if !ok {
		return nil, fmt.Errorf("CONNECTION_UNAVAILABLE: no connection named %q", src.Connection)
	}
	driver, target, err := dsn(conn)
	if err != nil {
		return nil, err
	}

	db, err := openWithGrace(opt.Ctx, driver, target, conn)
	if err != nil {
		return nil, fmt.Errorf("CONNECTION_UNAVAILABLE: %v", err)
	}
	pushed, residual, err := splitJDBCFiltersTyped(src, cols, driver, opt.Filters,
		pgTemporalTypes(opt.Ctx, db, driver, src, cols, opt.Filters))
	if err != nil {
		db.Close()
		return nil, err
	}
	limit := opt.Limit
	if len(residual) > 0 {
		// A row cap in the query would count rows the residual filter then
		// removes; the stream is capped after it instead (see Open).
		limit = 0
	}
	query, ds, err := buildQueryWithFilters(src, cols, conn, pushed, driver, limit)
	if err != nil {
		db.Close()
		return nil, err
	}
	hasWhere := len(pushed) > 0 && src.Mode != "sql"

	// A limited read is never partitioned. Each reader carries the whole query,
	// so N readers each capped at the limit would return N times it — and a
	// read of at most a few rows has nothing to gain from parallelism anyway.
	readers := declaredReaders(src, opt.Readers)
	if limit > 0 {
		readers = 1
	}
	parts := planPartitions(opt.Ctx, db, driver, src, readers)
	db.SetMaxOpenConns(max(4, len(parts)))

	// The query runs here rather than inside the stream so that a failure to
	// connect or a malformed SQL statement is an error the caller gets back
	// immediately, and so the schema is known before the first batch. A
	// partitioned read describes the query without running it, because its
	// real queries belong to the readers.
	describe := describeQuery(query, hasWhere, parts != nil)
	rows, err := db.QueryContext(opt.Ctx, describe)
	if err != nil {
		db.Close()
		return nil, readFailure(src, err)
	}

	names, err := rows.Columns()
	if err != nil {
		rows.Close()
		db.Close()
		return nil, jdbcFailure("READ_FAILED", err)
	}
	if driver == "oracle" || driver == "odbc" {
		names = declaredCase(names, cols)
	}
	adjust := cellAdjusters(driver, rows)

	// The declared type wins over whatever the driver guesses, so the two
	// engines agree on a column's type even when the database is vague.
	kinds := make([]frame.Kind, len(names))
	declared := map[string]string{}
	for _, c := range cols {
		declared[strings.ToLower(c.Name)] = c.Type
	}
	fields := make([]frame.Field, len(names))
	for i, n := range names {
		k, precision, scale := frame.KindString, int32(0), int32(0)
		if t, ok := declared[strings.ToLower(n)]; ok {
			resolved, p, sc, err := frame.TypeFromContract(t)
			if err != nil {
				// A decimal this engine cannot carry exactly stops the read
				// rather than quietly becoming something else.
				rows.Close()
				db.Close()
				return nil, fmt.Errorf("column %q: %w", n, err)
			}
			k, precision, scale = resolved, p, sc
		}
		kinds[i] = k
		if k == frame.KindDecimal {
			fields[i] = frame.DecimalField(n, precision, scale)

			continue
		}
		fields[i] = frame.Field{Name: n, Kind: k}
	}

	batchRows := opt.BatchRows
	switch {
	case batchRows > 0:
		// The caller chose.
	case opt.Bounded:
		// Sized here rather than by the caller, because the schema is only
		// known once the query has been described.
		batchRows = BatchRowsFor(fields)
	default:
		batchRows = DefaultBatchRows
	}

	if parts == nil {
		batches := func(yield func(*frame.Frame, error) bool) {
			defer db.Close()
			scanRows(rows, fields, kinds, adjust, batchRows, yield)
		}
		return &Streamed{Fields: fields, Dataset: ds, Batches: batches, Residual: residual}, nil
	}

	rows.Close()
	batches := readParts(opt.Ctx, db, query, whereOrAnd(hasWhere), parts, fields, kinds, adjust, batchRows)
	return &Streamed{Fields: fields, Dataset: ds, Batches: batches, Residual: residual}, nil
}

// scanRows drains a result set into batches and hands each to emit. It is the
// only place a JDBC row becomes a frame, so the single-connection and
// partitioned reads cannot disagree about a coercion or a null.
//
// adjust, when not nil, holds a per-column fix applied to the driver's value
// before it is converted (see cellAdjusters); a nil entry leaves it alone.
func scanRows(
	rows *sql.Rows, fields []frame.Field, kinds []frame.Kind, adjust []func(any) any, batchRows int,
	emit func(*frame.Frame, error) bool,
) {
	defer rows.Close()

	// Cells are staged a column at a time and handed to the frame in bulk at
	// the end of each batch. The first version built a []frame.Value per row
	// and appended it, which cost an 80-byte tagged union per cell and a
	// type dispatch per append on the way in; the driver's own work per cell
	// is still paid, but nothing is paid twice.
	st := newStaging(fields, kinds, batchRows)
	holders := make([]any, len(fields))
	for i := range holders {
		holders[i] = new(any)
	}
	for rows.Next() {
		if err := rows.Scan(holders...); err != nil {
			emit(nil, jdbcFailure("READ_FAILED", err))
			return
		}
		for i, h := range holders {
			v := *(h.(*any))
			if adjust != nil && adjust[i] != nil {
				v = adjust[i](v)
			}
			st.put(i, convert(v, kinds[i], fields[i].Scale()))
		}
		st.n++
		if st.n >= batchRows {
			if !emit(st.flush(), nil) {
				return
			}
		}
	}
	if err := rows.Err(); err != nil {
		emit(nil, jdbcFailure("READ_FAILED", err))
		return
	}
	if st.n > 0 {
		emit(st.flush(), nil)
	}
}

// staging is one batch of scanned cells in column order, before it becomes a
// frame.
type staging struct {
	fields []frame.Field
	kinds  []frame.Kind
	cap    int
	n      int
	fixed  [][]int64
	text   [][]string
	nulls  [][]bool
	// mixed marks a column that received a value of a kind other than its
	// own, which the bulk path cannot carry: that column is appended cell by
	// cell so it widens the way it always did.
	mixed  []bool
	values [][]frame.Value
}

func newStaging(fields []frame.Field, kinds []frame.Kind, capacity int) *staging {
	st := &staging{
		fields: fields, kinds: kinds, cap: capacity,
		fixed: make([][]int64, len(fields)), text: make([][]string, len(fields)),
		nulls: make([][]bool, len(fields)), mixed: make([]bool, len(fields)),
		values: make([][]frame.Value, len(fields)),
	}
	for i, k := range kinds {
		st.nulls[i] = make([]bool, 0, capacity)
		if k == frame.KindString {
			st.text[i] = make([]string, 0, capacity)
		} else {
			st.fixed[i] = make([]int64, 0, capacity)
		}
	}
	return st
}

// put stages column c's cell for the current row.
func (st *staging) put(c int, v frame.Value) {
	if st.mixed[c] {
		st.values[c] = append(st.values[c], v)
		return
	}
	k := st.kinds[c]
	if !v.Null && (v.Kind != k || v.Wide()) {
		// A wide decimal does not fit the one-word stage either.
		// Replay what this column has so far as values and continue that
		// way for the rest of the batch.
		st.mixed[c] = true
		st.values[c] = make([]frame.Value, 0, st.cap)
		for i := 0; i < st.n; i++ {
			st.values[c] = append(st.values[c], st.cellAt(c, i))
		}
		st.values[c] = append(st.values[c], v)
		return
	}
	st.nulls[c] = append(st.nulls[c], v.Null)
	if k == frame.KindString {
		st.text[c] = append(st.text[c], v.S)
		return
	}
	var packed int64
	if !v.Null {
		switch k {
		case frame.KindFloat:
			packed = frame.PackFloat(v.F)
		case frame.KindBool:
			if v.B {
				packed = 1
			}
		case frame.KindDate, frame.KindTimestamp:
			packed = v.T.UTC().UnixMicro()
		default: // int, decimal: the integer is the cell
			packed = v.I
		}
	}
	st.fixed[c] = append(st.fixed[c], packed)
}

// cellAt rebuilds a staged cell as a value, for the column that has to fall
// back to the per-cell path part-way through a batch.
func (st *staging) cellAt(c, i int) frame.Value {
	k := st.kinds[c]
	if st.nulls[c][i] {
		return frame.NullOf(k)
	}
	if k == frame.KindString {
		return frame.Str(st.text[c][i])
	}
	p := st.fixed[c][i]
	switch k {
	case frame.KindFloat:
		return frame.Float(math.Float64frombits(uint64(p))) // #nosec G115 -- a float column's staging cell holds the float64's raw bits (frame.PackFloat); uint64 hands the same bits to Float64frombits
	case frame.KindBool:
		return frame.Bool(p != 0)
	case frame.KindDate:
		return frame.Date(time.UnixMicro(p).UTC())
	case frame.KindTimestamp:
		return frame.Time(time.UnixMicro(p).UTC())
	case frame.KindDecimal:
		return frame.Decimal(p, st.fields[c].Scale())
	default:
		return frame.Int(p)
	}
}

// flush turns the staged batch into a frame and starts the next batch.
func (st *staging) flush() *frame.Frame {
	f := frame.NewSized(st.fields, st.n)
	for c, k := range st.kinds {
		col := f.Col(c)
		if st.mixed[c] {
			for _, v := range st.values[c] {
				col.Append(v)
			}
			st.values[c] = nil
			st.mixed[c] = false
		} else {
			nulls := st.nulls[c]
			var null func(i int) bool
			for _, isNull := range nulls {
				if isNull {
					null = func(i int) bool { return nulls[i] }
					break
				}
			}
			if k == frame.KindString {
				col.AppendText(st.text[c], null)
			} else {
				col.AppendFixed(st.fixed[c], null)
			}
		}
		st.nulls[c] = make([]bool, 0, st.cap)
		if k == frame.KindString {
			st.text[c] = make([]string, 0, st.cap)
		} else {
			st.fixed[c] = make([]int64, 0, st.cap)
		}
	}
	st.n = 0
	return f
}

// readParts streams one query per partition, concurrently, into a single
// sequence. Batches arrive in whatever order the readers produce them, which is
// the price of the parallelism and the reason it is opt-in.
func readParts(
	ctx context.Context, db *sql.DB, query, joiner string, parts []string,
	fields []frame.Field, kinds []frame.Kind, adjust []func(any) any, batchRows int,
) frame.Stream {
	return func(yield func(*frame.Frame, error) bool) {
		defer db.Close()

		type batch struct {
			f   *frame.Frame
			err error
		}
		ch := make(chan batch, len(parts))
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()

		var wg sync.WaitGroup
		for _, where := range parts {
			wg.Add(1)
			go func(where string) {
				defer wg.Done()
				send := func(f *frame.Frame, err error) bool {
					select {
					case ch <- batch{f, err}:
						return err == nil
					case <-ctx.Done():
						return false
					}
				}
				q := partQuery(query, joiner, where)
				if scanPgx(ctx, db, q, fields, kinds, batchRows, send) {
					return
				}
				rows, err := db.QueryContext(ctx, q)
				if err != nil {
					// A cancelled read is the consumer stopping, not a failure.
					if ctx.Err() == nil {
						send(nil, jdbcFailure("READ_FAILED", err))
					}
					return
				}
				scanRows(rows, fields, kinds, adjust, batchRows, send)
			}(where)
		}
		go func() {
			wg.Wait()
			close(ch)
		}()

		for b := range ch {
			if !yield(b.f, b.err) || b.err != nil {
				// Stop the readers and let them unwind before the deferred
				// Close takes the pool out from under them.
				cancel()
				for range ch {
				}
				return
			}
		}
	}
}

// datasetOf names the source for lineage: host namespace, table or query.
func datasetOf(src contract.Source, conn contract.Connection) Dataset {
	// Lineage is portable; never fall back to the credential-bearing input
	// when parsing fails. Normalize JDBC parameters before taking the host.
	host := "jdbc"
	raw := normaliseSemicolonParams(strings.TrimPrefix(strings.TrimSpace(conn.URL), "jdbc:"))
	if u, err := url.Parse(raw); err == nil && u.Scheme != "" && u.Host != "" {
		host = u.Scheme + "://" + u.Host
	}
	if src.Mode == "sql" {
		return Dataset{Namespace: host, Name: "(query)"}
	}
	return Dataset{Namespace: host, Name: src.Table}
}

// openWithGrace opens and pings, retrying with the connection's previous
// credential when the current one is refused.
//
// A connections file that resolves its URL from a secrets backend gets the
// version before the last rotation too. A password rotated in the backend
// before the database learned it, or a value cached from before the
// rotation, is the one case; only an authentication failure triggers the
// retry, because a refused connection or a bad host is not a rotation.
// openSQL opens the pool. A Postgres session is pinned to UTC, as the engine's
// own are (internal/predicate reads a zone-less timestamp as UTC), so a
// timestamp literal in a pushed filter means the same instant on both sides.
func openSQL(driver, target string) (*sql.DB, error) {
	if driver != "pgx" {
		return sql.Open(driver, target)
	}
	cfg, err := pgx.ParseConfig(target)
	if err != nil {
		return nil, err
	}
	if cfg.RuntimeParams == nil {
		cfg.RuntimeParams = map[string]string{}
	}
	cfg.RuntimeParams["timezone"] = "UTC"
	return stdlib.OpenDB(*cfg), nil
}

func openWithGrace(ctx context.Context, driver, target string, conn contract.Connection) (*sql.DB, error) {
	db, err := openSQL(driver, target)
	if err != nil {
		return nil, jdbcFailure("connection configuration", err)
	}
	pingCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	perr := db.PingContext(pingCtx)
	if perr == nil {
		return db, nil
	}
	prev, ok := conn.Previous()
	if !ok || !isAuthError(perr) {
		db.Close()
		return nil, jdbcFailure("connection", perr)
	}
	db.Close()
	_, prevTarget, err := dsn(prev)
	if err != nil || prevTarget == target {
		return nil, jdbcFailure("connection", perr)
	}
	fmt.Fprintf(os.Stderr, "artio-etl: %s refused the current credential; retrying with the previous version\n", driver)
	db, err = openSQL(driver, prevTarget)
	if err != nil {
		return nil, jdbcFailure("previous connection configuration", err)
	}
	if err := db.PingContext(pingCtx); err != nil {
		db.Close()
		return nil, jdbcFailure("current and previous connection attempts", err)
	}
	return db, nil
}

// jdbcFailure crosses the driver-to-manifest boundary. Driver errors may
// contain an entire DSN, a query, or rejected row values. Keep a useful class
// but never serialize the provider's text, including through Unwrap.
func jdbcFailure(operation string, err error) error {
	if errors.Is(err, context.Canceled) {
		return fmt.Errorf("%s: %w", operation, context.Canceled)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("%s: %w", operation, context.DeadlineExceeded)
	}
	if isAuthError(err) {
		return fmt.Errorf("%s: database authentication failed", operation)
	}
	return fmt.Errorf("%s: database operation failed (driver details withheld)", operation)
}

// readFailure is jdbcFailure for the statement that opens a read, which can
// say what was missing without quoting the driver: the table and the columns
// are the document's own, so naming them leaks nothing the document did not
// already hold.
func readFailure(src contract.Source, err error) error {
	what := fmt.Sprintf("table %q", src.Table)
	if src.Mode == "sql" {
		what = "a table the query names"
	}
	switch missingObject(err) {
	case "table":
		return fmt.Errorf("READ_FAILED: %s does not exist, or this connection's user cannot see it", what)
	case "column":
		return fmt.Errorf("READ_FAILED: a declared column is not a column of %s, or this connection's user cannot see it", what)
	}
	return jdbcFailure("READ_FAILED", err)
}

// missingObject recognises the drivers' ways of saying a table or a column is
// not there: "table", "column" or "".
func missingObject(err error) string {
	msg := strings.ToLower(err.Error())
	for _, m := range []string{
		"42703",               // postgres undefined_column
		"unknown column",      // mysql 1054
		"invalid column name", // sql server 207
		"ora-00904",           // oracle invalid identifier
		"code: 47,",           // clickhouse UNKNOWN_IDENTIFIER
		"column_not_found",    // trino
		"cannot be resolved",  // trino: Column 'x' cannot be resolved
	} {
		if strings.Contains(msg, m) {
			return "column"
		}
	}
	for _, m := range []string{
		"42p01",               // postgres undefined_table
		"error 1146",          // mysql: Table 'db.t' doesn't exist
		"invalid object name", // sql server 208
		"ora-00942",           // oracle
		"code: 60,",           // clickhouse UNKNOWN_TABLE
		"code: 81,",           // clickhouse UNKNOWN_DATABASE
		"table_not_found",     // trino's error names
		"schema_not_found",
		"catalog_not_found",
	} {
		if strings.Contains(msg, m) {
			return "table"
		}
	}
	// Trino's messages: Table 'c.s.t' does not exist, Schema 's' does not
	// exist, Catalog 'c' not found.
	if (strings.Contains(msg, "table '") || strings.Contains(msg, "schema '")) && strings.Contains(msg, "' does not exist") ||
		strings.Contains(msg, "catalog '") && strings.Contains(msg, "' not found") {
		return "table"
	}
	return ""
}

// isAuthError recognises the drivers' ways of saying the credential was
// refused.
func isAuthError(err error) bool {
	msg := strings.ToLower(err.Error())
	for _, m := range []string{
		"password authentication failed", "28p01", "sqlstate 28", "28000",
		"access denied for user", "login failed for user", "ora-01017",
		"invalid authorization specification", "authentication failed",
		"invalid username", "invalid password",
		"401 unauthorized", "invalid credentials", // trino over https
	} {
		if strings.Contains(msg, m) {
			return true
		}
	}
	return false
}
