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
	"sort"
	"strings"
	"sync"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"

	_ "github.com/ClickHouse/clickhouse-go/v2"
	_ "github.com/databricks/databricks-sql-go"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	_ "github.com/microsoft/go-mssqldb"
	_ "github.com/sijms/go-ora/v2"
	_ "github.com/snowflakedb/gosnowflake"
	_ "github.com/trinodb/trino-go-client/trino"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/decimal"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/predicate"
)

// Dataset is the lineage name for what was read, alongside the rows.
type Dataset struct {
	Namespace string
	Name      string
}

// Streamed is a source opened for reading: its schema and lineage name, known
// before a row is fetched, and the batches themselves.
//
// The schema comes first because a caller has to plan against it — which
// columns a join keys on, what an output file's header is — and because a
// stream that had to be started to answer that would have to be restarted.
type Streamed struct {
	Fields  []frame.Field
	Dataset Dataset
	// Batches must be consumed, once. It holds a database cursor or an open
	// file until it is drained or the consumer stops early, both of which
	// release it; abandoning it without ranging over it does not.
	Batches frame.Stream
	// Residual holds the conjuncts of the declared filters that the source
	// could not evaluate exactly as the engine does. Open has already applied
	// them to Batches; they are listed so a caller can see what was not pushed.
	Residual []*predicate.Expr
	// filtersApplied says the source evaluated every declared filter itself
	// (the pushed ones and the residual), so Open must not apply Residual again.
	filtersApplied bool
	// Replayable says reading the same source again, with the same columns or
	// fewer and the same filters, yields the same rows in the same order: the
	// table is pinned to one snapshot and delivery is ordered. A caller that
	// can use two passes (a narrow one to decide, a wide one to read what was
	// decided on) may rely on it; every other source reports false.
	Replayable bool
	// Snapshot is the snapshot id a Replayable read is of; reopening the
	// source with it as Source.SnapshotId reads the same table state.
	Snapshot string
	// Skips is the log of records an ebcdic file read dropped, nil when the
	// read was not asked to skip. Complete once Batches is drained.
	Skips *SkipLog
}

// A batch is sized in rows by default and in bytes when the run has a budget.
//
// Rows is the wrong unit in principle: 8192 rows of a six-column table is
// 800KB, and 8192 rows of a 333-column table is nearly 40MB — one constant
// producing batches two orders of magnitude apart. But it is the right unit in
// practice for an unbounded run, and that is a measurement rather than a
// preference. On a 333-column pipeline, byte-shaped batches fell to a few
// hundred rows, cost about 9% of the wall clock in per-batch overhead, and
// saved only 4% of the peak — because a pipeline's memory was never in its
// batches. It was in the materialised build sides, which is what `--memory`
// addresses by sharding them.
//
// Where byte-shaping is decisive is the spilling path. With 8192-row batches at
// 333 columns, the same pipeline under a 64MiB budget had not finished after 66
// minutes and was using 9% of a core — thrashing, not computing. Byte-shaped, it
// took 8.7 minutes. So the batch is bounded exactly when the run asked to be
// bounded, and left alone otherwise.
const (
	// DefaultBatchRows is the row count an unbounded run uses.
	DefaultBatchRows = 8192
	// TargetBatchBytes is what a batch should weigh when a budget is set.
	TargetBatchBytes = 1 << 20
	// The bounds on a byte-shaped batch. A batch of a handful of rows spends
	// more time in per-batch overhead than in work; a batch of a hundred
	// thousand is the memory problem again.
	MinBatchRows = 256
	MaxBatchRows = 8192
)

// BatchRowsFor is how many rows of this schema weigh TargetBatchBytes.
func BatchRowsFor(fields []frame.Field) int {
	rowBytes := frame.RowBytes(fields)
	if rowBytes < 1 {
		rowBytes = 1
	}
	n := TargetBatchBytes / rowBytes
	if n < MinBatchRows {
		return MinBatchRows
	}
	if n > MaxBatchRows {
		return MaxBatchRows
	}
	return int(n)
}

// ReadOptions shapes how a source is read. The zero value is the default: one
// connection, a row-counted batch size, no byte ceiling.
type ReadOptions struct {
	// BatchRows fixes the rows per batch. Zero lets the reader choose.
	BatchRows int
	// Bounded sizes batches by bytes rather than rows, which is what a run
	// with a memory budget wants.
	Bounded bool
	// Readers is how many connections read one table at once. Zero or one
	// keeps the single connection, which is the default because splitting
	// gives up the order rows arrive in. Only Postgres tables can be split.
	Readers int
	// Ctx cancels a read the caller has given up on: a database that has
	// stopped answering, a process the scheduler is tearing down. Nil means
	// context.Background.
	Ctx context.Context
	// Filters are declared block predicates, pushed into the source's WHERE
	// clause so unread rows cost nothing. They are compiled by this package
	// and validated against the declared columns before a connection opens.
	Filters []string
	// EngineFilters are further conjuncts the caller proved the read may apply
	// itself because they name only this table's plain columns, and that no
	// source can be sent as text (CASE, arithmetic, IS DISTINCT FROM, RLIKE).
	// The reader that selects rows in its scan (the Iceberg fast reader) runs
	// them there, after the declared and pushed filters; every other reader
	// ignores them, since the caller applies them downstream regardless.
	EngineFilters []*predicate.Expr
	// Limit caps the rows this read yields. Pushed into the query where the
	// dialect can say it, and enforced over the batch stream regardless.
	Limit int
	// Positions asks a Replayable read to carry each row's raw position (its
	// place among every row of the snapshot's files, in read order, before
	// any filter) as a trailing int column named PositionField, so a caller
	// can name rows to a later read of the same snapshot. Readers that cannot
	// replay ignore it.
	Positions bool
	// Keep, sorted ascending, are raw positions (as Positions reports them)
	// of the only rows a Replayable read should yield: a selection decided by
	// an earlier, narrower read of the same snapshot, applied in the scan so
	// the columns of the rows not kept are never decoded. Readers that cannot
	// replay ignore it.
	Keep []int64
	// Skip, when it carries a bound, makes an ebcdic file source drop a record
	// that does not decode instead of failing on it, and counts what it
	// dropped. It is the caller's choice and not the document's: the PySpark
	// engine has no such option, so the document cannot ask. Other sources
	// ignore it.
	Skip *SkipLog
}

// Open prepares a block's source for streaming.
func Open(
	src contract.Source, cols []contract.Column,
	conns *contract.Connections, cats Catalogs, opt ReadOptions,
) (*Streamed, error) {
	if opt.Ctx == nil {
		opt.Ctx = context.Background()
	}
	var (
		s   *Streamed
		err error
	)
	switch src.Kind {
	case "jdbc", "odbc":
		s, err = openJDBC(src, cols, conns, opt)
	case "iceberg":
		s, err = openIceberg(src, cols, cats, opt)
	case "file":
		s, err = openEBCDIC(src, cols, conns, opt)
	default:
		return nil, fmt.Errorf(
			"UNSUPPORTED_SOURCE: %q is not implemented by the Go engine yet", src.Kind)
	}
	if err != nil {
		return nil, err
	}
	// What the source did not take is evaluated here, on its rows, before the
	// cap: a row limit pushed to the database before this filter would count
	// rows the filter then removes.
	if len(s.Residual) > 0 && !s.filtersApplied {
		if s.Batches, err = keepResidual(s.Fields, s.Batches, cols, s.Residual); err != nil {
			return nil, err
		}
	}
	// The cap is applied here as well as pushed, so it holds for a source whose
	// dialect cannot express it and for mode "sql", whose query is the
	// document's own and must not be rewritten. Where it was pushed this
	// truncates nothing, because the rows never arrived.
	if opt.Limit > 0 {
		s.Batches = limitStream(s.Batches, opt.Limit)
	}
	return s, nil
}

// Read materialises a block's source.
//
// It is Open drained into one frame, so the streaming path is the only
// implementation and the two cannot disagree about a type coercion or a null.
func Read(src contract.Source, cols []contract.Column, conns *contract.Connections, cats Catalogs) (*frame.Frame, Dataset, error) {
	s, err := Open(src, cols, conns, cats, ReadOptions{})
	if err != nil {
		return nil, Dataset{}, err
	}
	f, err := frame.Collect(s.Batches)
	if err != nil {
		return nil, s.Dataset, err
	}
	if f == nil {
		// An empty source is still a frame with a schema; a nil one would make
		// every downstream operator special-case it.
		f = frame.New(s.Fields)
	}
	return f, s.Dataset, nil
}

// dsn converts a connection's native URL and its properties into a Go driver
// name and DSN.
//
// The URLs are the dialects' own — postgres, mysql, clickhouse, trino,
// snowflake, databricks, sqlserver — because that is what an operator arrives
// with and what the platform's connection file already holds. A leading jdbc:
// is stripped rather than rejected, so a document written for the other engine
// still resolves here; everything after the prefix is the native scheme
// anyway.
//
// Credentials may ride in the URL's userinfo or in the properties map; the
// properties never appear in a pipeline document, which is what lets lineage
// name a dataset without naming a host. Anything this engine cannot honour is
// a typed error naming the scheme, so a misconfigured connection fails before
// a row is read rather than deep inside a driver.
func dsn(c contract.Connection) (driver string, target string, err error) {
	raw := strings.TrimSpace(c.URL)
	raw = strings.TrimPrefix(raw, "jdbc:")
	// SQL Server and Databricks JDBC spellings put semicolon parameters on
	// the authority — host;databaseName=db;UID=x — which url.Parse cannot
	// read. Normalise them into query parameters first.
	raw = normaliseSemicolonParams(raw)
	raw = normaliseOracleJDBC(raw)

	u, err := url.Parse(raw)
	if err != nil {
		// Neither the URL nor url.Error is safe to serialize: both can hold
		// userinfo, query tokens, and semicolon-style JDBC credentials.
		return "", "", fmt.Errorf("CONNECTION_UNAVAILABLE: invalid connection URL")
	}
	user := c.Properties["user"]
	pass := c.Properties["password"]
	if u.User != nil {
		if u.User.Username() != "" {
			user = u.User.Username()
		}
		if p, ok := u.User.Password(); ok {
			pass = p
		}
	}
	db := strings.Trim(u.Path, "/")

	switch u.Scheme {
	case "postgresql", "postgres":
		q := u.Query()
		if q.Get("sslmode") == "" {
			q.Set("sslmode", "disable")
		}
		return "pgx", (&url.URL{
			Scheme:   "postgres",
			User:     url.UserPassword(user, pass),
			Host:     u.Host,
			Path:     "/" + db,
			RawQuery: q.Encode(),
		}).String(), nil

	case "mysql":
		// parseTime hands back time.Time rather than []byte for DATE and
		// DATETIME, so the frame gets a real instant instead of a string.
		// Built by the driver's own formatter rather than by hand: a password
		// containing @, : or / is legal and breaks a hand-built DSN, which
		// then fails as an unreachable host rather than as a bad password.
		cfg := mysqldriver.NewConfig()
		cfg.User, cfg.Passwd = user, pass
		cfg.Net, cfg.Addr, cfg.DBName = "tcp", u.Host, db
		cfg.ParseTime = true
		cfg.Loc = time.UTC
		return "mysql", cfg.FormatDSN(), nil

	case "clickhouse":
		q := u.Query()
		if user != "" && q.Get("username") == "" {
			q.Set("username", user)
		}
		if pass != "" && q.Get("password") == "" {
			q.Set("password", pass)
		}
		return "clickhouse", (&url.URL{
			Scheme: "clickhouse", Host: u.Host, Path: "/" + db, RawQuery: q.Encode(),
		}).String(), nil

	case "trino", "presto":
		scheme := "http"
		if u.Port() == "443" || strings.EqualFold(c.Properties["ssl"], "true") {
			scheme = "https"
		}
		target := scheme + "://" + u.Host
		if user != "" {
			target += "?user=" + url.QueryEscape(user)
		}
		q := u.Query()
		for _, k := range []string{"catalog", "schema"} {
			if v := q.Get(k); v != "" {
				target += "&" + k + "=" + url.QueryEscape(v)
			}
		}
		// Everything else in the properties rides along as client tags or
		// custom headers the driver documents.
		keys := make([]string, 0, len(c.Properties))
		for k := range c.Properties {
			if k == "user" || k == "password" || k == "ssl" {
				continue
			}
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			target += "&" + url.QueryEscape(k) + "=" + url.QueryEscape(c.Properties[k])
		}
		return "trino", target, nil

	case "sqlserver", "mssql":
		q := u.Query()
		if db != "" && q.Get("database") == "" {
			q.Set("database", db)
		}
		return "sqlserver", (&url.URL{
			Scheme:   "sqlserver",
			User:     url.UserPassword(user, pass),
			Host:     u.Host,
			RawQuery: q.Encode(),
		}).String(), nil

	case "oracle":
		// go-ora's URL form: oracle://user:password@host:port/service. The
		// path is the service name (a PDB's, or the CDB's), never a SID.
		// Passed through url.UserPassword so a user like C##LOGMINER, whose
		// '#' would otherwise start a fragment, survives.
		if u.Host == "" || db == "" {
			return "", "", fmt.Errorf(
				"CONNECTION_UNAVAILABLE: an oracle connection needs its host and service name, e.g. oracle://host:1521/FREEPDB1")
		}
		return "oracle", (&url.URL{
			Scheme:   "oracle",
			User:     url.UserPassword(user, pass),
			Host:     u.Host,
			Path:     "/" + db,
			RawQuery: u.Query().Encode(),
		}).String(), nil

	case "snowflake":
		if u.Host == "" {
			return "", "", fmt.Errorf(
				"CONNECTION_UNAVAILABLE: a snowflake connection needs its account host, e.g. snowflake://acct.snowflakecomputing.com/db/schema")
		}
		q := u.Query()
		// gosnowflake reads the account identifier from the host, then
		// database and schema from the path, and everything else — warehouse,
		// role, region pairs — from query parameters.
		auth := ""
		if user != "" || pass != "" {
			auth = url.UserPassword(user, pass).String() + "@"
		}
		return "snowflake", fmt.Sprintf("%s%s/%s?%s", auth, u.Host, db, q.Encode()), nil

	case "databricks":
		httpPath := u.Query().Get("httpPath")
		if httpPath == "" {
			httpPath = c.Properties["httpPath"]
		}
		if httpPath == "" {
			return "", "", fmt.Errorf(
				"CONNECTION_UNAVAILABLE: a databricks connection needs its httpPath, e.g. databricks://host?httpPath=/sql/1.0/warehouses/id")
		}
		token := pass
		if token == "" {
			token = u.Query().Get("password") // the JDBC PWD= spelling, normalised
		}
		if token == "" {
			token = c.Properties["token"]
		}
		q := u.Query()
		q.Del("httpPath") // carried once, below, where the driver wants it
		target := fmt.Sprintf("token:%s@%s?httpPath=%s", token, u.Host, url.QueryEscape(httpPath))
		if extra := q.Encode(); extra != "" {
			target += "&" + extra
		}
		return "databricks", target, nil

	case "odbc", "db2", "teradata":
		// Compiled in only with -tags odbcsql; the default build refuses
		// these with the tag named (odbc_off.go).
		return odbcDSN(u.Scheme, u, user, pass)

	default:
		return "", "", fmt.Errorf(
			"CONNECTION_UNAVAILABLE: %q is not a dialect this engine speaks; "+
				"supported schemes are postgres, mysql, clickhouse, trino, sqlserver, oracle, snowflake and databricks "+
				"(odbc, db2 and teradata with -tags odbcsql)", u.Scheme)
	}
}

// normaliseOracleJDBC rewrites the thin driver's spelling,
// oracle:thin:@//host:1521/service (or oracle:thin:@host:1521/service), into
// the URL form the rest of dsn reads. Anything else is returned unchanged.
func normaliseOracleJDBC(raw string) string {
	rest, ok := strings.CutPrefix(raw, "oracle:thin:@")
	if !ok {
		return raw
	}
	return "oracle://" + strings.TrimPrefix(rest, "//")
}

// normaliseSemicolonParams rewrites `scheme://host;p=v;p=v` — the SQL Server
// and Databricks JDBC spelling — into `scheme://host?p=v&p=v`, mapping the
// JDBC parameter names onto the ones the native drivers expect.
func normaliseSemicolonParams(raw string) string {
	base, params, found := strings.Cut(raw, ";")
	if !found {
		return raw
	}
	q := url.Values{}
	for _, pair := range strings.Split(params, ";") {
		k, v, ok := strings.Cut(pair, "=")
		if !ok {
			continue
		}
		// Known JDBC names map onto what the native driver expects; unknown
		// ones keep their own case, because httpPath is not httpPath to a
		// driver that checks it verbatim.
		switch strings.ToLower(k) {
		case "databasename":
			q.Set("database", v)
		case "uid":
			q.Set("user", v)
		case "pwd":
			q.Set("password", v)
		default:
			q[k] = append(q[k], v)
		}
	}
	if len(q) == 0 {
		return base
	}
	sep := "?"
	if strings.Contains(base, "?") {
		sep = "&"
	}
	return base + sep + q.Encode()
}

func openJDBC(
	src contract.Source, cols []contract.Column, conns *contract.Connections,
	opt ReadOptions,
) (*Streamed, error) {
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
		return nil, jdbcFailure("READ_FAILED", err)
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
			scanRows(rows, fields, kinds, batchRows, yield)
		}
		return &Streamed{Fields: fields, Dataset: ds, Batches: batches, Residual: residual}, nil
	}

	rows.Close()
	batches := readParts(opt.Ctx, db, query, whereOrAnd(hasWhere), parts, fields, kinds, batchRows)
	return &Streamed{Fields: fields, Dataset: ds, Batches: batches, Residual: residual}, nil
}

// declaredCase gives each column the spelling the document declared it with.
// Oracle folds an unquoted identifier to upper case, so a document that reads
// "id" gets "ID" back; every later stage looks columns up by the declared
// name. A column the document does not declare keeps what the database says.
func declaredCase(names []string, cols []contract.Column) []string {
	out := make([]string, len(names))
	for i, n := range names {
		out[i] = n
		for _, c := range cols {
			if strings.EqualFold(c.Name, n) {
				out[i] = c.Name
				break
			}
		}
	}
	return out
}

// scanRows drains a result set into batches and hands each to emit. It is the
// only place a JDBC row becomes a frame, so the single-connection and
// partitioned reads cannot disagree about a coercion or a null.
func scanRows(
	rows *sql.Rows, fields []frame.Field, kinds []frame.Kind, batchRows int,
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
			st.put(i, convert(*(h.(*any)), kinds[i], fields[i].Scale()))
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
	if !v.Null && v.Kind != k {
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
		return frame.Float(math.Float64frombits(uint64(p)))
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

// whereOrAnd is the keyword that adds a condition to a query: WHERE when it
// has none, AND when the pushed filters already opened the clause.
// describeQuery is the statement that learns a read's columns without reading
// a row: the query itself for a single connection, the query closed with a
// false condition for a partitioned read, whose real statements belong to the
// readers. The condition is joined with a space on both sides.
func describeQuery(query string, hasWhere, partitioned bool) string {
	if !partitioned {
		return query
	}
	return partQuery(query, whereOrAnd(hasWhere), "false")
}

// partQuery appends one reader's condition to the query.
func partQuery(query, joiner, where string) string {
	return query + " " + joiner + " " + where
}

func whereOrAnd(hasWhere bool) string {
	if hasWhere {
		return "AND"
	}
	return "WHERE"
}

// readParts streams one query per partition, concurrently, into a single
// sequence. Batches arrive in whatever order the readers produce them, which is
// the price of the parallelism and the reason it is opt-in.
func readParts(
	ctx context.Context, db *sql.DB, query, joiner string, parts []string,
	fields []frame.Field, kinds []frame.Kind, batchRows int,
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
				scanRows(rows, fields, kinds, batchRows, send)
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

// buildQueryWithFilters composes the read query with any declared block
// filters as its WHERE clause — the pushdown that makes a filtered read cost
// only what survives.
func buildQueryWithFilters(
	src contract.Source, cols []contract.Column, conn contract.Connection,
	filters []string, driver string, limit int,
) (string, Dataset, error) {
	ds := datasetOf(src, conn)
	if src.Mode == "sql" {
		if len(filters) > 0 {
			return "", ds, fmt.Errorf(
				"UNSUPPORTED_SOURCE: mode \"sql\" carries its own WHERE clause; " +
					"declare block filters on table reads instead")
		}
		// A document's own query is returned untouched: appending a clause to
		// arbitrary SQL is wrong for a UNION, for a query that already limits,
		// and for anything with a trailing comment. The stream cap covers it.
		return src.SQL, ds, nil
	}
	names := make([]string, 0, len(cols))
	for _, c := range cols {
		quoted, err := quoteIdent(c.Name)
		if err != nil {
			return "", ds, err
		}
		names = append(names, quoted)
	}
	if len(names) == 0 {
		names = append(names, "*")
	}
	table, err := safeTable(src.Table)
	if err != nil {
		return "", ds, err
	}
	top, tail := limitSyntax(driver, limit)
	query := fmt.Sprintf("SELECT %s%s FROM %s", top, strings.Join(names, ", "), table)
	if len(filters) == 0 {
		return query + tail, ds, nil
	}
	clauses := make([]string, 0, len(filters))
	for _, text := range filters {
		e, err := predicate.Compile(text)
		if err != nil {
			return "", ds, err
		}
		sql, err := e.SQL()
		if err != nil {
			return "", ds, err
		}
		clauses = append(clauses, sql)
	}
	return query + " WHERE " + strings.Join(clauses, " AND ") + tail, ds, nil
}

// limitSyntax renders a row cap for one dialect, as a SELECT prefix or a
// trailing clause.
//
// Six of the seven dialects this engine speaks take a trailing LIMIT. SQL
// Server has none and wants TOP (n) after the SELECT instead; its OFFSET/FETCH
// form is not used because it wants an ORDER BY, which a block read has no
// reason to carry.
func limitSyntax(driver string, limit int) (top, tail string) {
	if limit <= 0 {
		return "", ""
	}
	switch driver {
	case "sqlserver":
		return fmt.Sprintf("TOP (%d) ", limit), ""
	case "oracle":
		// 12c's row-limiting clause; ROWNUM would need a wrapping query.
		return "", fmt.Sprintf(" FETCH FIRST %d ROWS ONLY", limit)
	case "odbc":
		// DB2 says FETCH FIRST, Teradata says TOP, and the driver name is
		// "odbc" for both; the cap is enforced over the stream instead.
		return "", ""
	}
	return "", fmt.Sprintf(" LIMIT %d", limit)
}

// limitStream stops a stream once it has yielded limit rows, truncating the
// batch that crosses the line.
func limitStream(s frame.Stream, limit int) frame.Stream {
	return func(yield func(*frame.Frame, error) bool) {
		seen := 0
		for f, err := range s {
			if err != nil {
				yield(nil, err)
				return
			}
			if seen >= limit {
				return
			}
			if f != nil && seen+f.NumRows() > limit {
				f = headRows(f, limit-seen)
			}
			if f != nil {
				seen += f.NumRows()
			}
			if !yield(f, nil) {
				return
			}
		}
	}
}

// headRows copies the first n rows of a frame into a new one.
func headRows(f *frame.Frame, n int) *frame.Frame {
	out := f.CloneEmpty(n)
	for r := 0; r < n; r++ {
		out.AppendCells(0, f, r, nil)
	}
	return out
}

// quoteIdent quotes an identifier so a column named like a keyword still reads.
// Both Postgres and MySQL (in ANSI_QUOTES-less default mode) accept double
// quotes for identifiers in a SELECT list of this shape; the fixtures use plain
// lowercase names, and anything exotic is rejected rather than interpolated.
func quoteIdent(name string) (string, error) {
	if strings.TrimSpace(name) == "" {
		return "", fmt.Errorf("UNSUPPORTED_SOURCE: a column with no name cannot be selected")
	}
	if strings.ContainsAny(name, `"'`+"`;()"+" \t\r\n") {
		// Never interpolate something that could close the identifier — and
		// never quietly substitute for it either. This used to return
		// "/* rejected */ NULL", which is valid SQL: the read succeeded, the
		// column came back null for every row, and a document with a mistyped
		// name produced a run that looked like it had worked. A name this
		// engine will not interpolate is an error, the way an unusable table
		// name already was.
		return "", fmt.Errorf(
			"UNSUPPORTED_SOURCE: %q is not a column name this engine will select; "+
				"quotes, spaces, semicolons and parentheses are not part of one", name)
	}

	return name, nil
}

// safeTable checks the table a document names before it reaches a FROM clause.
// Columns have gone through quoteIdent since the beginning; the table went in
// raw, which is an asymmetry rather than an exploit — a document author already
// owns the connection — but a name is not a place to relax about it, and a
// mistyped one should say so rather than become SQL.
//
// A qualified name is allowed: each dot-separated part is checked on its own.
func safeTable(name string) (string, error) {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return "", fmt.Errorf("UNSUPPORTED_SOURCE: the source names no table")
	}
	for _, part := range strings.Split(trimmed, ".") {
		if part == "" || strings.ContainsAny(part, `"'`+"`;()"+" \t\r\n") {
			return "", fmt.Errorf(
				"UNSUPPORTED_SOURCE: %q is not a table name; a qualified name is "+
					"schema.table, and quotes, spaces, semicolons and parentheses "+
					"are not part of one", name)
		}
	}
	return trimmed, nil
}

// convert coerces a driver value into a typed frame value.
func convert(v any, k frame.Kind, scale int32) frame.Value {
	if v == nil {
		return frame.NullOf(k)
	}
	switch k {
	case frame.KindDecimal:
		// Never through float64. A driver hands numeric back as bytes or a
		// string precisely because it does not fit a float, and routing it
		// through one here would undo the whole point of the type.
		switch t := v.(type) {
		case []byte:
			return decimalFrom(string(t), scale)
		case string:
			return decimalFrom(t, scale)
		case int64:
			if unscaled, err := decimal.Rescale(t, 0, scale); err == nil {
				return frame.Decimal(unscaled, scale)
			}

			return frame.NullOf(k)
		}

		return frame.NullOf(k)
	case frame.KindInt:
		switch t := v.(type) {
		case int64:
			return frame.Int(t)
		case int32:
			return frame.Int(int64(t))
		case float64:
			return frame.Int(int64(t))
		case []byte:
			return parseInto(string(t), k)
		case string:
			return parseInto(t, k)
		}
	case frame.KindFloat:
		switch t := v.(type) {
		case float64:
			return frame.Float(t)
		case float32:
			return frame.Float(float64(t))
		case int64:
			return frame.Float(float64(t))
		case []byte:
			return parseInto(string(t), k)
		case string:
			return parseInto(t, k)
		}
	case frame.KindBool:
		switch t := v.(type) {
		case bool:
			return frame.Bool(t)
		case int64:
			return frame.Bool(t != 0)
		case []byte:
			return frame.Bool(string(t) == "1" || strings.EqualFold(string(t), "true"))
		}
	case frame.KindDate, frame.KindTimestamp:
		switch t := v.(type) {
		case time.Time:
			if k == frame.KindDate {
				return frame.Date(t.UTC())
			}
			return frame.Time(t.UTC())
		case []byte:
			return parseInto(string(t), k)
		case string:
			return parseInto(t, k)
		}
	}
	// Default: render whatever arrived as text.
	switch t := v.(type) {
	case []byte:
		return frame.Str(string(t))
	case string:
		return frame.Str(t)
	case time.Time:
		return frame.Str(t.UTC().Format(time.RFC3339))
	default:
		return frame.Str(fmt.Sprint(t))
	}
}

func parseInto(s string, k frame.Kind) frame.Value { return parseIntoField(s, frame.Field{Kind: k}) }

// parseIntoField reads a driver's text into the declared type.
//
// It takes the field rather than the kind because a decimal is not a type
// without its scale: "12.5" is 125 at scale 1 and 1250 at scale 2, and a
// parser told only "decimal" has to guess. When the decimal kind was added,
// this function was not given a case for it, so a text column declared
// decimal fell past every case to the null at the bottom — a money column
// that read as empty rather than as wrong, which is harder to notice and no
// better.
func parseIntoField(s string, f frame.Field) frame.Value {
	s = strings.TrimSpace(s)
	k := f.Kind
	switch k {
	case frame.KindDecimal:
		// At the column's own scale, so the value that lands is the value the
		// schema promised. A string that is not a number stays null, as it
		// does for every other kind here.
		unscaled, err := decimal.Parse(s, f.Scale())
		if err != nil {
			return frame.NullOf(k)
		}

		return frame.Decimal(unscaled, f.Scale())
	case frame.KindInt:
		var i int64
		if _, err := fmt.Sscanf(s, "%d", &i); err == nil {
			return frame.Int(i)
		}
	case frame.KindFloat:
		var f float64
		if _, err := fmt.Sscanf(s, "%g", &f); err == nil {
			return frame.Float(f)
		}
	case frame.KindDate, frame.KindTimestamp:
		for _, layout := range []string{
			time.RFC3339Nano, time.RFC3339, "2006-01-02 15:04:05", "2006-01-02",
		} {
			if t, err := time.Parse(layout, s); err == nil {
				if k == frame.KindDate {
					return frame.Date(t.UTC())
				}
				return frame.Time(t.UTC())
			}
		}
	}
	return frame.NullOf(k)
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

// isAuthError recognises the drivers' ways of saying the credential was
// refused.
func isAuthError(err error) bool {
	msg := strings.ToLower(err.Error())
	for _, m := range []string{
		"password authentication failed", "28p01", "sqlstate 28", "28000",
		"access denied for user", "login failed for user", "ora-01017",
		"invalid authorization specification", "authentication failed",
		"invalid username", "invalid password",
	} {
		if strings.Contains(msg, m) {
			return true
		}
	}
	return false
}

// decimalFrom parses a driver's textual numeric at the column's scale.
//
// A value carrying more precision than the column declares is a null rather
// than a rounded number: the column said what it holds, and quietly rounding
// a payment to fit is the failure this type exists to prevent. The read
// reports it as a null the quality gate can catch.
func decimalFrom(text string, scale int32) frame.Value {
	unscaled, err := decimal.Parse(text, scale)
	if err != nil {
		return frame.NullOf(frame.KindDecimal)
	}

	return frame.Decimal(unscaled, scale)
}

// FiltersApplied reports whether the source evaluated every filter it was
// given exactly as the engine would: the declared ones, the pushed ones and
// the engine-only conjuncts (ReadOptions.EngineFilters). A caller that
// routed a downstream filter's conjuncts into this read need not evaluate
// them again on the rows that come out of it.
func (s *Streamed) FiltersApplied() bool { return s.filtersApplied }
