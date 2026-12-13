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
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"net/url"
	"os"
	"reflect"
	"sort"
	"strconv"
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
		// pgx (from 5.11) reads the URI as libpq does, and to libpq a + in
		// a query value is a plus, not the space Encode writes it for:
		// options=-c statement_timeout=0 arrived as "-c+statement_timeout=0".
		// A space goes as %20, which every parser reads the same way; a
		// literal + is already %2B.
		return "pgx", (&url.URL{
			Scheme:   "postgres",
			User:     url.UserPassword(user, pass),
			Host:     u.Host,
			Path:     "/" + db,
			RawQuery: strings.ReplaceAll(q.Encode(), "+", "%20"),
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
		// trino-go-client reads the user, and the password, from the URL's
		// userinfo and nothing else: a ?user= parameter is ignored and every
		// statement is refused with 401. It sends a password only over
		// https and drops it silently over http, so a password with http is
		// refused here rather than becoming an anonymous connection.
		q := u.Query()
		if user == "" {
			user = q.Get("user") // the JDBC driver's ?user= spelling
		}
		if pass == "" {
			pass = q.Get("password")
		}
		if user == "" {
			return "", "", fmt.Errorf(
				"CONNECTION_UNAVAILABLE: a trino connection needs a user, as trino://user@host:8080/catalog/schema or properties.user; Trino refuses a statement without one")
		}
		scheme := "http"
		if u.Port() == "443" || strings.EqualFold(c.Properties["ssl"], "true") || strings.EqualFold(q.Get("SSL"), "true") {
			scheme = "https"
		}
		if pass != "" && scheme != "https" {
			return "", "", fmt.Errorf(
				"CONNECTION_UNAVAILABLE: a trino password is sent only over https (Trino accepts one only over TLS, and the driver drops it over http); set properties.ssl to true")
		}
		// The JDBC form names the catalog and schema in the path,
		// trino://host:8080/catalog/schema; a query parameter overrides it.
		catalog, schema, _ := strings.Cut(db, "/")
		out := url.Values{}
		for k, vs := range q {
			switch k {
			case "user", "password", "SSL", "catalog", "schema":
				continue
			}
			out[k] = vs
		}
		if v := q.Get("catalog"); v != "" {
			catalog = v
		}
		if v := q.Get("schema"); v != "" {
			schema = v
		}
		if catalog != "" {
			out.Set("catalog", catalog)
		}
		if schema != "" {
			out.Set("schema", schema)
		}
		// Everything else in the properties rides along as one of the
		// driver's own DSN parameters (source, session_properties, ...).
		for k, v := range c.Properties {
			switch k {
			case "user", "password", "ssl":
				continue
			}
			out.Set(k, v)
		}
		auth := url.User(user)
		if pass != "" {
			auth = url.UserPassword(user, pass)
		}
		return "trino", (&url.URL{Scheme: scheme, User: auth, Host: u.Host, RawQuery: out.Encode()}).String(), nil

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

// cellAdjusters returns the per-column fixes a driver's values need before
// they mean what the database meant, or nil when none does.
//
// trino-go-client parses a zone-less DATE, TIME or TIMESTAMP in the process's
// local zone (time.Local), so the same row read on a machine in New York and
// one in Kolkata landed as different instants, and a DATE east of UTC landed
// as the day before. A zone-less value is a wall clock, which this engine
// reads as UTC (as a Postgres session here is pinned to UTC): it is rebuilt in
// UTC from the fields the driver parsed. A TIME has no date and the contract
// no time type, so it becomes its own text at its precision, 15:04:05.fff. And a REAL travels
// as JSON text, which the driver parses as a float64 — not the float32 the
// column holds (REAL 0.1 arrived as 0.1, not 0.10000000149011612); it is
// narrowed back, which is the value Trino holds and the one Spark's JDBC
// read widens to a double.
//
// go-sql-driver/mysql (from 1.11) hands a BIGINT UNSIGNED above 2^63-1 back
// as its decimal text rather than a uint64. Read back into a uint64, it
// meets the rule every unsigned integer does here (convert: a value the
// declared type cannot hold is a null), where the text would have been
// parsed by the declared type's own rules instead: a bool column read it as
// false, a timestamp column as null.
func cellAdjusters(driver string, rows *sql.Rows) []func(any) any {
	if driver != "trino" && driver != "mysql" {
		return nil
	}
	types, err := rows.ColumnTypes()
	if err != nil {
		return nil
	}
	var out []func(any) any
	set := func(i int, f func(any) any) {
		if out == nil {
			out = make([]func(any) any, len(types))
		}
		out[i] = f
	}
	for i, ct := range types {
		if driver == "mysql" {
			if strings.ToUpper(ct.DatabaseTypeName()) == "UNSIGNED BIGINT" {
				set(i, unsignedFromText)
			}
			continue
		}
		switch strings.ToUpper(ct.DatabaseTypeName()) {
		case "DATE", "TIMESTAMP":
			set(i, func(v any) any {
				if t, ok := v.(time.Time); ok {
					return wallClockUTC(t)
				}
				return v
			})
		case "TIME":
			layout := "15:04:05"
			if p, _, ok := ct.DecimalSize(); ok && p > 0 && p <= 9 {
				layout += "." + strings.Repeat("0", int(p)) // TIME(3) is 12:34:56.789, as Trino prints it
			}
			set(i, func(v any) any {
				if t, ok := v.(time.Time); ok {
					return t.Format(layout)
				}
				return v
			})
		case "REAL":
			set(i, func(v any) any {
				if f, ok := v.(float64); ok {
					return float32(f)
				}
				return v
			})
		}
	}
	return out
}

// unsignedFromText reads an unsigned integer a driver sent as text back into
// the uint64 it is, and leaves anything else alone.
func unsignedFromText(v any) any {
	var text string
	switch t := v.(type) {
	case []byte:
		text = string(t)
	case string:
		text = t
	default:
		return v
	}
	if n, err := strconv.ParseUint(text, 10, 64); err == nil {
		return n
	}
	return v
}

// wallClockUTC is the same wall clock read in UTC.
func wallClockUTC(t time.Time) time.Time {
	return time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), time.UTC)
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
//
// The drivers hand back what their wire protocol carries, not a database/sql
// standard type: ClickHouse's gives each integer width its own Go type
// (int8, uint16, uint64...), a big.Int for the 128- and 256-bit ones, and a
// *string for LowCardinality(Nullable(String)). Before those were handled
// here they fell through to the text default, and a text value staged into
// an integer column landed as 0 — an Int8 of -128 read as 0 with no error.
// An integer the declared type cannot hold (a UInt64 past 2^63-1) is a null,
// as an over-precise decimal is: never a wrapped number.
func convert(v any, k frame.Kind, scale int32) frame.Value {
	v = derefDriverValue(v)
	if v == nil {
		return frame.NullOf(k)
	}
	if i, isInt, fits := integerOf(v); isInt {
		switch k {
		case frame.KindInt, frame.KindFloat, frame.KindDecimal, frame.KindBool:
			if !fits {
				return frame.NullOf(k)
			}
			switch k {
			case frame.KindInt:
				return frame.Int(i)
			case frame.KindFloat:
				return frame.Float(float64(i))
			case frame.KindBool:
				return frame.Bool(i != 0)
			}
			if unscaled, err := decimal.RescaleWide(decimal.I128(i), 0, scale); err == nil {
				return frame.DecimalOf(unscaled, scale, 0)
			}
			return frame.NullOf(k)
		}
	}
	if b, ok := v.(big.Int); ok {
		v = b.String() // a value whose String is on the pointer prints as a struct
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
			if unscaled, err := decimal.RescaleWide(decimal.I128(t), 0, scale); err == nil {
				return frame.DecimalOf(unscaled, scale, 0)
			}

			return frame.NullOf(k)
		case fmt.Stringer:
			// A driver's own decimal type (ClickHouse hands back one for a
			// Decimal column): its text is every digit, exactly.
			return decimalFrom(t.String(), scale)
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
		if _, ok := t.(fmt.Stringer); !ok {
			if text, ok := nestedText(t); ok {
				return frame.Str(text)
			}
		}
		return frame.Str(fmt.Sprint(t))
	}
}

// derefDriverValue unwraps a pointer a driver returned for a nullable cell —
// nil is a null — and leaves alone a pointer whose String is the value.
func derefDriverValue(v any) any {
	if v == nil {
		return nil
	}
	if b, ok := v.(*big.Int); ok {
		if b == nil {
			return nil
		}
		return *b
	}
	if _, ok := v.(fmt.Stringer); ok {
		return v
	}
	rv := reflect.ValueOf(v)
	for rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return nil
		}
		rv = rv.Elem()
	}
	return rv.Interface()
}

// integerOf reads any Go integer a driver may return, and a big.Int, as an
// int64: isInt says the value was an integer, fits that it is within int64.
func integerOf(v any) (i int64, isInt, fits bool) {
	switch t := v.(type) {
	case int64:
		return t, true, true
	case int32:
		return int64(t), true, true
	case int16:
		return int64(t), true, true
	case int8:
		return int64(t), true, true
	case int:
		return int64(t), true, true
	case uint8:
		return int64(t), true, true
	case uint16:
		return int64(t), true, true
	case uint32:
		return int64(t), true, true
	case uint64:
		return int64(t), true, t <= math.MaxInt64
	case uint:
		return int64(t), true, uint64(t) <= math.MaxInt64
	case big.Int:
		return t.Int64(), true, t.IsInt64()
	}
	return 0, false, false
}

// nestedText renders an array, map or tuple a driver returned, for a column
// declared string, as JSON text with map keys sorted — the database's value,
// not Go's %v of it ("[1 2]", "map[k:1]"). It reports false for anything
// that is not a container.
func nestedText(v any) (string, bool) {
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Slice, reflect.Array, reflect.Map:
	default:
		return "", false
	}
	var b strings.Builder
	writeNested(&b, rv)
	return b.String(), true
}

func writeNested(b *strings.Builder, rv reflect.Value) {
	for rv.Kind() == reflect.Pointer || rv.Kind() == reflect.Interface {
		if rv.IsNil() {
			b.WriteString("null")
			return
		}
		rv = rv.Elem()
	}
	if rv.CanInterface() {
		switch t := rv.Interface().(type) {
		case time.Time:
			b.WriteString(strconv.Quote(t.UTC().Format(time.RFC3339Nano)))
			return
		case big.Int:
			b.WriteString(t.String())
			return
		case json.Number: // trino-go-client's number inside an array, map or row
			b.WriteString(t.String())
			return
		case fmt.Stringer:
			b.WriteString(strconv.Quote(t.String()))
			return
		}
	}
	switch rv.Kind() {
	case reflect.Slice, reflect.Array:
		b.WriteByte('[')
		for i := 0; i < rv.Len(); i++ {
			if i > 0 {
				b.WriteByte(',')
			}
			writeNested(b, rv.Index(i))
		}
		b.WriteByte(']')
	case reflect.Map:
		keys := rv.MapKeys()
		text := make([]string, len(keys))
		for i, k := range keys {
			var kb strings.Builder
			writeNested(&kb, k)
			text[i] = kb.String()
		}
		order := make([]int, len(keys))
		for i := range order {
			order[i] = i
		}
		sort.Slice(order, func(a, c int) bool { return text[order[a]] < text[order[c]] })
		b.WriteByte('{')
		for n, i := range order {
			if n > 0 {
				b.WriteByte(',')
			}
			if keys[i].Kind() == reflect.String {
				b.WriteString(text[i])
			} else {
				b.WriteString(strconv.Quote(text[i]))
			}
			b.WriteByte(':')
			writeNested(b, rv.MapIndex(keys[i]))
		}
		b.WriteByte('}')
	case reflect.String:
		b.WriteString(strconv.Quote(rv.String()))
	case reflect.Bool:
		b.WriteString(strconv.FormatBool(rv.Bool()))
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		b.WriteString(strconv.FormatInt(rv.Int(), 10))
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		b.WriteString(strconv.FormatUint(rv.Uint(), 10))
	case reflect.Float32:
		b.WriteString(strconv.FormatFloat(rv.Float(), 'g', -1, 32))
	case reflect.Float64:
		b.WriteString(strconv.FormatFloat(rv.Float(), 'g', -1, 64))
	default:
		b.WriteString(strconv.Quote(fmt.Sprint(rv.Interface())))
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
		unscaled, err := decimal.ParseWide(s, f.Scale())
		if err != nil || !unscaled.FitsPrecision(f.Precision()) {
			return frame.NullOf(k)
		}

		return frame.DecimalOf(unscaled, f.Scale(), f.Precision())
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

// decimalFrom parses a driver's textual numeric at the column's scale.
//
// A value carrying more precision than the column declares is a null rather
// than a rounded number: the column said what it holds, and quietly rounding
// a payment to fit is the failure this type exists to prevent. The read
// reports it as a null the quality gate can catch.
func decimalFrom(text string, scale int32) frame.Value {
	if unscaled, err := decimal.Parse(text, scale); err == nil {
		return frame.Decimal(unscaled, scale)
	}
	// Past eighteen digits: the same parse at 128 bits.
	unscaled, err := decimal.ParseWide(text, scale)
	if err != nil {
		return frame.NullOf(frame.KindDecimal)
	}

	return frame.DecimalOf(unscaled, scale, 0)
}

// FiltersApplied reports whether the source evaluated every filter it was
// given exactly as the engine would: the declared ones, the pushed ones and
// the engine-only conjuncts (ReadOptions.EngineFilters). A caller that
// routed a downstream filter's conjuncts into this read need not evaluate
// them again on the rows that come out of it.
func (s *Streamed) FiltersApplied() bool { return s.filtersApplied }
