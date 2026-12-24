package sources

import (
	"fmt"
	"net/url"
	"strings"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"

	"github.com/xogtatech/artio-etl/internal/contract"
)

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
	driver, target, _, err = resolve(c)
	return driver, target, err
}

// resolve is dsn with the connection's transport, read from its TLS settings
// strictly (transport.go). The settings it reads are the ones the DSN
// carries to the driver.
func resolve(c contract.Connection) (driver string, target string, tr Transport, err error) {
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
		return "", "", Transport{}, fmt.Errorf("CONNECTION_UNAVAILABLE: invalid connection URL")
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
		if tr, err = postgresTLS(q, c.Properties); err != nil {
			return "", "", Transport{}, err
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
		}).String(), tr, nil

	case "mysql":
		// parseTime hands back time.Time rather than []byte for DATE and
		// DATETIME, so the frame gets a real instant instead of a string.
		// Built by the driver's own formatter rather than by hand: a password
		// containing @, : or / is legal and breaks a hand-built DSN, which
		// then fails as an unreachable host rather than as a bad password.
		tlsValue, mt, err := mysqlTLS(u.Query())
		if err != nil {
			return "", "", Transport{}, err
		}
		cfg := mysqldriver.NewConfig()
		cfg.User, cfg.Passwd = user, pass
		cfg.Net, cfg.Addr, cfg.DBName = "tcp", u.Host, db
		cfg.ParseTime = true
		cfg.Loc = time.UTC
		// The session is UTC, as a Postgres one is (openSQL). A TIMESTAMP is an
		// instant that the server prints and compares in the session's zone, so
		// without this its value was the server's wall clock read as UTC, and a
		// bound on it stood hours away from the moment it named.
		cfg.Params = map[string]string{"time_zone": "'+00:00'"}
		// The connection's tls, which the rebuilt DSN used to drop.
		cfg.TLSConfig = tlsValue
		return "mysql", cfg.FormatDSN(), mt, nil

	case "clickhouse":
		q := u.Query()
		if tr, err = clickhouseTLS(q); err != nil {
			return "", "", Transport{}, err
		}
		if user != "" && q.Get("username") == "" {
			q.Set("username", user)
		}
		if pass != "" && q.Get("password") == "" {
			q.Set("password", pass)
		}
		return "clickhouse", (&url.URL{
			Scheme: "clickhouse", Host: u.Host, Path: "/" + db, RawQuery: q.Encode(),
		}).String(), tr, nil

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
			return "", "", Transport{}, fmt.Errorf(
				"CONNECTION_UNAVAILABLE: a trino connection needs a user, as trino://user@host:8080/catalog/schema or properties.user; Trino refuses a statement without one")
		}
		scheme := "http"
		if u.Port() == "443" || strings.EqualFold(c.Properties["ssl"], "true") || strings.EqualFold(q.Get("SSL"), "true") {
			scheme = "https"
		}
		if pass != "" && scheme != "https" {
			return "", "", Transport{}, fmt.Errorf(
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
		return "trino", (&url.URL{Scheme: scheme, User: auth, Host: u.Host, RawQuery: out.Encode()}).String(), Transport{}, nil

	case "sqlserver", "mssql":
		q := u.Query()
		if tr, err = sqlserverTLS(q); err != nil {
			return "", "", Transport{}, err
		}
		if db != "" && q.Get("database") == "" {
			q.Set("database", db)
		}
		return "sqlserver", (&url.URL{
			Scheme:   "sqlserver",
			User:     url.UserPassword(user, pass),
			Host:     u.Host,
			RawQuery: q.Encode(),
		}).String(), tr, nil

	case "oracle":
		// go-ora's URL form: oracle://user:password@host:port/service. The
		// path is the service name (a PDB's, or the CDB's), never a SID.
		// Passed through url.UserPassword so a user like C##LOGMINER, whose
		// '#' would otherwise start a fragment, survives.
		if u.Host == "" || db == "" {
			return "", "", Transport{}, fmt.Errorf(
				"CONNECTION_UNAVAILABLE: an oracle connection needs its host and service name, e.g. oracle://host:1521/FREEPDB1")
		}
		if tr, err = oracleTLS(u.Query()); err != nil {
			return "", "", Transport{}, err
		}
		// go-ora reads a DATE or TIMESTAMP, which has no zone, in the zone of
		// the server's machine unless it is told one. It is a wall clock, read
		// here as UTC as every other database's is.
		q := u.Query()
		stated := false
		for k := range q {
			stated = stated || strings.EqualFold(k, "server location")
		}
		if !stated {
			q.Set("server location", "UTC")
		}
		return "oracle", (&url.URL{
			Scheme:   "oracle",
			User:     url.UserPassword(user, pass),
			Host:     u.Host,
			Path:     "/" + db,
			RawQuery: q.Encode(),
		}).String(), tr, nil

	case "snowflake":
		if u.Host == "" {
			return "", "", Transport{}, fmt.Errorf(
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
		return "snowflake", fmt.Sprintf("%s%s/%s?%s", auth, u.Host, db, q.Encode()), Transport{}, nil

	case "databricks":
		httpPath := u.Query().Get("httpPath")
		if httpPath == "" {
			httpPath = c.Properties["httpPath"]
		}
		if httpPath == "" {
			return "", "", Transport{}, fmt.Errorf(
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
		return "databricks", target, Transport{}, nil

	case "odbc", "db2", "teradata":
		// Compiled in only with -tags odbcsql; the default build refuses
		// these with the tag named (odbc_off.go).
		if u.Scheme == "db2" {
			if tr, err = db2TLS(u.Query()); err != nil {
				return "", "", Transport{}, err
			}
		}
		driver, target, err = odbcDSN(u.Scheme, u, user, pass)
		if err != nil {
			return "", "", Transport{}, err
		}
		return driver, target, tr, nil

	default:
		return "", "", Transport{}, fmt.Errorf(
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

// DSN is a connection's database/sql driver name and DSN, by the rules the
// database sources use: a delivery to a database reaches it the way a read
// from it does, from the same connections file entry.
func DSN(c contract.Connection) (driver string, target string, err error) { return dsn(c) }
