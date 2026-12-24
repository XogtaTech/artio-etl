package sources

import (
	mysqldriver "github.com/go-sql-driver/mysql"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/xogtatech/artio-etl/internal/contract"
)

func props(kv map[string]string) map[string]string { return kv }

// The URLs in a connections file are the dialects' own, not JDBC shims: what
// arrives is clickhouse:// or snowflake:// or databricks://, and each driver
// wants its own DSN spelling out the other end. Getting a mapping wrong
// produces a connection that opens and answers nothing useful, so each one is
// pinned here rather than trusted to a live database.
func TestNativeURLsMapToDriverDSNs(t *testing.T) {
	cases := []struct {
		name   string
		conn   contract.Connection
		driver string
		want   string // exact, or prefix when drivers append volatile defaults
	}{
		{
			name:   "postgres keeps its native scheme",
			conn:   contract.Connection{URL: "postgres://u:p@db.internal:5432/finance"},
			driver: "pgx",
			want:   "postgres://u:p@db.internal:5432/finance?sslmode=prefer",
		},
		{
			name:   "mysql",
			conn:   contract.Connection{URL: "mysql://db.internal:3306/finance"},
			driver: "mysql",
			want:   "tcp(db.internal:3306)/finance",
		},
		{
			name: "clickhouse native with credentials from properties",
			conn: contract.Connection{
				URL:        "clickhouse://ch.internal:9000/analytics",
				Properties: props(map[string]string{"user": "etl", "password": "pw"}),
			},
			driver: "clickhouse",
			want:   "clickhouse://ch.internal:9000/analytics?password=pw&username=etl",
		},
		{
			name:   "trino carries catalog and schema",
			conn:   contract.Connection{URL: "trino://etl@q.internal:8080/iceberg/analytics"},
			driver: "trino",
			want:   "http://etl@q.internal:8080?catalog=iceberg&schema=analytics",
		},
		{
			name:   "trino over 443 speaks https",
			conn:   contract.Connection{URL: "trino://etl@q.internal:443/iceberg/analytics"},
			driver: "trino",
			want:   "https://etl@q.internal:443?catalog=iceberg&schema=analytics",
		},
		{
			name: "sqlserver native query parameters",
			conn: contract.Connection{
				URL:        "sqlserver://warehouse.internal?database=synapse",
				Properties: props(map[string]string{"user": "etl", "password": "pw"}),
			},
			driver: "sqlserver",
			want:   "sqlserver://etl:pw@warehouse.internal?database=synapse",
		},
		{
			name: "oracle service name, credentials from properties",
			conn: contract.Connection{
				URL:        "oracle://db.internal:1521/FREEPDB1",
				Properties: props(map[string]string{"user": "etl", "password": "pw"}),
			},
			driver: "oracle",
			want:   "oracle://etl:pw@db.internal:1521/FREEPDB1",
		},
		{
			name:   "oracle with credentials in the URL",
			conn:   contract.Connection{URL: "oracle://etl:pw@db.internal:1521/ORCL?TIMEOUT=30"},
			driver: "oracle",
			want:   "oracle://etl:pw@db.internal:1521/ORCL?TIMEOUT=30",
		},
		{
			name:   "oracle thin JDBC spelling",
			conn:   contract.Connection{URL: "jdbc:oracle:thin:@//db.internal:1521/FREEPDB1", Properties: props(map[string]string{"user": "etl", "password": "pw"})},
			driver: "oracle",
			want:   "oracle://etl:pw@db.internal:1521/FREEPDB1",
		},
		{
			name:   "oracle thin JDBC without the slashes",
			conn:   contract.Connection{URL: "jdbc:oracle:thin:@db.internal:1521/FREEPDB1", Properties: props(map[string]string{"user": "etl", "password": "pw"})},
			driver: "oracle",
			want:   "oracle://etl:pw@db.internal:1521/FREEPDB1",
		},
		{
			// A common user's name starts C## and the # would begin a URL
			// fragment if it were not escaped on the way out.
			name:   "oracle common user",
			conn:   contract.Connection{URL: "oracle://db.internal:1521/FREE", Properties: props(map[string]string{"user": "C##LOGMINER", "password": "p@ss:w/rd"})},
			driver: "oracle",
			want:   "oracle://C%23%23LOGMINER:p%40ss%3Aw%2Frd@db.internal:1521/FREE?server+location=UTC",
		},
		{
			name: "snowflake account host with path and warehouse",
			conn: contract.Connection{
				URL:        "snowflake://acct.snowflakecomputing.com/finance/public?warehouse=ETL",
				Properties: props(map[string]string{"user": "etl", "password": "pw"}),
			},
			driver: "snowflake",
			want:   "etl:pw@acct.snowflakecomputing.com/finance/public?",
		},
		{
			name: "databricks with token and httpPath",
			conn: contract.Connection{
				URL:        "databricks://dbc-abc.cloud.databricks.com:443?httpPath=/sql/1.0/warehouses/abc123",
				Properties: props(map[string]string{"token": "dapipat"}),
			},
			driver: "databricks",
			want:   "token:dapipat@dbc-abc.cloud.databricks.com:443?httpPath=%2Fsql%2F1.0%2Fwarehouses%2Fabc123",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if c.conn.Properties == nil {
				c.conn.Properties = props(map[string]string{})
			}
			gotDriver, gotTarget, err := dsn(c.conn)
			if err != nil {
				t.Fatal(err)
			}
			if gotDriver != c.driver {
				t.Errorf("driver = %q, want %q", gotDriver, c.driver)
			}
			switch {
			case strings.HasPrefix(c.want, gotTarget) || strings.HasPrefix(gotTarget, c.want):
				// Some drivers tolerate trailing defaults; the prefix is the pin.
			default:
				t.Errorf("dsn = %q, want %q", gotTarget, c.want)
			}
		})
	}
}

// Documents written for the other engine carry the jdbc: prefix; stripping it
// leaves the native scheme and everything routes as before.
func TestJDBCPrefixStripsAndRoutesNatively(t *testing.T) {
	driver, target, err := dsn(contract.Connection{
		URL: "jdbc:postgresql://db.internal:5432/finance",
		Properties: props(map[string]string{
			"user":     "u",
			"password": "p",
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	if driver != "pgx" || !strings.HasPrefix(target, "postgres://u:p@db.internal:5432/finance") {
		t.Errorf("got %s / %s", driver, target)
	}
}

// SQL Server and Databricks JDBC spellings put semicolon parameters on the
// authority; they normalise into the query string the native drivers read.
func TestSemicolonParametersNormaliseIntoTheQuery(t *testing.T) {
	driver, _, err := dsn(contract.Connection{
		URL: "jdbc:sqlserver://warehouse.internal:1433;databaseName=synapse;UID=etl;PWD=pw",
	})
	if err != nil {
		t.Fatal(err)
	}
	if driver != "sqlserver" {
		t.Errorf("driver = %q, want sqlserver", driver)
	}

	driver, target, err := dsn(contract.Connection{
		URL: "jdbc:databricks://dbc.example.com:443;httpPath=/sql/1.0/warehouses/x;PWD=tok",
	})
	if err != nil {
		t.Fatal(err)
	}
	if driver != "databricks" || !strings.Contains(target, "token:tok@") ||
		!strings.Contains(target, "httpPath=%2Fsql%2F1.0%2Fwarehouses%2Fx") {
		t.Errorf("databricks via semicolons: %s / %s", driver, target)
	}
}

func TestAnUnknownSchemeNamesWhatIsSupported(t *testing.T) {
	_, _, err := dsn(contract.Connection{URL: "informix://db.internal:9088/SAMPLE"})
	if err == nil || !strings.Contains(err.Error(), "CONNECTION_UNAVAILABLE") {
		t.Fatalf("an unsupported dialect must be refused before a row is read: %v", err)
	}
	for _, dialect := range []string{"clickhouse", "snowflake", "databricks", "trino", "oracle"} {
		if !strings.Contains(err.Error(), dialect) {
			t.Errorf("error should name supported dialects, missing %q: %v", dialect, err)
		}
	}
}

// A Databricks connection without an httpPath has nowhere to run a statement;
// refusing beats a connection that opens and does nothing.
func TestDatabricksWithoutHTTPPathIsRefused(t *testing.T) {
	_, _, err := dsn(contract.Connection{URL: "databricks://dbc.example.com"})
	if err == nil || !strings.Contains(err.Error(), "httpPath") {
		t.Fatalf("expected a refusal naming httpPath, got %v", err)
	}
}

// A MySQL password is not URL-encoded in that driver's DSN, and @ : / are all
// legal in one. Hand-building the string put the password's own @ where the
// driver looks for the host separator, so a correct credential failed as an
// unreachable address. The driver's formatter is the only thing that knows
// its own escaping rules.
func TestMySQLPasswordWithSeparatorsSurvives(t *testing.T) {
	conn := contract.Connection{
		URL:        "mysql://db.internal:3306/finance",
		Properties: props(map[string]string{"user": "etl", "password": "p@ss:w/rd"}),
	}
	gotDriver, gotDSN, err := dsn(conn)
	if err != nil {
		t.Fatal(err)
	}
	if gotDriver != "mysql" {
		t.Fatalf("driver = %q", gotDriver)
	}
	cfg, err := mysqldriver.ParseDSN(gotDSN)
	if err != nil {
		t.Fatalf("the driver cannot parse the DSN we built for it: %v (%q)", err, gotDSN)
	}
	if cfg.Passwd != "p@ss:w/rd" {
		t.Errorf("password round-tripped as %q", cfg.Passwd)
	}
	if cfg.Addr != "db.internal:3306" || cfg.DBName != "finance" || cfg.User != "etl" {
		t.Errorf("addr/db/user = %q/%q/%q", cfg.Addr, cfg.DBName, cfg.User)
	}
}

// pgx reads a URI as libpq does, where + in a query value is a plus. The DSN
// built here must say a space as %20, or options=-c statement_timeout=0
// reaches the server as "-c+statement_timeout=0"; and a password holding the
// URI's own separators has to come back whole.
func TestPostgresDSNSurvivesPgxParsing(t *testing.T) {
	conn := contract.Connection{
		URL:        "jdbc:postgresql://db.internal:5432/finance?application_name=nightly%20load&options=-c%20statement_timeout%3D0&tag=a%2Bb",
		Properties: props(map[string]string{"user": "etl", "password": "p@ss w+rd/x:y"}),
	}
	driver, target, err := dsn(conn)
	if err != nil || driver != "pgx" {
		t.Fatalf("driver %q, err %v", driver, err)
	}
	cfg, err := pgx.ParseConfig(target)
	if err != nil {
		t.Fatalf("pgx cannot parse the DSN we built for it: %v", err)
	}
	if cfg.User != "etl" || cfg.Password != "p@ss w+rd/x:y" || cfg.Host != "db.internal" || cfg.Database != "finance" {
		t.Errorf("user/password ok/host/db = %q/%v/%q/%q", cfg.User, cfg.Password == "p@ss w+rd/x:y", cfg.Host, cfg.Database)
	}
	for k, want := range map[string]string{
		"application_name": "nightly load",
		"options":          "-c statement_timeout=0",
		"tag":              "a+b",
	} {
		if got := cfg.RuntimeParams[k]; got != want {
			t.Errorf("%s = %q, want %q", k, got, want)
		}
	}
}

func TestOracleConnectionsNeedAHostAndAServiceName(t *testing.T) {
	for _, url := range []string{"oracle://db.internal:1521", "oracle://db.internal:1521/", "oracle:///FREE"} {
		_, _, err := dsn(contract.Connection{URL: url})
		if err == nil || !strings.Contains(err.Error(), "CONNECTION_UNAVAILABLE") || !strings.Contains(err.Error(), "service name") {
			t.Errorf("%s: %v", url, err)
		}
	}
}

func TestOracleDSNRoundTripsTheCommonUser(t *testing.T) {
	got, err := OracleDSN(contract.Connection{URL: "oracle://db.internal:1521/FREE", Properties: props(map[string]string{"user": "C##LOGMINER", "password": "pw"})})
	if err != nil {
		t.Fatal(err)
	}
	if got != "oracle://C%23%23LOGMINER:pw@db.internal:1521/FREE?server+location=UTC" {
		t.Errorf("dsn = %s", got)
	}
	if _, err := OracleDSN(contract.Connection{URL: "postgres://u:p@h/db"}); err == nil {
		t.Error("a postgres URL is not an oracle connection")
	}
}

// The Trino driver reads its user and password from the URL's userinfo and
// nowhere else. The DSN this engine built put the user in ?user=, which the
// driver ignores, so every statement was refused with 401 — and the prefix
// comparison above passed it, because "http://host" is a prefix of anything.
// These are pinned exactly.
func TestTrinoDSNsAreExact(t *testing.T) {
	cases := []struct {
		name string
		conn contract.Connection
		want string
	}{
		{"user in the URL, catalog and schema in the path",
			contract.Connection{URL: "trino://etl@q:8080/tpch/sf1"},
			"http://etl@q:8080?catalog=tpch&schema=sf1"},
		{"user in the properties, jdbc prefix",
			contract.Connection{URL: "jdbc:trino://q:8080/memory/default", Properties: map[string]string{"user": "etl"}},
			"http://etl@q:8080?catalog=memory&schema=default"},
		{"the JDBC driver's query parameters",
			contract.Connection{URL: "jdbc:trino://q:8443/memory?user=etl&password=p%40ss&SSL=true"},
			"https://etl:p%40ss@q:8443?catalog=memory"},
		{"a query parameter overrides the path",
			contract.Connection{URL: "trino://etl@q:8080/a/b?schema=c"},
			"http://etl@q:8080?catalog=a&schema=c"},
		{"a password over https, other properties as driver parameters",
			contract.Connection{URL: "trino://q:8443/hive", Properties: map[string]string{
				"user": "etl", "password": "pw", "ssl": "true", "source": "artio"}},
			"https://etl:pw@q:8443?catalog=hive&source=artio"},
	}
	for _, c := range cases {
		driver, got, err := dsn(c.conn)
		if err != nil || driver != "trino" || got != c.want {
			t.Errorf("%s: %s %q %v, want %q", c.name, driver, got, err, c.want)
		}
	}
	for _, refused := range []struct {
		conn contract.Connection
		want string
	}{
		{contract.Connection{URL: "trino://q:8080/tpch"}, "needs a user"},
		{contract.Connection{URL: "trino://etl:pw@q:8080/tpch"}, "only over https"},
	} {
		if _, _, err := dsn(refused.conn); err == nil || !strings.Contains(err.Error(), refused.want) {
			t.Errorf("%s: %v, want a refusal saying %q", refused.conn.URL, err, refused.want)
		} else if strings.Contains(err.Error(), "pw") {
			t.Errorf("the refusal carries the password: %v", err)
		}
	}
}
