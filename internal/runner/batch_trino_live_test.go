package runner

// Live Trino batch-read tests. They skip unless ARTIO_LIVE_TRINO_URL names a
// Trino coordinator with the built-in tpch catalog and a memory catalog:
//
//	printf 'connector.name=memory\n' > memory.properties
//	docker create --name artio-live-trino -p 127.0.0.1:28090:8080 trinodb/trino:latest
//	docker cp memory.properties artio-live-trino:/etc/trino/catalog/memory.properties
//	docker start artio-live-trino
//	ARTIO_LIVE_TRINO_URL='trino://artio@127.0.0.1:28090/memory/default' \
//	    go test ./internal/runner -run LiveTrino -v
//
// (docker cp rather than a bind mount: Colima shares the home directory, not
// /tmp, and a mount from elsewhere silently becomes an empty directory.)
//
// The password tests need the coordinator to serve https with the file
// password authenticator — http-server.https.enabled, a keystore PEM,
// http-server.authentication.type=PASSWORD, allow-insecure-over-http=true so
// the plain port keeps serving the other tests, and an htpasswd -B file — and
// two more variables: ARTIO_LIVE_TRINO_TLS_URL, the https coordinator as
// trino://user:password@127.0.0.1:28443/memory/default, and
// ARTIO_LIVE_TRINO_CERT, the PEM certificate it presents.
//
// ARTIO_LIVE_TRINO_TPCH names the tpch table the large read takes (orders, the
// default, at 1.5M rows; lineitem at 6M), from tpch.sf1.
//
// Every test reads through a document run as `artio-etl run` runs one, into
// an Iceberg table under t.TempDir(), and compares the target with what Trino
// says. Run it in more than one TZ: the driver parses zone-less values in the
// process's local zone, which is what the engine corrects for.

import (
	"database/sql"
	"fmt"
	"hash/crc32"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	_ "github.com/trinodb/trino-go-client/trino"

	"github.com/xogtatech/artio-etl/internal/contract"
)

type trLive struct {
	url   string
	db    *sql.DB
	conns *contract.Connections
}

func newTrLive(t *testing.T) *trLive {
	t.Helper()
	raw := os.Getenv("ARTIO_LIVE_TRINO_URL")
	if raw == "" {
		t.Skip("ARTIO_LIVE_TRINO_URL is not set")
	}
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	// The administrative connection is the driver's own, written by hand, so
	// the setup does not depend on the engine's DSN being right.
	db, err := sql.Open("trino", fmt.Sprintf("http://%s@%s?catalog=memory&schema=default", u.User.Username(), u.Host))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return &trLive{url: raw, db: db,
		conns: &contract.Connections{Connections: map[string]contract.Connection{"src": {URL: raw}}}}
}

func (c *trLive) exec(t *testing.T, q string) {
	t.Helper()
	rows, err := c.db.Query(q) // the driver runs DDL and DML as queries
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	for rows.Next() {
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	rows.Close()
}

func (c *trLive) table(t *testing.T, name, ddl string) {
	t.Helper()
	c.exec(t, "DROP TABLE IF EXISTS "+name)
	c.exec(t, ddl)
	t.Cleanup(func() { c.exec(t, "DROP TABLE IF EXISTS "+name) })
}

// The canonical renderings liveCanon expects, in Trino SQL.
const (
	trCanon      = "CAST(%s AS varchar)"
	trCanonFloat = "CAST(from_big_endian_64(to_ieee754_64(CAST(%s AS double))) AS varchar)"
	// A zone-less timestamp is a wall clock the engine reads as UTC; one
	// finer than microseconds is truncated to them, as Spark's JDBC read
	// truncates a java.sql.Timestamp's nanoseconds.
	trCanonTime   = "substr(CAST(CAST(%s AS timestamp(9)) AS varchar), 1, 26)"
	trCanonTimeTZ = "substr(CAST(CAST(%s AT TIME ZONE 'UTC' AS timestamp(9)) AS varchar), 1, 26)"
)

var trTypeCols = []liveCol{
	{"id", "bigint", "bigint", trCanon},
	{"i8", "tinyint", "smallint", trCanon},
	{"i16", "smallint", "smallint", trCanon},
	{"i32", "integer", "int", trCanon},
	{"i64", "bigint", "bigint", trCanon},
	{"d10", "decimal(10,2)", "decimal(10,2)", trCanon},
	{"d18", "decimal(18,4)", "decimal(18,4)", trCanon},
	{"d38s", "decimal(38,10)", "string", trCanon},
	{"d38", "decimal(38,10)", "decimal(38,10)", trCanon},
	{"f32", "real", "float", trCanonFloat},
	{"f64", "double", "double", trCanonFloat},
	{"s", "varchar", "string", ""},
	{"vc", "varchar(10)", "string", ""},
	{"ch", "char(4)", "string", ""}, // padded to its length, as Trino holds it
	{"dt", "date", "date", trCanon},
	{"ts0", "timestamp(0)", "timestamp", trCanonTime},
	{"ts3", "timestamp(3)", "timestamp", trCanonTime},
	{"ts6", "timestamp(6)", "timestamp", trCanonTime},
	{"ts9", "timestamp(9)", "timestamp", trCanonTime},
	{"tz3", "timestamp(3) with time zone", "timestamp", trCanonTimeTZ},
	{"tz6", "timestamp(6) with time zone", "timestamp", trCanonTimeTZ},
	{"b", "boolean", "boolean", trCanon},
	{"u", "uuid", "string", trCanon},
	{"tm", "time(3)", "string", trCanon},
	{"j", "json", "string", "json_format(%s)"},
}

// Every scalar type the engine's contract names, read from the Trino types
// that map onto it, cell for cell; the third row is all nulls.
func TestLiveTrinoTypes(t *testing.T) {
	c := newTrLive(t)
	defs := make([]string, len(trTypeCols))
	for i, col := range trTypeCols {
		defs[i] = col.name + " " + col.server
	}
	c.table(t, "live_types", "CREATE TABLE live_types ("+strings.Join(defs, ", ")+")")
	c.exec(t, `INSERT INTO live_types VALUES
	(1, TINYINT '-128', SMALLINT '-32768', -2147483648, -9223372036854775808,
	 DECIMAL '12345678.90', DECIMAL '12345678901234.5678', DECIMAL '1234567890123456789012345678.0123456789',
	 DECIMAL '-9999999999999999999999999999.9999999999',
	 REAL '0.1', DOUBLE '3.141592653589793', 'héllo, wörld', 'xy', 'ab',
	 DATE '1900-01-01', TIMESTAMP '2026-03-01 12:00:00', TIMESTAMP '2026-03-01 12:00:00.999',
	 TIMESTAMP '2026-03-01 12:00:00.123456', TIMESTAMP '2026-03-01 12:00:00.123456789',
	 TIMESTAMP '2026-03-01 12:00:00.123 Asia/Kolkata', TIMESTAMP '2026-03-01 12:00:00.123456 America/New_York',
	 true, UUID '123e4567-e89b-12d3-a456-426614174000', TIME '12:34:56.789', JSON '{"a":[1,2]}'),
	(2, TINYINT '127', SMALLINT '32767', 2147483647, 9223372036854775807,
	 DECIMAL '-0.01', DECIMAL '-99999999999999.9999', DECIMAL '-0.0000000001', DECIMAL '0.0000000001',
	 REAL '-3.4028235E38', DOUBLE '-1E300', '', '', 'abcd',
	 DATE '2299-12-31', TIMESTAMP '1969-12-31 23:59:59', TIMESTAMP '1900-01-01 00:00:00.001',
	 TIMESTAMP '2026-11-01 01:30:00.000001', TIMESTAMP '1970-01-01 00:00:00.000000999',
	 TIMESTAMP '1970-01-01 00:00:00.000 UTC', TIMESTAMP '2026-11-01 01:30:00.5 America/New_York',
	 false, UUID '00000000-0000-0000-0000-000000000000', TIME '00:00:00.000', JSON 'null'),
	(3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
	 NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)`)

	cats := liveLake(t)
	declared := liveDeclared(trTypeCols)
	res := liveRun(t, liveDoc("tr_types", "live_types", "live.tr_types", declared, nil, 0), c.conns, cats)
	got := liveLakeRead(t, cats, "live.tr_types", declared)
	n := liveCompare(t, c.db, liveCanonQuery(trTypeCols, "live_types"), trTypeCols, got)
	if n != 3 || got.NumRows() != 3 {
		t.Fatalf("compared %d rows, target has %d, want 3", n, got.NumRows())
	}
	t.Logf("%d columns x %d rows equal (TZ=%s); rows read %v", len(trTypeCols), n, time.Local, res.RowsRead)
}

// Arrays, maps and rows are refused declared as such and land as JSON text
// declared string. (Every Trino decimal, up to 38 digits, is carried: see
// d38 in TestLiveTrinoTypes.)
func TestLiveTrinoTypesThatAreRefusedOrText(t *testing.T) {
	c := newTrLive(t)
	c.table(t, "live_nested", "CREATE TABLE live_nested (id bigint, arr array(integer), m map(varchar, integer), r row(x integer, y varchar))")
	c.exec(t, "INSERT INTO live_nested VALUES (1, ARRAY[1, 2], MAP(ARRAY['k'], ARRAY[1]), CAST(ROW(1, 'a') AS row(x integer, y varchar)))")
	cats := liveLake(t)
	for _, col := range []contract.Column{
		{Name: "arr", Type: "array<int>", Keep: true},
		{Name: "m", Type: "map<string,int>", Keep: true},
		{Name: "r", Type: "struct<x int, y string>", Keep: true},
	} {
		cols := []contract.Column{{Name: "id", Type: "bigint", Keep: true}, col}
		msg := liveRunErr(t, liveDoc("tr_refused", "live_nested", "live.tr_refused_"+col.Name, cols, nil, 0), c.conns, cats)
		t.Logf("%s %s: %s", col.Name, col.Type, msg)
		if !strings.Contains(msg, col.Type) {
			t.Errorf("%s %s: %s; want a refusal naming the type", col.Name, col.Type, msg)
		}
	}
	cols := []contract.Column{{Name: "id", Type: "bigint", Keep: true}, {Name: "arr", Type: "string", Keep: true},
		{Name: "m", Type: "string", Keep: true}, {Name: "r", Type: "string", Keep: true}}
	liveRun(t, liveDoc("tr_nested_text", "live_nested", "live.tr_nested_text", cols, nil, 0), c.conns, cats)
	got := liveLakeRead(t, cats, "live.tr_nested_text", cols)
	if a, m, r := got.At(0, 1).S, got.At(0, 2).S, got.At(0, 3).S; a != "[1,2]" || m != `{"k":1}` || r != `[1,"a"]` {
		t.Errorf("array, map and row declared string landed as %q, %q and %q", a, m, r)
	}
}

// trLastQuery is the newest finished query Trino ran whose text carries marker.
func (c *trLive) lastQuery(t *testing.T, marker string) string {
	t.Helper()
	var q string
	// nosemgrep: go.lang.security.audit.database.string-formatted-query.string-formatted-query -- test code
	err := c.db.QueryRow(`SELECT query FROM system.runtime.queries
		WHERE state = 'FINISHED' AND query LIKE '%` + strings.ReplaceAll(marker, "'", "''") + `%' AND query NOT LIKE '%system.runtime%'
		ORDER BY created DESC LIMIT 1`).Scan(&q)
	if err != nil {
		t.Fatalf("system.runtime.queries: %v", err)
	}
	return q
}

// Filters and the limit reach the coordinator, and the rows are the right ones.
func TestLiveTrinoPushdown(t *testing.T) {
	c := newTrLive(t)
	c.table(t, "live_push", "CREATE TABLE live_push AS SELECT orderkey AS id, orderpriority AS grp, CAST(totalprice AS decimal(12,2)) AS amount FROM tpch.tiny.orders")
	cols := []contract.Column{{Name: "id", Type: "bigint", Keep: true}, {Name: "grp", Type: "string", Keep: true}, {Name: "amount", Type: "decimal(12,2)", Keep: true}}
	lcols := []liveCol{{"id", "bigint", "bigint", trCanon}, {"grp", "varchar", "string", ""}, {"amount", "decimal(12,2)", "decimal(12,2)", trCanon}}

	cats := liveLake(t)
	filters := []string{"id >= 20000 AND id < 40000", "grp = '1-URGENT'", "amount > 150000"}
	res := liveRun(t, liveDoc("tr_push", "live_push", "live.tr_push", cols, filters, 0), c.conns, cats)
	q := c.lastQuery(t, "FROM live_push WHERE")
	t.Logf("coordinator saw: %s; engine rows read %v", q, res.RowsRead)
	for _, want := range []string{"id >= 20000", "grp = '1-URGENT'", "amount > 150000"} {
		if !strings.Contains(q, want) {
			t.Errorf("the coordinator's query does not carry %q", want)
		}
	}
	got := liveLakeRead(t, cats, "live.tr_push", cols)
	n := liveCompare(t, c.db, "SELECT CAST(id AS varchar), grp, CAST(amount AS varchar) FROM live_push WHERE id >= 20000 AND id < 40000 AND grp = '1-URGENT' AND amount > 150000 ORDER BY id", lcols, got)
	if n == 0 || int64(n) != res.RowsRead["df_src"] {
		t.Errorf("compared %d rows, the source delivered %d", n, res.RowsRead["df_src"])
	}

	liveRun(t, liveDoc("tr_limit", "live_push", "live.tr_limit", cols, []string{"grp = '5-LOW'"}, 37), c.conns, cats)
	q = c.lastQuery(t, "FROM live_push WHERE grp = '5-LOW'")
	t.Logf("coordinator saw: %s", q)
	if !strings.HasSuffix(strings.TrimSpace(q), "LIMIT 37") {
		t.Errorf("limit 37: the coordinator ran %q", q)
	}
	got = liveLakeRead(t, cats, "live.tr_limit", cols)
	if got.NumRows() != 37 {
		t.Errorf("target has %d rows, want 37", got.NumRows())
	}
	for r := 0; r < got.NumRows(); r++ {
		if g := got.At(r, got.Index("grp")).S; g != "5-LOW" {
			t.Errorf("limited read row %d has grp %q", r, g)
		}
	}
}

// The connection spellings: the user in the URL or the properties, the
// catalog and schema in the path or the query, a jdbc: prefix, the JDBC
// driver's ?user= — and a three-part table name reaching another catalog.
func TestLiveTrinoURLForms(t *testing.T) {
	c := newTrLive(t)
	c.table(t, "live_forms", "CREATE TABLE live_forms AS SELECT * FROM UNNEST(sequence(1, 10)) AS t(id)")
	u, _ := url.Parse(c.url)
	user, host := u.User.Username(), u.Host
	forms := map[string]contract.Connection{
		"userinfo, path":       {URL: c.url},
		"properties, path":     {URL: "trino://" + host + "/memory/default", Properties: map[string]string{"user": user}},
		"jdbc, properties":     {URL: "jdbc:trino://" + host + "/memory/default", Properties: map[string]string{"user": user}},
		"jdbc ?user=":          {URL: "jdbc:trino://" + host + "/memory/default?user=" + user},
		"query catalog/schema": {URL: "trino://" + user + "@" + host + "?catalog=memory&schema=default"},
		"presto scheme":        {URL: "presto://" + user + "@" + host + "/memory/default"},
	}
	cols := []contract.Column{{Name: "id", Type: "bigint", Keep: true}}
	for name, conn := range forms {
		cats := liveLake(t)
		conns := &contract.Connections{Connections: map[string]contract.Connection{"src": conn}}
		liveRun(t, liveDoc("tr_forms", "live_forms", "live.tr_forms", cols, nil, 0), conns, cats)
		if n := liveLakeRead(t, cats, "live.tr_forms", cols).NumRows(); n != 10 {
			t.Errorf("%s: %d rows, want 10", name, n)
		}
	}
	cats := liveLake(t)
	liveRun(t, liveDoc("tr_3part", "tpch.tiny.nation", "live.tr_nation",
		[]contract.Column{{Name: "nationkey", Type: "bigint", Keep: true}, {Name: "name", Type: "string", Keep: true}}, nil, 0), c.conns, cats)
	if n := liveLakeRead(t, cats, "live.tr_nation", []contract.Column{{Name: "nationkey", Type: "bigint"}}).NumRows(); n != 25 {
		t.Errorf("tpch.tiny.nation: %d rows, want 25", n)
	}
}

// A password over https, in the URL or the properties, with the server's
// certificate as one of the driver's own parameters; a wrong one is refused
// as an authentication failure.
func TestLiveTrinoPasswordOverHTTPS(t *testing.T) {
	c := newTrLive(t)
	raw, cert := os.Getenv("ARTIO_LIVE_TRINO_TLS_URL"), os.Getenv("ARTIO_LIVE_TRINO_CERT")
	if raw == "" || cert == "" {
		t.Skip("ARTIO_LIVE_TRINO_TLS_URL and ARTIO_LIVE_TRINO_CERT are not set")
	}
	c.table(t, "live_tls", "CREATE TABLE live_tls AS SELECT * FROM UNNEST(sequence(1, 5)) AS t(id)")
	u, _ := url.Parse(raw)
	pass, _ := u.User.Password()
	bare := "trino://" + u.Host + u.Path
	cols := []contract.Column{{Name: "id", Type: "bigint", Keep: true}}
	for name, conn := range map[string]contract.Connection{
		"userinfo":   {URL: raw, Properties: map[string]string{"ssl": "true", "SSLCertPath": cert}},
		"properties": {URL: "jdbc:" + bare, Properties: map[string]string{"user": u.User.Username(), "password": pass, "ssl": "true", "SSLCertPath": cert}},
		"jdbc query": {URL: "jdbc:" + bare + "?user=" + u.User.Username() + "&password=" + url.QueryEscape(pass) + "&SSL=true", Properties: map[string]string{"SSLCertPath": cert}},
	} {
		cats := liveLake(t)
		conns := &contract.Connections{Connections: map[string]contract.Connection{"src": conn}}
		liveRun(t, liveDoc("tr_tls", "live_tls", "live.tr_tls", cols, nil, 0), conns, cats)
		if n := liveLakeRead(t, cats, "live.tr_tls", cols).NumRows(); n != 5 {
			t.Errorf("%s: %d rows, want 5", name, n)
		}
	}
	conns := &contract.Connections{Connections: map[string]contract.Connection{"src": {URL: bare,
		Properties: map[string]string{"user": u.User.Username(), "password": "not-the-password", "ssl": "true", "SSLCertPath": cert}}}}
	msg := liveRunErr(t, liveDoc("tr_tls_bad", "live_tls", "live.tr_tls_bad", cols, nil, 0), conns, liveLake(t))
	t.Logf("wrong password: %s", msg)
	if !strings.Contains(msg, "authentication failed") || strings.Contains(msg, "not-the-password") {
		t.Errorf("wrong password: %s; want an authentication failure that does not carry the password", msg)
	}
}

// A connection that cannot work says why before a statement is sent, and a
// table or column that is not there says which.
func TestLiveTrinoErrors(t *testing.T) {
	c := newTrLive(t)
	c.table(t, "live_err", "CREATE TABLE live_err (id bigint)")
	u, _ := url.Parse(c.url)
	cols := []contract.Column{{Name: "id", Type: "bigint", Keep: true}}
	cases := []struct {
		name, url, table string
		cols             []contract.Column
		want             []string
	}{
		{"no user", "trino://" + u.Host + "/memory/default", "live_err", cols, []string{"CONNECTION_UNAVAILABLE", "needs a user"}},
		{"password over http", "trino://" + u.User.Username() + ":secret@" + u.Host + "/memory/default", "live_err", cols, []string{"CONNECTION_UNAVAILABLE", "only over https"}},
		{"unknown table", c.url, "live_no_such_table", cols, []string{"READ_FAILED", "live_no_such_table", "does not exist"}},
		{"unknown catalog", c.url, "nocatalog.x.y", cols, []string{"READ_FAILED", "nocatalog.x.y", "does not exist"}},
		{"unknown column", c.url, "live_err", []contract.Column{{Name: "nope", Type: "bigint", Keep: true}}, []string{"READ_FAILED", "column"}},
	}
	for _, tc := range cases {
		conns := &contract.Connections{Connections: map[string]contract.Connection{"src": {URL: tc.url}}}
		msg := liveRunErr(t, liveDoc("tr_err", tc.table, "live.tr_err", tc.cols, nil, 0), conns, liveLake(t))
		t.Logf("%s: %s", tc.name, msg)
		for _, w := range tc.want {
			if !strings.Contains(msg, w) {
				t.Errorf("%s: %q does not say %q", tc.name, msg, w)
			}
		}
		if strings.Contains(msg, "secret") {
			t.Errorf("%s: the error carries the password", tc.name)
		}
	}
}

// A larger read from tpch.sf1, for correctness by checksum and a throughput
// figure.
func TestLiveTrinoLargeRead(t *testing.T) {
	c := newTrLive(t)
	which := os.Getenv("ARTIO_LIVE_TRINO_TPCH")
	if which == "" {
		which = "orders"
	}
	var cols []contract.Column
	var key, text, day, money string
	switch which {
	case "orders":
		key, text, day, money = "orderkey", "comment", "orderdate", "totalprice"
		cols = []contract.Column{
			{Name: "orderkey", Type: "bigint"}, {Name: "custkey", Type: "bigint"}, {Name: "orderstatus", Type: "string"},
			{Name: "totalprice", Type: "double"}, {Name: "orderdate", Type: "date"}, {Name: "orderpriority", Type: "string"},
			{Name: "clerk", Type: "string"}, {Name: "shippriority", Type: "int"}, {Name: "comment", Type: "string"},
		}
	case "lineitem":
		key, text, day, money = "orderkey", "comment", "shipdate", "extendedprice"
		cols = []contract.Column{
			{Name: "orderkey", Type: "bigint"}, {Name: "partkey", Type: "bigint"}, {Name: "suppkey", Type: "bigint"},
			{Name: "linenumber", Type: "int"}, {Name: "quantity", Type: "double"}, {Name: "extendedprice", Type: "double"},
			{Name: "discount", Type: "double"}, {Name: "tax", Type: "double"}, {Name: "returnflag", Type: "string"},
			{Name: "linestatus", Type: "string"}, {Name: "shipdate", Type: "date"}, {Name: "commitdate", Type: "date"},
			{Name: "receiptdate", Type: "date"}, {Name: "shipinstruct", Type: "string"}, {Name: "shipmode", Type: "string"},
			{Name: "comment", Type: "string"},
		}
	default:
		t.Fatalf("ARTIO_LIVE_TRINO_TPCH=%q: orders or lineitem", which)
	}
	for i := range cols {
		cols[i].Keep = true
	}
	table := "tpch.sf1." + which
	cats := liveLake(t)
	start := time.Now()
	res := liveRun(t, liveDoc("tr_big", table, "live.tr_big", cols, nil, 0), c.conns, cats)
	liveRate(t, "trino "+table+" -> iceberg", res.RowsRead["df_src"], time.Since(start))

	got := liveLakeRead(t, cats, "live.tr_big", cols)
	ki, ti, di, mi := got.Index(key), got.Index(text), got.Index(day), got.Index(money)
	var sumKey, sumDay int64
	var crc uint64
	var sumMoney float64
	for r := 0; r < got.NumRows(); r++ {
		sumKey += got.At(r, ki).I
		crc += uint64(crc32.ChecksumIEEE([]byte(got.At(r, ti).S)))
		sumDay += got.At(r, di).T.Unix() / 86400
		sumMoney += got.At(r, mi).F
	}
	var wN, wKey, wDay int64
	var wCRC uint64
	var wMoney float64
	// nosemgrep: go.lang.security.audit.database.string-formatted-query.string-formatted-query -- test code
	err := c.db.QueryRow(fmt.Sprintf(`SELECT count(*), sum(%[1]s), sum(crc32(to_utf8(%[2]s))),
		sum(date_diff('day', DATE '1970-01-01', %[3]s)), sum(%[4]s) FROM %[5]s`, key, text, day, money, table)).
		Scan(&wN, &wKey, &wCRC, &wDay, &wMoney)
	if err != nil {
		t.Fatal(err)
	}
	if int64(got.NumRows()) != wN || sumKey != wKey || crc != wCRC || sumDay != wDay {
		t.Errorf("target: %d rows, keys %d, crc %d, days %d; source: %d, %d, %d, %d",
			got.NumRows(), sumKey, crc, sumDay, wN, wKey, wCRC, wDay)
	}
	if d := sumMoney - wMoney; d > 1e-6*wMoney || d < -1e-6*wMoney {
		t.Errorf("%s sums differ: %f vs %f", money, sumMoney, wMoney)
	}
}
