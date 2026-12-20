package runner

// Live ClickHouse batch-read tests. They skip unless ARTIO_LIVE_CLICKHOUSE_URL
// names a database on a ClickHouse server, credentials in the URL:
//
//	docker run -d --name artio-live-clickhouse -p 127.0.0.1:29000:9000 \
//	    -e CLICKHOUSE_USER=artio -e 'CLICKHOUSE_PASSWORD=Artio_Ch#2026' -e CLICKHOUSE_DB=artio \
//	    --ulimit nofile=262144:262144 clickhouse/clickhouse-server:latest
//	ARTIO_LIVE_CLICKHOUSE_URL='clickhouse://artio:Artio_Ch%232026@127.0.0.1:29000/artio' \
//	    go test ./internal/runner -run LiveClickHouse -v
//
// Each test reads a table it creates through a document run as `artio-etl run`
// runs one, into an Iceberg table under t.TempDir(), and compares the target
// with what the server says. ARTIO_LIVE_ROWS sizes the large read (default
// 2,000,000).

import (
	"database/sql"
	"fmt"
	"hash/crc32"
	"net/url"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	_ "github.com/ClickHouse/clickhouse-go/v2"

	"github.com/xogtatech/artio-etl/internal/contract"
)

type chLive struct {
	url   string // as the document's connection carries it
	db    *sql.DB
	conns *contract.Connections
}

func newCHLive(t *testing.T) *chLive {
	t.Helper()
	raw := os.Getenv("ARTIO_LIVE_CLICKHOUSE_URL")
	if raw == "" {
		t.Skip("ARTIO_LIVE_CLICKHOUSE_URL is not set")
	}
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	pass, _ := u.User.Password()
	q := url.Values{"username": {u.User.Username()}, "password": {pass}}
	admin := (&url.URL{Scheme: "clickhouse", Host: u.Host, Path: u.Path, RawQuery: q.Encode()}).String()
	db, err := sql.Open("clickhouse", admin)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return &chLive{url: raw, db: db,
		conns: &contract.Connections{Connections: map[string]contract.Connection{"src": {URL: raw}}}}
}

func (c *chLive) exec(t *testing.T, q string) {
	t.Helper()
	if _, err := c.db.Exec(q); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

func (c *chLive) table(t *testing.T, name, ddl string) {
	t.Helper()
	c.exec(t, "DROP TABLE IF EXISTS "+name)
	c.exec(t, ddl)
	t.Cleanup(func() { _, _ = c.db.Exec("DROP TABLE IF EXISTS " + name) }) // nosemgrep: go.lang.security.audit.database.string-formatted-query.string-formatted-query -- test code
}

// The canonical renderings liveCanon expects, in ClickHouse SQL.
const (
	chCanonFloat = "toString(reinterpretAsInt64(toFloat64(%s)))"
	chCanonTime  = "formatDateTime(toDateTime64(%s, 6), '%Y-%m-%d %H:%i:%S.%f', 'UTC')"
)

// chNullable wraps a canonical expression so a null stays a null.
func chNullable(canon string) string {
	if canon == "" {
		canon = "toString(%s)"
	}
	return "if(isNull(%s), NULL, " + strings.ReplaceAll(canon, "%s", "assumeNotNull(%s)") + ")"
}

var chTypeCols = []liveCol{
	{"id", "Int64", "bigint", "toString(%s)"},
	{"i8", "Int8", "smallint", "toString(%s)"},
	{"i16", "Int16", "smallint", "toString(%s)"},
	{"i32", "Int32", "int", "toString(%s)"},
	{"u8", "UInt8", "int", "toString(%s)"},
	{"u16", "UInt16", "int", "toString(%s)"},
	{"u32", "UInt32", "bigint", "toString(%s)"},
	{"u64", "UInt64", "bigint", "toString(%s)"},
	{"u64s", "UInt64", "string", "toString(%s)"},
	{"d10", "Decimal(10,2)", "decimal(10,2)", "toString(%s)"},
	{"d18", "Decimal(18,4)", "decimal(18,4)", "toString(%s)"},
	{"d38s", "Decimal(38,10)", "string", "toString(%s)"},
	{"d38", "Decimal(38,10)", "decimal(38,10)", "toString(%s)"},
	{"f32", "Float32", "float", chCanonFloat},
	{"f64", "Float64", "double", chCanonFloat},
	{"s", "String", "string", ""},
	// Raw: a FixedString is its N bytes, zero-padded, and lands as them.
	// ClickHouse's own toString trims the padding; the engine does not.
	{"fs", "FixedString(4)", "string", ""},
	{"lc", "LowCardinality(String)", "string", "toString(%s)"},
	{"e", "Enum8('a' = 1, 'b' = 2)", "string", "toString(%s)"},
	{"dt", "Date", "date", "toString(%s)"},
	{"d32", "Date32", "date", "toString(%s)"},
	{"dtm", "DateTime('Asia/Kolkata')", "timestamp", chCanonTime},
	{"dtm64", "DateTime64(6, 'America/New_York')", "timestamp", chCanonTime},
	{"dtm64u", "DateTime64(3)", "timestamp", chCanonTime},
	{"b", "Bool", "boolean", "toString(%s)"},
	{"u", "UUID", "string", "toString(%s)"},
	{"ni", "Nullable(Int32)", "int", chNullable("")},
	{"ns", "Nullable(String)", "string", chNullable("")},
	{"nd", "Nullable(Decimal(12,3))", "decimal(12,3)", chNullable("")},
	{"nf", "Nullable(Float64)", "double", chNullable(chCanonFloat)},
	{"nb", "Nullable(Bool)", "boolean", chNullable("")},
	{"ndt", "Nullable(Date32)", "date", chNullable("")},
	{"nts", "Nullable(DateTime64(3, 'UTC'))", "timestamp", chNullable(chCanonTime)},
	{"nlc", "LowCardinality(Nullable(String))", "string", chNullable("")},
}

// Every scalar type the engine's contract names, read from the ClickHouse
// types that map onto it, cell for cell.
func TestLiveClickHouseTypes(t *testing.T) {
	c := newCHLive(t)
	defs := make([]string, len(chTypeCols))
	for i, col := range chTypeCols {
		defs[i] = col.name + " " + col.server
	}
	c.table(t, "live_types", "CREATE TABLE live_types ("+strings.Join(defs, ", ")+") ENGINE = MergeTree ORDER BY id")
	c.exec(t, `INSERT INTO live_types VALUES
	(1, -128, -32768, -2147483648, 255, 65535, 4294967295, 9223372036854775807, 18446744073709551615,
	 12345678.90, 12345678901234.5678, 1234567890123456789012345678.0123456789,
 -9999999999999999999999999999.9999999999,
	 1.5, 3.141592653589793, 'héllo, wörld', 'ab', 'x', 'a',
	 '1970-01-01', '1900-01-01', '2026-03-01 12:00:00', '2026-03-01 12:00:00.123456', '2026-03-01 12:00:00.999',
	 true, '123e4567-e89b-12d3-a456-426614174000',
	 7, 'n', 1.250, 0.1, true, '2299-12-31', '2026-03-01 00:00:00.001', 'lc')`)
	c.exec(t, `INSERT INTO live_types VALUES
	(2, 127, 32767, 2147483647, 0, 0, 0, 0, 0,
	 -0.01, -99999999999999.9999, -0.0000000001, 0.0000000001,
	 -3.4028235e38, -1e300, '', 'abcd', 'y', 'b',
	 '2149-06-06', '2299-12-31', '2106-02-07 06:28:15', '1900-01-01 00:00:00.000001', '1969-12-31 23:59:59.999',
	 false, '00000000-0000-0000-0000-000000000000',
	 -2147483648, '', -999999999.999, -0.0, false, '1900-01-01', '1970-01-01 00:00:00', '')`)
	c.exec(t, `INSERT INTO live_types (id) VALUES (3)`) // every Nullable column null, the rest defaults

	cats := liveLake(t)
	declared := liveDeclared(chTypeCols)
	res := liveRun(t, liveDoc("ch_types", "live_types", "live.ch_types", declared, nil, 0), c.conns, cats)
	got := liveLakeRead(t, cats, "live.ch_types", declared)
	n := liveCompare(t, c.db, liveCanonQuery(chTypeCols, "live_types"), chTypeCols, got)
	if n != 3 || got.NumRows() != 3 {
		t.Fatalf("compared %d rows, target has %d, want 3", n, got.NumRows())
	}
	t.Logf("%d columns x %d rows equal; rows read %v", len(chTypeCols), n, res.RowsRead)
}

// A value the declared type cannot hold is not wrapped or rounded into one it
// can: a UInt64 past the int64 range arrives as a null, which a quality gate
// can catch, and so does a Decimal256 value of more than the 38 digits the
// engine carries.
func TestLiveClickHouseValuesThatDoNotFit(t *testing.T) {
	c := newCHLive(t)
	c.table(t, "live_fit", `CREATE TABLE live_fit (id Int64, big UInt64, huge Int128, huges Int128, wider Decimal(50,10))
		ENGINE = MergeTree ORDER BY id`)
	c.exec(t, `INSERT INTO live_fit VALUES
		(1, 9223372036854775808, -170141183460469231731687303715884105728, -170141183460469231731687303715884105728,
		 -9999999999999999999999999999.9999999999),
		(2, 9223372036854775807, -9223372036854775808, 42, 10000000000000000000000000000.0000000000),
		(3, 0, 0, 0, 123456789012345678901234567890.0123456789)`)
	cats := liveLake(t)

	cols := []contract.Column{{Name: "id", Type: "bigint", Keep: true}, {Name: "big", Type: "bigint", Keep: true},
		{Name: "huge", Type: "bigint", Keep: true}, {Name: "huges", Type: "string", Keep: true}}
	liveRun(t, liveDoc("ch_fit", "live_fit", "live.ch_fit", cols, nil, 0), c.conns, cats)
	got := liveLakeRead(t, cats, "live.ch_fit", cols)
	if got.NumRows() != 3 {
		t.Fatalf("%d rows, want 3", got.NumRows())
	}
	for r := 0; r < got.NumRows(); r++ {
		id, big, huge, huges := got.At(r, got.Index("id")).I, got.At(r, got.Index("big")), got.At(r, got.Index("huge")), got.At(r, got.Index("huges"))
		switch id {
		case 1:
			if !big.Null || !huge.Null {
				t.Errorf("UInt64 2^63 and Int128 -2^127 declared bigint landed as %v, %v; want nulls", big, huge)
			}
			if huges.S != "-170141183460469231731687303715884105728" {
				t.Errorf("Int128 declared string landed as %q", huges.S)
			}
		case 2:
			if big.Null || big.I != 9223372036854775807 || huge.Null || huge.I != -9223372036854775808 || huges.S != "42" {
				t.Errorf("values at the int64 bounds landed as %v, %v, %q", big, huge, huges.S)
			}
		}
	}

	// Decimal(50,10) declared decimal(38,10): 38 digits land exactly; 39
	// (which still fits 128 bits) and 40 do not fit the declared type.
	wide := []contract.Column{{Name: "id", Type: "bigint", Keep: true}, {Name: "wider", Type: "decimal(38,10)", Keep: true}}
	liveRun(t, liveDoc("ch_wide", "live_fit", "live.ch_wide", wide, nil, 0), c.conns, cats)
	got = liveLakeRead(t, cats, "live.ch_wide", wide)
	if got.NumRows() != 3 {
		t.Fatalf("%d rows, want 3", got.NumRows())
	}
	for r := 0; r < got.NumRows(); r++ {
		id, v := got.At(r, got.Index("id")).I, got.At(r, got.Index("wider"))
		switch id {
		case 1:
			if c := liveCanon(v); c != "-9999999999999999999999999999.9999999999@10" {
				t.Errorf("a 38-digit Decimal(50,10) declared decimal(38,10) landed as %s", c)
			}
		case 2, 3:
			if !v.Null {
				t.Errorf("row %d: a value of more than 38 digits declared decimal(38,10) landed as %s; want a null", id, liveCanon(v))
			}
		}
	}
}

// Arrays and maps: the contract can declare them, and a JDBC read does not
// carry them. Declared, the read is refused naming the column rather than
// landing a Go rendering of the value as text.
func TestLiveClickHouseNestedTypesAreRefused(t *testing.T) {
	c := newCHLive(t)
	c.table(t, "live_nested", "CREATE TABLE live_nested (id Int64, arr Array(Int64), m Map(String, Int64)) ENGINE = MergeTree ORDER BY id")
	c.exec(t, "INSERT INTO live_nested VALUES (1, [1, 2], {'k': 1})")
	cats := liveLake(t)
	for _, col := range []contract.Column{{Name: "arr", Type: "array<bigint>", Keep: true}, {Name: "m", Type: "map<string,bigint>", Keep: true}} {
		cols := []contract.Column{{Name: "id", Type: "bigint", Keep: true}, col}
		msg := liveRunErr(t, liveDoc("ch_nested", "live_nested", "live.ch_nested_"+col.Name, cols, nil, 0), c.conns, cats)
		if !strings.Contains(msg, col.Name) || !strings.Contains(msg, col.Type) {
			t.Errorf("%s %s: %s; want a refusal naming the column and its type", col.Name, col.Type, msg)
		}
	}
	// Declared string, they land as JSON text.
	cols := []contract.Column{{Name: "id", Type: "bigint", Keep: true}, {Name: "arr", Type: "string", Keep: true}, {Name: "m", Type: "string", Keep: true}}
	liveRun(t, liveDoc("ch_nested_text", "live_nested", "live.ch_nested_text", cols, nil, 0), c.conns, cats)
	got := liveLakeRead(t, cats, "live.ch_nested_text", cols)
	if a, m := got.At(0, 1).S, got.At(0, 2).S; a != "[1,2]" || m != `{"k":1}` {
		t.Errorf("Array(Int64) and Map(String, Int64) declared string landed as %q and %q", a, m)
	}
}

// chLastQuery is the most recent finished SELECT that mentions marker, as
// system.query_log recorded it.
func (c *chLive) lastQuery(t *testing.T, marker string) (query string, readRows, resultRows int64) {
	t.Helper()
	c.exec(t, "SYSTEM FLUSH LOGS")
	// nosemgrep: go.lang.security.audit.database.string-formatted-query.string-formatted-query -- test code
	err := c.db.QueryRow(`SELECT query, read_rows, result_rows FROM system.query_log
		WHERE type = 'QueryFinish' AND query_kind = 'Select' AND query LIKE ? AND query NOT LIKE '%system.query_log%'
		ORDER BY event_time_microseconds DESC LIMIT 1`, "%"+marker+"%").Scan(&query, &readRows, &resultRows)
	if err != nil {
		t.Fatalf("query_log: %v", err)
	}
	return query, readRows, resultRows
}

// Filters and the limit reach the server, and the rows are the right ones.
func TestLiveClickHousePushdown(t *testing.T) {
	c := newCHLive(t)
	c.table(t, "live_push", "CREATE TABLE live_push (id Int64, grp String, amount Decimal(12,2)) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1024")
	c.exec(t, "INSERT INTO live_push SELECT number, concat('g', toString(number % 7)), toDecimal64(number / 100, 2) FROM numbers(200000)")
	cols := []contract.Column{{Name: "id", Type: "bigint", Keep: true}, {Name: "grp", Type: "string", Keep: true}, {Name: "amount", Type: "decimal(12,2)", Keep: true}}
	lcols := []liveCol{{"id", "Int64", "bigint", "toString(%s)"}, {"grp", "String", "string", ""}, {"amount", "Decimal(12,2)", "decimal(12,2)", "toString(%s)"}}

	cats := liveLake(t)
	filters := []string{"id >= 150000 AND id < 160000", "grp = 'g3'", "amount > 1550"}
	res := liveRun(t, liveDoc("ch_push", "live_push", "live.ch_push", cols, filters, 0), c.conns, cats)
	q, readRows, resultRows := c.lastQuery(t, "FROM live_push WHERE")
	t.Logf("server saw: %s (read_rows %d, result_rows %d); engine rows read %v", q, readRows, resultRows, res.RowsRead)
	for _, want := range []string{"id >= 150000", "grp = 'g3'", "amount > 1550"} {
		if !strings.Contains(q, want) {
			t.Errorf("the server's query does not carry %q", want)
		}
	}
	got := liveLakeRead(t, cats, "live.ch_push", cols)
	n := liveCompare(t, c.db, "SELECT toString(id), grp, toString(amount) FROM live_push WHERE id >= 150000 AND id < 160000 AND grp = 'g3' AND amount > 1550 ORDER BY id", lcols, got)
	if n == 0 || int64(n) != resultRows {
		t.Errorf("compared %d rows, the server returned %d", n, resultRows)
	}
	if readRows >= 200000 {
		t.Errorf("the server read %d rows of 200000: the key range was not used", readRows)
	}

	// The limit: pushed as LIMIT, and the target holds exactly that many.
	res = liveRun(t, liveDoc("ch_limit", "live_push", "live.ch_limit", cols, []string{"grp = 'g5'"}, 37), c.conns, cats)
	q, _, resultRows = c.lastQuery(t, "FROM live_push WHERE grp = 'g5'")
	t.Logf("server saw: %s (result_rows %d)", q, resultRows)
	if !strings.HasSuffix(strings.TrimSpace(q), "LIMIT 37") || resultRows != 37 {
		t.Errorf("limit 37: the server ran %q and returned %d rows", q, resultRows)
	}
	got = liveLakeRead(t, cats, "live.ch_limit", cols)
	if got.NumRows() != 37 {
		t.Errorf("target has %d rows, want 37", got.NumRows())
	}
	for r := 0; r < got.NumRows(); r++ {
		if g := got.At(r, got.Index("grp")).S; g != "g5" {
			t.Errorf("limited read row %d has grp %q", r, g)
		}
	}
}

// The connection spellings the README documents: credentials in the URL, in
// the properties, and a jdbc: prefix in front of either.
func TestLiveClickHouseURLForms(t *testing.T) {
	c := newCHLive(t)
	c.table(t, "live_forms", "CREATE TABLE live_forms (id Int64) ENGINE = MergeTree ORDER BY id")
	c.exec(t, "INSERT INTO live_forms SELECT number FROM numbers(10)")
	u, _ := url.Parse(c.url)
	pass, _ := u.User.Password()
	bare := (&url.URL{Scheme: u.Scheme, Host: u.Host, Path: u.Path}).String()
	props := map[string]string{"user": u.User.Username(), "password": pass}
	forms := map[string]contract.Connection{
		"userinfo":        {URL: c.url},
		"properties":      {URL: bare, Properties: props},
		"jdbc+userinfo":   {URL: "jdbc:" + c.url},
		"jdbc+properties": {URL: "jdbc:" + bare, Properties: props},
	}
	cols := []contract.Column{{Name: "id", Type: "bigint", Keep: true}}
	for name, conn := range forms {
		cats := liveLake(t)
		conns := &contract.Connections{Connections: map[string]contract.Connection{"src": conn}}
		liveRun(t, liveDoc("ch_forms", "live_forms", "live.ch_forms", cols, nil, 0), conns, cats)
		if n := liveLakeRead(t, cats, "live.ch_forms", cols).NumRows(); n != 10 {
			t.Errorf("%s: %d rows, want 10", name, n)
		}
	}
}

// A refused credential, a table that is not there and a column that is not
// there each say which, without the driver's text.
func TestLiveClickHouseErrors(t *testing.T) {
	c := newCHLive(t)
	c.table(t, "live_err", "CREATE TABLE live_err (id Int64) ENGINE = MergeTree ORDER BY id")
	u, _ := url.Parse(c.url)
	bad := *u
	bad.User = url.UserPassword(u.User.Username(), "not-the-password")
	cols := []contract.Column{{Name: "id", Type: "bigint", Keep: true}}
	cases := []struct {
		name, url, table string
		cols             []contract.Column
		want             []string
	}{
		{"bad password", bad.String(), "live_err", cols, []string{"CONNECTION_UNAVAILABLE", "authentication failed"}},
		{"unknown table", c.url, "live_no_such_table", cols, []string{"READ_FAILED", "live_no_such_table", "does not exist"}},
		{"unknown column", c.url, "live_err", []contract.Column{{Name: "nope", Type: "bigint", Keep: true}}, []string{"READ_FAILED", "column"}},
	}
	for _, tc := range cases {
		conns := &contract.Connections{Connections: map[string]contract.Connection{"src": {URL: tc.url}}}
		msg := liveRunErr(t, liveDoc("ch_err", tc.table, "live.ch_err", tc.cols, nil, 0), conns, liveLake(t))
		t.Logf("%s: %s", tc.name, msg)
		for _, w := range tc.want {
			if !strings.Contains(msg, w) {
				t.Errorf("%s: %q does not say %q", tc.name, msg, w)
			}
		}
		if strings.Contains(msg, "not-the-password") {
			t.Errorf("%s: the error carries the password", tc.name)
		}
	}
}

// A larger read, for correctness by checksum and for a throughput figure.
func TestLiveClickHouseLargeRead(t *testing.T) {
	c := newCHLive(t)
	n := 2_000_000
	if v, err := strconv.Atoi(os.Getenv("ARTIO_LIVE_ROWS")); err == nil && v > 0 {
		n = v
	}
	c.table(t, "live_big", `CREATE TABLE live_big (id Int64, name String, amount Decimal(18,2), score Float64, at DateTime64(6, 'UTC'), day Date)
		ENGINE = MergeTree ORDER BY id`)
	c.exec(t, fmt.Sprintf(`INSERT INTO live_big SELECT number, concat('customer-', toString(number)), toDecimal64(number %% 100000, 2) / 7,
		number / 3, toDateTime64('2020-01-01 00:00:00', 6, 'UTC') + toIntervalMicrosecond(number * 1000003), toDate('2000-01-01') + number %% 10000
		FROM numbers(%d)`, n))
	cols := []contract.Column{
		{Name: "id", Type: "bigint", Keep: true}, {Name: "name", Type: "string", Keep: true},
		{Name: "amount", Type: "decimal(18,2)", Keep: true}, {Name: "score", Type: "double", Keep: true},
		{Name: "at", Type: "timestamp", Keep: true}, {Name: "day", Type: "date", Keep: true},
	}
	cats := liveLake(t)
	start := time.Now()
	res := liveRun(t, liveDoc("ch_big", "live_big", "live.ch_big", cols, nil, 0), c.conns, cats)
	liveRate(t, "clickhouse -> iceberg", int64(n), time.Since(start))
	t.Logf("rows read %v, targets %+v", res.RowsRead, res.Targets)

	got := liveLakeRead(t, cats, "live.ch_big", cols)
	var sumID, sumAmount, sumDay, sumAt int64
	var sumScore float64
	var crc uint64
	for r := 0; r < got.NumRows(); r++ {
		sumID += got.At(r, 0).I
		crc += uint64(crc32.ChecksumIEEE([]byte(got.At(r, 1).S)))
		sumAmount += got.At(r, 2).I
		sumScore += got.At(r, 3).F
		sumAt += got.At(r, 4).T.UnixMicro() % 1_000_000_007
		sumDay += got.At(r, 5).T.Unix() / 86400
	}
	var wID, wAmount, wDay, wAt int64
	var wCRC uint64
	var wScore float64
	var wN int
	err := c.db.QueryRow(`SELECT count(), sum(id), sum(CRC32(name)), toInt64(sum(amount) * 100), sum(score),
		sum(toUnixTimestamp64Micro(at) % 1000000007), sum(toInt64(toUInt16(day))) FROM live_big`).
		Scan(&wN, &wID, &wCRC, &wAmount, &wScore, &wAt, &wDay)
	if err != nil {
		t.Fatal(err)
	}
	if got.NumRows() != wN || sumID != wID || crc != wCRC || sumAmount != wAmount || sumAt != wAt || sumDay != wDay {
		t.Errorf("target: %d rows, ids %d, crc %d, amount %d, at %d, day %d; source: %d, %d, %d, %d, %d, %d",
			got.NumRows(), sumID, crc, sumAmount, sumAt, sumDay, wN, wID, wCRC, wAmount, wAt, wDay)
	}
	if d := sumScore - wScore; d > 1e-6*wScore || d < -1e-6*wScore {
		t.Errorf("score sums differ: %g vs %g", sumScore, wScore)
	}
}
