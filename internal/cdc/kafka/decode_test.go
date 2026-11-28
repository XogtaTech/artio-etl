package kafka

import (
	"encoding/base64"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/frame"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

func testDecoder(t *testing.T, format string, declared map[string]string, mutate ...func(*options)) *decoder {
	t.Helper()
	opt := options{Topic: "dbserver1.inventory.customers", Format: format, OnBadRecord: "fail", OnNewColumn: "add"}
	for _, m := range mutate {
		m(&opt)
	}
	d, err := newDecoder(opt.Topic, opt, []string{"id"}, declared, quiet)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func skipBad(o *options)   { o.OnBadRecord = "skip" }
func ignoreNew(o *options) { o.OnNewColumn = "ignore" }

var customersTypes = map[string]string{
	"id": "bigint", "first_name": "string", "birth": "date", "created_ms": "timestamp",
	"created_us": "timestamp", "updated": "timestamp", "price": "decimal(10,2)",
	"vprice": "decimal(10,3)", "ratio": "double", "active": "boolean", "qty": "bigint",
}

// field is one column of a Debezium schema wrapper, as the Debezium docs write them.
func field(name, typ, logical, params string) string {
	s := fmt.Sprintf(`{"type":%q,"optional":true,"field":%q`, typ, name)
	if logical != "" {
		s += fmt.Sprintf(`,"name":%q,"version":1`, logical)
	}
	if params != "" {
		s += `,"parameters":` + params
	}
	return s + "}"
}

func wrapperSchema(cols ...string) string {
	img := func(name string) string {
		return `{"type":"struct","fields":[` + strings.Join(cols, ",") + `],"optional":true,"name":"dbserver1.inventory.customers.Value","field":"` + name + `"}`
	}
	return `{"type":"struct","fields":[` + img("before") + `,` + img("after") +
		`,{"type":"struct","fields":[{"type":"string","field":"version"}],"field":"source"},{"type":"string","field":"op"},{"type":"int64","field":"ts_ms"}],"optional":false,"name":"dbserver1.inventory.customers.Envelope"}`
}

var allCols = []string{
	field("id", "int64", "", ""),
	field("first_name", "string", "", ""),
	field("birth", "int32", ltDate, ""),
	field("created_ms", "int64", ltTimestamp, ""),
	field("created_us", "int64", ltMicroTimestamp, ""),
	field("updated", "string", ltZonedTimestamp, ""),
	field("price", "bytes", ltDecimal, `{"scale":"2","connect.decimal.precision":"10"}`),
	`{"type":"struct","optional":true,"name":"io.debezium.data.VariableScaleDecimal","version":1,"doc":"Variable scaled decimal","fields":[{"type":"int32","optional":false,"field":"scale"},{"type":"bytes","optional":false,"field":"value"}],"field":"vprice"}`,
	field("ratio", "float64", "", ""),
	field("active", "boolean", "", ""),
	field("qty", "int32", "", ""),
}

func rec(val, key string) record {
	r := record{partition: 2, offset: 41, time: time.UnixMilli(1_700_000_000_000)}
	if val != "" {
		r.val = []byte(val)
	}
	if key != "" {
		r.key = []byte(key)
	}
	return r
}

func mustDecode(t *testing.T, d *decoder, r record) cdc.Change {
	t.Helper()
	c, ok, err := d.decode(r)
	if err != nil || !ok {
		t.Fatalf("decode: ok=%v err=%v", ok, err)
	}
	return c
}

func get(t *testing.T, c cdc.Change, row []frame.Value, name string) frame.Value {
	t.Helper()
	i := c.Schema.FieldIndex(name)
	if i < 0 {
		t.Fatalf("no column %s", name)
	}
	return row[i]
}

// payload is a create event in the shape of the Debezium documentation's
// PostgreSQL example. 123.45 at scale 2 is the bytes 0x3039; the variable
// scale decimal 12.345 is scale 3 and the same unscaled value shifted.
const createPayload = `{"before":null,"after":{"id":1001,"first_name":"Sally","birth":17702,` +
	`"created_ms":1529501823000,"created_us":1529501823123456,"updated":"2018-06-20T13:37:03.123456Z",` +
	`"price":"MDk=","vprice":{"scale":3,"value":"MDk="},"ratio":0.25,"active":true,"qty":7},` +
	`"source":{"version":"2.5.0.Final","connector":"postgresql","name":"dbserver1","ts_ms":1529501823500,"snapshot":"false",` +
	`"db":"postgres","schema":"inventory","table":"customers","txId":555,"lsn":24023128},"op":"c","ts_ms":1529501824000}`

func TestDebeziumLogicalTypesWithSchemaWrapper(t *testing.T) {
	d := testDecoder(t, "debezium", customersTypes)
	val := `{"schema":` + wrapperSchema(allCols...) + `,"payload":` + createPayload + `}`
	c := mustDecode(t, d, rec(val, `{"schema":{"type":"struct","fields":[{"type":"int64","field":"id"}]},"payload":{"id":1001}}`))
	if c.Op != cdc.Insert {
		t.Fatalf("op %v", c.Op)
	}
	a := c.After
	wantDay := time.Date(2018, 6, 20, 0, 0, 0, 0, time.UTC)
	checks := []struct {
		col  string
		want string
	}{
		{"id", "1001"}, {"first_name", "Sally"}, {"price", "123.45"}, {"vprice", "12.345"},
		{"ratio", "0.25"}, {"active", "true"}, {"qty", "7"},
	}
	for _, ck := range checks {
		if got := get(t, c, a, ck.col).String(); got != ck.want {
			t.Errorf("%s = %q, want %q", ck.col, got, ck.want)
		}
	}
	if p := get(t, c, a, "price"); p.Kind != frame.KindDecimal || p.I != 12345 || p.Scale != 2 {
		t.Errorf("price is %+v, want unscaled 12345 at scale 2", p)
	}
	if v := get(t, c, a, "birth"); v.Kind != frame.KindDate || !v.T.Equal(wantDay) {
		t.Errorf("birth = %v (%v), want %v", v.T, v.Kind, wantDay)
	}
	if v := get(t, c, a, "created_ms"); !v.T.Equal(time.UnixMilli(1529501823000)) {
		t.Errorf("created_ms = %v", v.T)
	}
	if v := get(t, c, a, "created_us"); !v.T.Equal(time.UnixMicro(1529501823123456)) {
		t.Errorf("created_us = %v", v.T)
	}
	if v := get(t, c, a, "updated"); !v.T.Equal(time.Date(2018, 6, 20, 13, 37, 3, 123456000, time.UTC)) {
		t.Errorf("updated = %v", v.T)
	}
	if got := c.Source.CommitTime.UnixMilli(); got != 1529501823500 {
		t.Errorf("commit time is %d, want the source's ts_ms", got)
	}
	if got := cdc.Format(c.Source.Position); !strings.HasPrefix(got, `kafka:`) {
		t.Errorf("position %s", got)
	}
	if p := c.Source.Position.(Vec); p.Source() != "lsn=24023128;txId=555" {
		t.Errorf("source position text %q", p.Source())
	}
	if seq := c.Source.Position.(cdc.Sequenced).Sequence(); seq != 41 {
		t.Errorf("sequence %d, want the record's offset", seq)
	}
	if len(c.Key) != 1 || c.Key[0].I != 1001 {
		t.Errorf("key %v", c.Key)
	}
}

func TestDebeziumNegativeAndWideDecimals(t *testing.T) {
	d := testDecoder(t, "debezium", map[string]string{"id": "bigint", "price": "decimal(10,2)", "vprice": "decimal(18,0)", "n": "bigint"})
	// -123.45 is -12345 = 0xCFC7 in two's complement; 9 bytes of padding make the
	// big.Int path read the same value.
	val := `{"schema":` + wrapperSchema(allCols[0], allCols[6], field("n", "bytes", ltDecimal, `{"scale":"0"}`)) +
		`,"payload":{"before":null,"after":{"id":1,"price":"z8c=","n":"` + base64.StdEncoding.EncodeToString([]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xcf, 0xc7}) + `"},"source":{"ts_ms":1},"op":"r"}}`
	c := mustDecode(t, d, rec(val, ""))
	if got := get(t, c, c.After, "price").String(); got != "-123.45" {
		t.Errorf("price = %s", got)
	}
	if got := get(t, c, c.After, "n").String(); got != "-12345" {
		t.Errorf("n = %s (a nine-byte two's complement value)", got)
	}
}

func TestDebeziumSchemaless(t *testing.T) {
	d := testDecoder(t, "debezium", map[string]string{"id": "bigint", "birth": "date", "created_ms": "timestamp", "created_us": "timestamp",
		"updated": "timestamp", "price": "decimal(10,2)", "first_name": "string"})
	val := `{"before":null,"after":{"id":5,"birth":17702,"created_ms":1529501823000,"created_us":1529501823123456,` +
		`"updated":"2018-06-20T15:37:03+02:00","price":"123.45","first_name":"Anne"},"source":{"ts_ms":9,"file":"mysql-bin.000003","pos":154},"op":"u"}`
	c := mustDecode(t, d, rec(val, ""))
	if c.Op != cdc.Update {
		t.Fatal(c.Op)
	}
	if v := get(t, c, c.After, "birth"); !v.T.Equal(time.Date(2018, 6, 20, 0, 0, 0, 0, time.UTC)) {
		t.Errorf("birth %v", v.T)
	}
	if v := get(t, c, c.After, "created_ms"); !v.T.Equal(time.UnixMilli(1529501823000)) {
		t.Errorf("a bare millisecond timestamp read as %v", v.T)
	}
	if v := get(t, c, c.After, "created_us"); !v.T.Equal(time.UnixMicro(1529501823123456)) {
		t.Errorf("a bare microsecond timestamp read as %v", v.T)
	}
	if v := get(t, c, c.After, "updated"); !v.T.Equal(time.Date(2018, 6, 20, 13, 37, 3, 0, time.UTC)) {
		t.Errorf("zoned timestamp read as %v", v.T)
	}
	if v := get(t, c, c.After, "price"); v.I != 12345 {
		t.Errorf("price %+v", v)
	}
	if p := c.Source.Position.(Vec); p.Source() != "file=mysql-bin.000003;pos=154" {
		t.Errorf("source text %q", p.Source())
	}
}

func TestDebeziumOps(t *testing.T) {
	d := testDecoder(t, "debezium", map[string]string{"id": "bigint", "first_name": "string"})
	src := `"source":{"ts_ms":5}`

	// A snapshot read is an insert.
	c := mustDecode(t, d, rec(`{"before":null,"after":{"id":1,"first_name":"a"},`+src+`,"op":"r"}`, ""))
	if c.Op != cdc.Insert || len(c.OldKey) != 0 {
		t.Errorf("r: %v", c.Op)
	}

	// An update with the same key has no old key; one that moved the key does.
	c = mustDecode(t, d, rec(`{"before":{"id":1,"first_name":"a"},"after":{"id":1,"first_name":"b"},`+src+`,"op":"u"}`, ""))
	if c.Op != cdc.Update || len(c.OldKey) != 0 || c.Before == nil {
		t.Errorf("u: %+v", c)
	}
	c = mustDecode(t, d, rec(`{"before":{"id":1,"first_name":"a"},"after":{"id":2,"first_name":"a"},`+src+`,"op":"u"}`, ""))
	if len(c.OldKey) != 1 || c.OldKey[0].I != 1 || c.Key[0].I != 2 {
		t.Errorf("a key change: old %v new %v", c.OldKey, c.Key)
	}

	// A delete under a narrow replica identity: the before image holds only the key.
	c = mustDecode(t, d, rec(`{"before":{"id":3},"after":null,`+src+`,"op":"d"}`, ""))
	if c.Op != cdc.Delete || c.Key[0].I != 3 || !get(t, c, c.Before, "first_name").Null {
		t.Errorf("d: %+v", c)
	}
	// ... or none at all: the record's key names the row.
	c = mustDecode(t, d, rec(`{"before":null,"after":null,`+src+`,"op":"d"}`, `{"id":9}`))
	if c.Op != cdc.Delete || c.Key[0].I != 9 {
		t.Errorf("d by record key: %+v", c)
	}
	// A bare scalar key is the only key column.
	c = mustDecode(t, d, rec(`{"before":null,"after":null,`+src+`,"op":"d"}`, `10`))
	if c.Key[0].I != 10 {
		t.Errorf("d by scalar key: %+v", c)
	}
}

func TestTombstonesAreSkipped(t *testing.T) {
	d := testDecoder(t, "debezium", map[string]string{"id": "bigint"})
	_, ok, err := d.decode(rec("", `{"id":1}`))
	if ok || err != nil {
		t.Fatalf("a tombstone produced ok=%v err=%v", ok, err)
	}
	if s := d.Stats(); s.Tombstones != 1 || s.Skipped != 0 {
		t.Errorf("stats %+v", s)
	}
}

func TestBadRecordsRefuseByDefaultNamingPartitionAndOffset(t *testing.T) {
	d := testDecoder(t, "debezium", map[string]string{"id": "bigint", "n": "bigint"})
	for name, val := range map[string]string{
		"garbage":  `not json`,
		"no op":    `{"after":{"id":1}}`,
		"truncate": `{"before":null,"after":null,"source":{"ts_ms":1},"op":"t"}`,
		"unknown":  `{"before":null,"after":{"id":1},"source":{"ts_ms":1},"op":"m"}`,
		"no after": `{"before":null,"after":null,"source":{"ts_ms":1},"op":"c"}`,
		"bad cell": `{"before":null,"after":{"id":1,"n":"abc"},"source":{"ts_ms":1},"op":"c"}`,
		"no key":   `{"before":null,"after":{"id":null,"n":1},"source":{"ts_ms":1},"op":"c"}`,
	} {
		_, ok, err := d.decode(rec(val, ""))
		if ok || err == nil {
			t.Errorf("%s: accepted (ok=%v err=%v)", name, ok, err)
			continue
		}
		if cdc.CodeOf(err) != cdc.ErrBadRecord || !strings.Contains(err.Error(), "partition 2 offset 41") {
			t.Errorf("%s: error %q does not name the typed code and the partition and offset", name, err)
		}
		if !strings.Contains(err.Error(), "onBadRecord") {
			t.Errorf("%s: error does not say how to go on: %v", name, err)
		}
	}

	s := testDecoder(t, "debezium", map[string]string{"id": "bigint", "n": "bigint"}, skipBad)
	for _, val := range []string{`not json`, `{"after":{"id":1}}`, `{"before":null,"after":{"id":1,"n":"abc"},"source":{"ts_ms":1},"op":"c"}`} {
		if _, ok, err := s.decode(rec(val, "")); ok || err != nil {
			t.Errorf("skip mode: ok=%v err=%v", ok, err)
		}
	}
	st := s.Stats()
	if st.Skipped != 3 || len(st.Bad) == 0 {
		t.Errorf("skip stats %+v", st)
	}
	if !strings.Contains(s.Summary(), "3 bad records skipped") {
		t.Errorf("summary %q", s.Summary())
	}
	mustDecode(t, s, rec(`{"before":null,"after":{"id":2,"n":1},"source":{"ts_ms":1},"op":"c"}`, ""))
}

func TestNewColumnInAfterIsAddedOrIgnored(t *testing.T) {
	val := `{"before":null,"after":{"id":1,"first_name":"a","nickname":"Al","visits":3,"score":1.5},"source":{"ts_ms":1},"op":"c"}`
	d := testDecoder(t, "debezium", map[string]string{"id": "bigint", "first_name": "string"})
	c := mustDecode(t, d, rec(val, ""))
	if c.Schema.Version != 2 {
		t.Fatalf("schema version %d, want 2", c.Schema.Version)
	}
	want := map[string]frame.Kind{"nickname": frame.KindString, "visits": frame.KindInt, "score": frame.KindFloat}
	for n, k := range want {
		i := c.Schema.FieldIndex(n)
		if i < 0 || c.Schema.Fields[i].Kind != k {
			t.Errorf("new column %s: %v", n, i)
		}
	}
	if get(t, c, c.After, "nickname").S != "Al" {
		t.Error("the new column's value is lost")
	}
	// The same column again does not move the version.
	if c2 := mustDecode(t, d, rec(val, "")); c2.Schema.Version != 2 {
		t.Errorf("version %d on a repeat", c2.Schema.Version)
	}
	if got := d.Stats().NewColumns; len(got) != 3 {
		t.Errorf("new columns %v", got)
	}

	ig := testDecoder(t, "debezium", map[string]string{"id": "bigint", "first_name": "string"}, ignoreNew)
	c = mustDecode(t, ig, rec(val, ""))
	if c.Schema.Version != 1 || ig.Stats().Undeclared["nickname"] != 1 {
		t.Errorf("ignore: version %d, undeclared %v", c.Schema.Version, ig.Stats().Undeclared)
	}
}

func TestNewColumnTypeFromTheSchemaWrapper(t *testing.T) {
	d := testDecoder(t, "debezium", map[string]string{"id": "bigint"})
	val := `{"schema":` + wrapperSchema(allCols[0], allCols[2], allCols[6]) +
		`,"payload":{"before":null,"after":{"id":1,"birth":17702,"price":"MDk="},"source":{"ts_ms":1},"op":"c"}}`
	c := mustDecode(t, d, rec(val, ""))
	if k := c.Schema.Fields[c.Schema.FieldIndex("birth")]; k.Kind != frame.KindDate {
		t.Errorf("birth is %v", k.Kind)
	}
	if f := c.Schema.Fields[c.Schema.FieldIndex("price")]; f.Kind != frame.KindDecimal || f.Scale() != 2 {
		t.Errorf("price is %v scale %d", f.Kind, f.Scale())
	}
	if v := get(t, c, c.After, "price"); v.I != 12345 {
		t.Errorf("price %+v", v)
	}
}

func TestJSONFormat(t *testing.T) {
	d := testDecoder(t, "json", map[string]string{"id": "bigint", "customer": "string", "amount": "decimal(10,2)", "at": "timestamp", "ok": "boolean"})
	r := rec(`{"id":7,"customer":"x","amount":12.5,"at":"2024-05-01T10:00:00Z","ok":true,"extra":{"a":1},"extra2":1}`, "")
	c := mustDecode(t, d, r)
	if c.Op != cdc.Insert || c.Key[0].I != 7 {
		t.Fatalf("%+v", c)
	}
	if v := get(t, c, c.After, "amount"); v.I != 1250 || v.Scale != 2 {
		t.Errorf("amount %+v", v)
	}
	if !get(t, c, c.After, "at").T.Equal(time.Date(2024, 5, 1, 10, 0, 0, 0, time.UTC)) {
		t.Error("timestamp")
	}
	if !c.Source.CommitTime.Equal(r.time) {
		t.Errorf("the commit time is the record's: %v", c.Source.CommitTime)
	}
	if u := d.Stats().Undeclared; u["extra"] != 1 || u["extra2"] != 1 {
		t.Errorf("undeclared %v", u)
	}
	// A missing column is null.
	c = mustDecode(t, d, rec(`{"id":8}`, ""))
	if !get(t, c, c.After, "customer").Null {
		t.Error("a missing column is null")
	}
	// Not an object, and no key.
	for _, bad := range []string{`[1,2]`, `"s"`, `null`, `{"customer":"x"}`} {
		if _, ok, err := d.decode(rec(bad, "")); ok || cdc.CodeOf(err) != cdc.ErrBadRecord {
			t.Errorf("%s: ok=%v err=%v", bad, ok, err)
		}
	}
}

func TestDeclarationIsRequired(t *testing.T) {
	_, err := newDecoder("t", options{Topic: "t", Format: "json"}, []string{"id"}, nil, quiet)
	if cdc.CodeOf(err) != cdc.ErrNoColumns {
		t.Errorf("%v", err)
	}
	_, err = newDecoder("t", options{Topic: "t", Format: "json"}, []string{"id"}, map[string]string{"a": "string"}, quiet)
	if cdc.CodeOf(err) != cdc.ErrKeyNotProjected {
		t.Errorf("%v", err)
	}
	_, err = newDecoder("t", options{Topic: "t", Format: "json"}, []string{"id"}, map[string]string{"id": "array<string>"}, quiet)
	if cdc.CodeOf(err) != cdc.ErrUnsupportedType {
		t.Errorf("%v", err)
	}
}
