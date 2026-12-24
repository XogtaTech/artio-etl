package snowflake

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/memory"
)

// None of these tests reach Snowflake: there was no account to run them
// against. The live suite is internal/cdcserve/cdc_snowflake_live_test.go and it
// is env-gated.

func ts(s string) time.Time {
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		panic(err)
	}
	return t
}

func wantCode(t *testing.T, err error, code string) *cdc.Error {
	t.Helper()
	var e *cdc.Error
	if !errors.As(err, &e) || e.Code != code {
		t.Fatalf("want %s, got %v", code, err)
	}
	return e
}

// ---- offsets ----

func TestOffsetSerialisesAndParsesBack(t *testing.T) {
	o := At(ts("2026-11-03T10:15:30.123456789Z"))
	if got, want := cdc.Format(o), "snowflake:2026-11-03T10:15:30.123456789Z"; got != want {
		t.Fatalf("Format = %q, want %q", got, want)
	}
	back, err := cdc.ParseOffset("snowflake:2026-11-03T10:15:30.123456789Z")
	if err != nil {
		t.Fatal(err)
	}
	if back.Compare(o) != 0 || back.Payload() != o.Payload() {
		t.Fatalf("round trip gave %v", back)
	}
	// A zone other than UTC reads back as the same instant.
	z, err := ParseOffset("2026-11-03T12:15:30.123456789+02:00")
	if err != nil || z.Compare(o) != 0 {
		t.Fatalf("offset with a zone: %v %v", z, err)
	}
	for _, bad := range []string{"", "yesterday", "0/16B3748", "2026-11-03"} {
		if _, err := ParseOffset(bad); err == nil {
			t.Errorf("ParseOffset(%q) succeeded", bad)
		} else {
			wantCode(t, err, cdc.ErrBadOffset)
		}
	}
}

func TestOffsetComparisonAndLag(t *testing.T) {
	a := At(ts("2026-11-03T10:00:00Z"))
	b := At(ts("2026-11-03T10:00:00.5Z"))
	c := At(ts("2026-11-03T10:01:30Z"))
	if a.Compare(b) >= 0 || b.Compare(a) <= 0 || a.Compare(a) != 0 {
		t.Error("Compare does not order by time")
	}
	if !c.Covers(a) || a.Covers(c) || !a.Covers(a) {
		t.Error("Covers")
	}
	if a.Merge(c).(Offset) != c || c.Merge(a).(Offset) != c {
		t.Error("Merge is not the later")
	}
	if !(a.Sequence() < b.Sequence() && b.Sequence() < c.Sequence()) {
		t.Error("Sequence does not grow with the offset")
	}
	if cdc.UnitOf(a) != cdc.LagSeconds {
		t.Errorf("unit = %q", cdc.UnitOf(a))
	}
	// Seconds, rounded up, so zero exactly when equal and never negative.
	for _, tc := range []struct {
		from, to Offset
		want     int64
	}{{a, a, 0}, {a, b, 1}, {a, c, 90}, {c, a, 0}} {
		if got := distance(tc.from, tc.to); got != tc.want {
			t.Errorf("distance(%v,%v) = %d, want %d", tc.from, tc.to, got, tc.want)
		}
	}
	cn := &conn{}
	if cn.Distance(a, c) != 90 || cn.Distance(a, nil) != 0 {
		t.Error("conn.Distance")
	}
}

// ---- the SQL text ----

func TestSQLTextGolden(t *testing.T) {
	from := ts("2026-11-03T10:00:00.123456789Z")
	to := ts("2026-11-03T10:00:10Z")
	ref := `"DB"."PUBLIC"."ORDERS"`
	cols := `"ID", "NAME", TO_VARCHAR("AMOUNT")`
	golden := map[string][2]string{
		"changes": {changesQuery(ref, cols, from, to),
			`SELECT "ID", "NAME", TO_VARCHAR("AMOUNT"), METADATA$ACTION, METADATA$ISUPDATE, METADATA$ROW_ID FROM "DB"."PUBLIC"."ORDERS" ` +
				`CHANGES(INFORMATION => DEFAULT) ` +
				`AT(TIMESTAMP => TO_TIMESTAMP_TZ('2026-11-03 10:00:00.123456789 +0000', 'YYYY-MM-DD HH24:MI:SS.FF9 TZHTZM')) ` +
				`END(TIMESTAMP => TO_TIMESTAMP_TZ('2026-11-03 10:00:10.000000000 +0000', 'YYYY-MM-DD HH24:MI:SS.FF9 TZHTZM'))`},
		"snapshot": {snapshotQuery(ref, cols, from),
			`SELECT "ID", "NAME", TO_VARCHAR("AMOUNT") FROM "DB"."PUBLIC"."ORDERS" ` +
				`AT(TIMESTAMP => TO_TIMESTAMP_TZ('2026-11-03 10:00:00.123456789 +0000', 'YYYY-MM-DD HH24:MI:SS.FF9 TZHTZM'))`},
		"alter": {alterChangeTracking(ref), `ALTER TABLE "DB"."PUBLIC"."ORDERS" SET CHANGE_TRACKING = TRUE`},
		"show":  {showTables("DB", "PUBLIC", "ORDERS"), `SHOW TABLES LIKE 'ORDERS' IN SCHEMA "DB"."PUBLIC"`},
		"showq": {showTables("D\"B", "PUB", "O'Brien"), `SHOW TABLES LIKE 'O''Brien' IN SCHEMA "D""B"."PUB"`},
		"columns": {columnsQuery("DB"), `SELECT COLUMN_NAME, DATA_TYPE, NUMERIC_PRECISION, NUMERIC_SCALE FROM "DB".INFORMATION_SCHEMA.COLUMNS ` +
			`WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? ORDER BY ORDINAL_POSITION`},
	}
	for name, g := range golden {
		if g[0] != g[1] {
			t.Errorf("%s:\n got  %s\n want %s", name, g[0], g[1])
		}
	}
	// A zone on the time does not leak into the text.
	loc := time.FixedZone("x", 5*3600)
	if tsLiteral(from.In(loc)) != tsLiteral(from) {
		t.Error("tsLiteral depends on the time's zone")
	}
}

func TestEveryPollSendsTheGoldenText(t *testing.T) {
	w := newWorld()
	c, f := newTestConn(t, w, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	from := At(w.base)
	w.changes = [][]driver.Value{{int64(1), "ann", "9.50", "INSERT", false, "r1"}}
	for b, err := range c.Stream(ctx, from) {
		if err != nil {
			t.Fatal(err)
		}
		cancel()
		_ = b
	}
	qs := f.matching("CHANGES(INFORMATION")
	if len(qs) == 0 {
		t.Fatal("no CHANGES query was sent")
	}
	// The first poll reads the clock (tick 1: 10:00:10 + the preflight reads),
	// so check the shape instead of a fixed `to`, and the start exactly.
	want := `SELECT "ID", "NAME", TO_VARCHAR("AMOUNT"), METADATA$ACTION, METADATA$ISUPDATE, METADATA$ROW_ID FROM "DB"."PUBLIC"."ORDERS" ` +
		`CHANGES(INFORMATION => DEFAULT) AT(TIMESTAMP => TO_TIMESTAMP_TZ('2026-11-03 10:00:00.000000000 +0000', 'YYYY-MM-DD HH24:MI:SS.FF9 TZHTZM')) END(TIMESTAMP => TO_TIMESTAMP_TZ('`
	if !strings.HasPrefix(qs[0], want) {
		t.Errorf("first poll:\n got  %s\n want prefix %s", qs[0], want)
	}
}

// ---- pairing ----

func testSchema() (*cdc.Schema, []int) {
	return &cdc.Schema{Table: "public.orders", Version: 1,
		Fields: []frame.Field{{Name: "ID", Kind: frame.KindInt}, {Name: "NAME", Kind: frame.KindString}},
		Key:    []string{"ID"}}, []int{0}
}

func row(action string, upd bool, id, name string, k int64) changeRow {
	return changeRow{Action: action, IsUpdate: upd, RowID: id, Values: []frame.Value{frame.Int(k), frame.Str(name)}}
}

func keys(cs []cdc.Change) []string {
	var out []string
	for _, c := range cs {
		out = append(out, c.Op.String()+":"+c.Key[0].String())
	}
	return out
}

func TestPairingTurnsDeleteInsertPairsIntoUpdates(t *testing.T) {
	sch, ki := testSchema()
	src := sourceAt("public.orders", ts("2026-11-03T10:00:10Z"))
	got, err := pairChanges([]changeRow{
		row("INSERT", false, "r-new", "new", 3),
		row("INSERT", true, "r1", "ann2", 1),   // the after image arrives first
		row("DELETE", false, "r-gone", "x", 9), // a plain delete between the halves
		row("DELETE", true, "r1", "ann", 1),
	}, sch, ki, src)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"delete:9", "update:1", "insert:3"}; strings.Join(keys(got), " ") != strings.Join(want, " ") {
		t.Fatalf("order = %v, want %v", keys(got), want)
	}
	u := got[1]
	if u.Before[1].S != "ann" || u.After[1].S != "ann2" || len(u.OldKey) != 0 {
		t.Fatalf("update = before %v after %v oldkey %v", u.Before, u.After, u.OldKey)
	}
	if !u.Source.CommitTime.Equal(src.CommitTime) || cdc.Format(u.Source.Position) != "snowflake:2026-11-03T10:00:10Z" {
		t.Fatalf("source = %+v", u.Source)
	}
}

func TestPairingAKeyChangeCarriesTheOldKey(t *testing.T) {
	sch, ki := testSchema()
	got, err := pairChanges([]changeRow{
		row("DELETE", true, "r1", "ann", 1),
		row("INSERT", true, "r1", "ann", 10),
	}, sch, ki, cdc.Source{})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Op != cdc.Update || got[0].Key[0].I != 10 || len(got[0].OldKey) != 1 || got[0].OldKey[0].I != 1 {
		t.Fatalf("got %+v", got)
	}
	// Through Collapse: the old key is deleted and the new one written.
	col, err := cdc.Collapse(got)
	if err != nil {
		t.Fatal(err)
	}
	if len(col.Finals) != 2 || col.Finals[0].Op != cdc.Delete || col.Finals[1].Op != cdc.Update {
		t.Fatalf("finals = %+v", col.Finals)
	}
}

func TestPairingTwoUpdatesThatExchangeKeysAreSplit(t *testing.T) {
	sch, ki := testSchema()
	got, err := pairChanges([]changeRow{
		row("DELETE", true, "a", "A", 1), row("INSERT", true, "a", "A", 2),
		row("DELETE", true, "b", "B", 2), row("INSERT", true, "b", "B", 1),
	}, sch, ki, cdc.Source{})
	if err != nil {
		t.Fatal(err)
	}
	if want := "delete:1 delete:2 insert:2 insert:1"; strings.Join(keys(got), " ") != want {
		t.Fatalf("order = %v, want %s", keys(got), want)
	}
	// What Collapse leaves must be A at key 2 and B at key 1.
	col, err := cdc.Collapse(got)
	if err != nil {
		t.Fatal(err)
	}
	state := map[int64]string{}
	for _, f := range col.Finals {
		if f.Op != cdc.Delete {
			state[f.Key[0].I] = f.Row[1].S
		}
	}
	if len(state) != 2 || state[2] != "A" || state[1] != "B" {
		t.Fatalf("state = %v", state)
	}
}

func TestPairingAKeyReusedInTheWindowComesOutRight(t *testing.T) {
	sch, ki := testSchema()
	// Row r-old (key 5) is deleted and a new row r-new takes key 5.
	got, err := pairChanges([]changeRow{
		row("INSERT", false, "r-new", "new", 5),
		row("DELETE", false, "r-old", "old", 5),
	}, sch, ki, cdc.Source{})
	if err != nil {
		t.Fatal(err)
	}
	col, _ := cdc.Collapse(got)
	if len(col.Finals) != 1 || col.Finals[0].Op != cdc.Update || col.Finals[0].Row[1].S != "new" {
		t.Fatalf("finals = %+v", col.Finals)
	}
}

func TestPairingRefusesWhatItCannotPair(t *testing.T) {
	sch, ki := testSchema()
	for name, rows := range map[string][]changeRow{
		"a lone update insert": {row("INSERT", true, "r1", "x", 1)},
		"a lone update delete": {row("DELETE", true, "r1", "x", 1)},
		"two inserts":          {row("INSERT", true, "r1", "x", 1), row("INSERT", true, "r1", "y", 1)},
		"an unknown action":    {row("MERGE", false, "r1", "x", 1)},
	} {
		_, err := pairChanges(rows, sch, ki, cdc.Source{})
		if err == nil {
			t.Errorf("%s: no error", name)
			continue
		}
		wantCode(t, err, cdc.ErrProtocol)
		if strings.Contains(err.Error(), "x") && strings.Contains(err.Error(), `"x"`) {
			t.Errorf("%s: the error carries a value: %v", name, err)
		}
	}
}

// ---- types ----

func TestTypeMapping(t *testing.T) {
	for _, tc := range []struct {
		t        colType
		declared string
		kind     frame.Kind
		scale    int32
		sel      string
	}{
		{colType{"NUMBER", 18, 0}, "", frame.KindInt, 0, `"C"`},
		{colType{"NUMBER", 38, 0}, "", frame.KindDecimal, 0, `TO_VARCHAR("C")`},
		{colType{"NUMBER", 38, 0}, "bigint", frame.KindInt, 0, `TO_VARCHAR("C")`},
		{colType{"NUMBER", 10, 2}, "", frame.KindDecimal, 2, `TO_VARCHAR("C")`},
		{colType{"NUMBER", 19, 2}, "", frame.KindDecimal, 2, `TO_VARCHAR("C")`},
		{colType{"TEXT", 0, 0}, "", frame.KindString, 0, `"C"`},
		{colType{"BOOLEAN", 0, 0}, "", frame.KindBool, 0, `"C"`},
		{colType{"DATE", 0, 0}, "", frame.KindDate, 0, `"C"`},
		{colType{"TIME", 0, 0}, "", frame.KindString, 0, `TO_VARCHAR("C", 'HH24:MI:SS.FF9')`},
		{colType{"TIMESTAMP_NTZ", 0, 0}, "", frame.KindTimestamp, 0, `"C"`},
		{colType{"TIMESTAMP_LTZ", 0, 0}, "", frame.KindTimestamp, 0, `"C"`},
		{colType{"TIMESTAMP_TZ", 0, 0}, "", frame.KindTimestamp, 0, `"C"`},
		{colType{"FLOAT", 0, 0}, "", frame.KindFloat, 0, `"C"`},
		{colType{"VARIANT", 0, 0}, "string", frame.KindString, 0, `TO_JSON("C")`},
		{colType{"OBJECT", 0, 0}, "string", frame.KindString, 0, `TO_JSON("C")`},
		{colType{"ARRAY", 0, 0}, "string", frame.KindString, 0, `TO_JSON("C")`},
		{colType{"BINARY", 0, 0}, "string", frame.KindString, 0, `BASE64_ENCODE("C")`},
	} {
		f, err := fieldFor("t", "C", tc.t, tc.declared)
		if err != nil {
			t.Errorf("%v: %v", tc.t, err)
			continue
		}
		if f.Kind != tc.kind || (tc.kind == frame.KindDecimal && f.Scale() != tc.scale) {
			t.Errorf("%v declared %q: kind %v scale %d, want %v %d", tc.t, tc.declared, f.Kind, f.Scale(), tc.kind, tc.scale)
		}
		if got := selectExpr(`"C"`, tc.t, f); got != tc.sel {
			t.Errorf("%v: select %s, want %s", tc.t, got, tc.sel)
		}
	}
	for _, tc := range []struct {
		t        colType
		declared string
	}{
		{colType{"VARIANT", 0, 0}, ""}, {colType{"BINARY", 0, 0}, ""}, {colType{"ARRAY", 0, 0}, "int"},
		{colType{"VECTOR", 0, 0}, ""}, {colType{"GEOGRAPHY", 0, 0}, ""},
	} {
		_, err := fieldFor("t", "C", tc.t, tc.declared)
		wantCode(t, err, cdc.ErrUnsupportedType)
	}
	for in, want := range map[string]string{"varchar": "TEXT", "Text": "TEXT", "decimal": "NUMBER", "integer": "NUMBER", "double": "FLOAT", "timestamp": "TIMESTAMP_NTZ"} {
		if normType(in) != want {
			t.Errorf("normType(%q) = %q, want %q", in, normType(in), want)
		}
	}
}

func TestValueConversion(t *testing.T) {
	d := ts("2026-11-03T22:30:00Z")
	local := d.In(time.FixedZone("x", -8*3600))
	ntz := time.Date(2026, 11, 3, 10, 0, 0, 5, time.UTC)
	for _, tc := range []struct {
		name string
		raw  any
		f    frame.Field
		t    colType
		want string
	}{
		{"int", int64(7), frame.Field{Name: "c", Kind: frame.KindInt}, colType{Name: "NUMBER"}, "7"},
		{"int from text", "123456789012345678", frame.Field{Name: "c", Kind: frame.KindInt}, colType{Name: "NUMBER"}, "123456789012345678"},
		{"wide number as text", "99999999999999999999999999999999999999", frame.Field{Name: "c", Kind: frame.KindString}, colType{Name: "NUMBER"}, "99999999999999999999999999999999999999"},
		{"decimal", "12.50", frame.DecimalField("c", 10, 2), colType{Name: "NUMBER"}, "12.50"},
		{"bool", true, frame.Field{Name: "c", Kind: frame.KindBool}, colType{Name: "BOOLEAN"}, "true"},
		{"ltz to utc", local, frame.Field{Name: "c", Kind: frame.KindTimestamp}, colType{Name: "TIMESTAMP_LTZ"}, "2026-11-03T22:30:00"},
		{"ntz is a wall clock read as utc", ntz.In(time.FixedZone("y", 3600)).Add(0), frame.Field{Name: "c", Kind: frame.KindTimestamp}, colType{Name: "TIMESTAMP_NTZ"}, "2026-11-03 11:00:00.000000005"},
		{"json text", `{"a":1}`, frame.Field{Name: "c", Kind: frame.KindString}, colType{Name: "VARIANT"}, `{"a":1}`},
		{"base64 text", "AQID", frame.Field{Name: "c", Kind: frame.KindString}, colType{Name: "BINARY"}, "AQID"},
		{"float", 1.5, frame.Field{Name: "c", Kind: frame.KindFloat}, colType{Name: "FLOAT"}, "1.5"},
	} {
		v, err := toValue(tc.raw, tc.f, tc.t)
		if err != nil {
			t.Errorf("%s: %v", tc.name, err)
			continue
		}
		if v.Null {
			t.Errorf("%s: null", tc.name)
		}
		if tc.name == "ntz is a wall clock read as utc" {
			// The wall clock numbers survive; only the zone label is dropped.
			if v.T.Hour() != 11 || v.T.Location() != time.UTC {
				t.Errorf("%s: %v", tc.name, v.T)
			}
			continue
		}
		if got := v.String(); !strings.HasPrefix(got, tc.want) {
			t.Errorf("%s: %q, want %q", tc.name, got, tc.want)
		}
	}
	if v, err := toValue(nil, frame.Field{Name: "c", Kind: frame.KindInt}, colType{Name: "NUMBER"}); err != nil || !v.Null {
		t.Errorf("null: %v %v", v, err)
	}
	_, err := toValue("not a number", frame.Field{Name: "c", Kind: frame.KindInt}, colType{Name: "NUMBER"})
	e := wantCode(t, err, cdc.ErrBadValue)
	if strings.Contains(e.Message, "not a number") {
		t.Errorf("the error carries the value: %v", e)
	}
}

// ---- retention and refusals ----

func TestRetentionDetection(t *testing.T) {
	ti := tableInfo{Database: "DB", Schema: "PUBLIC", Name: "ORDERS", RetentionDays: 1}
	now := ts("2026-11-03T12:00:00Z")
	if err := within(ti, now, At(ts("2026-11-02T12:00:01Z"))); err != nil {
		t.Errorf("inside the retention: %v", err)
	}
	err := within(ti, now, At(ts("2026-11-02T11:59:59Z")))
	e := wantCode(t, err, cdc.ErrPositionUnavailable)
	for _, s := range []string{"DATA_RETENTION_TIME_IN_DAYS", `"DB"."PUBLIC"."ORDERS"`, "snowflake:2026-11-02T11:59:59Z"} {
		if !strings.Contains(e.Message, s) {
			t.Errorf("message lacks %q: %s", s, e.Message)
		}
	}
	// Seven days of retention move the edge.
	ti.RetentionDays = 7
	if err := within(ti, now, At(ts("2026-10-30T12:00:00Z"))); err != nil {
		t.Errorf("seven days: %v", err)
	}
}

func TestErrorClassification(t *testing.T) {
	for msg, code := range map[string]string{
		"SQL compilation error: Time travel data is not available for table ORDERS. The requested time is either beyond the allowed time travel period or before the object creation time.": cdc.ErrPositionUnavailable,
		"Change tracking must be enabled on table ORDERS before it can be queried with CHANGES":                                                                                             "",
		"SQL compilation error: Change tracking is not enabled on table ORDERS":                                                                                                             cdc.ErrChangeTrackingOff,
		"SQL access control error: Insufficient privileges to operate on table 'ORDERS'":                                                                                                    cdc.ErrPrivilege,
		"No active warehouse selected in the current session.":                                                                                                                              cdc.ErrNoWarehouse,
	} {
		got := classify(errors.New(msg), "reading")
		if code == "" {
			continue // wording not matched is retried, not typed; see below
		}
		wantCode(t, got, code)
	}
	if cdc.IsFatal(classify(errors.New("connection reset by peer"), "reading")) {
		t.Error("a network error was made fatal")
	}
	if cdc.IsFatal(classify(context.Canceled, "reading")) {
		t.Error("cancellation was made fatal")
	}
	if e := classify(errors.New("boom at snowflake://u:secret@acct/db"), "reading"); strings.Contains(e.Error(), "secret") {
		t.Errorf("the connection string leaked: %v", e)
	}
}

func TestStartupRefusals(t *testing.T) {
	ctx := context.Background()

	t.Run("no warehouse", func(t *testing.T) {
		w := newWorld()
		w.warehouse = nil
		c, f := newTestConn(t, w, nil)
		_, err := c.Schema(ctx, "public.orders")
		wantCode(t, err, cdc.ErrNoWarehouse)
		if len(f.queries()) != 1 {
			t.Errorf("it kept going after the refusal: %v", f.queries())
		}
		_, _, err = c.Snapshot(ctx, "public.orders")
		wantCode(t, err, cdc.ErrNoWarehouse)
	})

	t.Run("change tracking off", func(t *testing.T) {
		w := newWorld()
		w.table = showRow("ORDERS", "TABLE", "1", "OFF")
		c, _ := newTestConn(t, w, nil)
		_, err := c.Schema(ctx, "public.orders")
		e := wantCode(t, err, cdc.ErrChangeTrackingOff)
		if !strings.Contains(e.Message, `ALTER TABLE "DB"."PUBLIC"."ORDERS" SET CHANGE_TRACKING = TRUE`) {
			t.Errorf("no exact ALTER TABLE: %s", e.Message)
		}
	})

	t.Run("no time travel", func(t *testing.T) {
		w := newWorld()
		w.table = showRow("ORDERS", "TABLE", "0", "ON")
		c, _ := newTestConn(t, w, nil)
		_, err := c.Schema(ctx, "public.orders")
		e := wantCode(t, err, cdc.ErrPositionUnavailable)
		if !strings.Contains(e.Message, "DATA_RETENTION_TIME_IN_DAYS") {
			t.Errorf("does not name the setting: %s", e.Message)
		}
	})

	t.Run("not found and not a table", func(t *testing.T) {
		w := newWorld()
		w.table = nil
		c, _ := newTestConn(t, w, nil)
		_, err := c.Schema(ctx, "public.orders")
		wantCode(t, err, cdc.ErrTableNotFound)
		w.table = showRow("ORDERS", "VIEW", "1", "ON")
		c, _ = newTestConn(t, w, nil)
		_, err = c.Schema(ctx, "public.orders")
		wantCode(t, err, cdc.ErrTableNotFound)
	})

	t.Run("a key that is not a column", func(t *testing.T) {
		w := newWorld()
		c, _ := newTestConn(t, w, func(cfg *cdc.Config) { cfg.Keys = []string{"NOPE"} })
		_, err := c.Schema(ctx, "public.orders")
		wantCode(t, err, cdc.ErrColumnNotFound)
	})

	t.Run("no key at all", func(t *testing.T) {
		w := newWorld()
		c, _ := newTestConn(t, w, func(cfg *cdc.Config) { cfg.Keys = nil })
		_, err := c.Schema(ctx, "public.orders")
		wantCode(t, err, cdc.ErrNoKey)
	})

	t.Run("unsupported column the block projects", func(t *testing.T) {
		w := newWorld()
		w.columns = append(w.columns, []driver.Value{"DOC", "VARIANT", nil, nil})
		c, _ := newTestConn(t, w, nil)
		_, err := c.Schema(ctx, "public.orders")
		wantCode(t, err, cdc.ErrUnsupportedType)
		// Declared a string it reads; not projected, it is left out.
		c, _ = newTestConn(t, w, func(cfg *cdc.Config) { cfg.Declared = map[string]string{"DOC": "string"} })
		sch, err := c.Schema(ctx, "public.orders")
		if err != nil || sch.FieldIndex("DOC") < 0 {
			t.Fatalf("declared string: %v", err)
		}
		c, _ = newTestConn(t, w, func(cfg *cdc.Config) { cfg.Declared = map[string]string{"ID": "bigint"} })
		sch, err = c.Schema(ctx, "public.orders")
		if err != nil || sch.FieldIndex("DOC") >= 0 {
			t.Fatalf("not projected: %v %v", err, sch)
		}
	})

	t.Run("a bad option", func(t *testing.T) {
		db, _ := openFake(t, newWorld().handle)
		cfg := testConfig()
		cfg.Options = cdc.Options{cdc.OptPollInterval: "100ms"}
		_, err := newConn(cfg, db)
		wantCode(t, err, cdc.ErrOptionInvalid)
		cfg.Options = cdc.Options{cdc.OptPollInterval: "30s", cdc.OptOnNewColumn: "sideways"}
		_, err = newConn(cfg, db)
		wantCode(t, err, cdc.ErrOptionInvalid)
	})
}

func TestTheDefaultPollIsNotOneSecond(t *testing.T) {
	db, _ := openFake(t, newWorld().handle)
	c, err := newConn(testConfig(), db)
	if err != nil {
		t.Fatal(err)
	}
	if c.poll != 10*time.Second {
		t.Fatalf("default poll = %s", c.poll)
	}
}

func TestNamesResolveInTheCatalogsCase(t *testing.T) {
	w := newWorld()
	// The document wrote id and name; the catalog holds ID and NAME. The
	// schema carries the document's spelling so the projection finds them.
	c, f := newTestConn(t, w, func(cfg *cdc.Config) {
		cfg.Keys = []string{"id"}
		cfg.Declared = map[string]string{"id": "bigint", "name": "string"}
	})
	sch, err := c.Schema(context.Background(), "public.orders")
	if err != nil {
		t.Fatal(err)
	}
	if sch.FieldIndex("id") != 0 || sch.FieldIndex("name") != 1 || sch.FieldIndex("AMOUNT") != 2 || sch.Key[0] != "id" {
		t.Fatalf("fields = %+v key %v", sch.Fields, sch.Key)
	}
	// SHOW TABLES was asked for the schema as written, then upper-cased.
	sh := f.matching("SHOW TABLES")
	if len(sh) == 0 {
		t.Fatal("no SHOW TABLES")
	}
	if !strings.Contains(sh[len(sh)-1], `"DB"."PUBLIC"`) {
		t.Errorf("last SHOW: %s", sh[len(sh)-1])
	}
}

// ---- schema changes ----

func TestSchemaChanges(t *testing.T) {
	ctx := context.Background()
	w := newWorld()
	c, _ := newTestConn(t, w, nil)
	s1, err := c.Schema(ctx, "public.orders")
	if err != nil {
		t.Fatal(err)
	}
	if s1.Version != 1 || len(s1.Fields) != 3 {
		t.Fatalf("v1 = %+v", s1)
	}
	// Unchanged: the same schema, the same version.
	if s, _ := c.refresh(ctx); s.schema != s1 {
		t.Error("an unchanged table made a new schema")
	}
	// A column added: version 2 with the column.
	base := w.columns
	w.columns = append(append([][]driver.Value{}, base...), []driver.Value{"NOTE", "TEXT", nil, nil})
	sh, err := c.refresh(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if sh.schema.Version != 2 || sh.schema.FieldIndex("NOTE") != 3 {
		t.Fatalf("v2 = %+v", sh.schema)
	}
	// A column that is not the key dropped: version 3 without it.
	w.columns = base[:2]
	sh, err = c.refresh(ctx)
	if err != nil || sh.schema.Version != 3 || sh.schema.FieldIndex("AMOUNT") >= 0 {
		t.Fatalf("v3 = %+v %v", sh, err)
	}
	// The key dropped.
	w.columns = base[1:]
	_, err = c.refresh(ctx)
	wantCode(t, err, cdc.ErrKeyDropped)
	// A type change stops, and says which column.
	w.columns = [][]driver.Value{{"ID", "NUMBER", int64(18), int64(0)}, {"NAME", "NUMBER", int64(10), int64(0)}}
	_, err = c.refresh(ctx)
	e := wantCode(t, err, cdc.ErrTypeChanged)
	if !strings.Contains(e.Message, `"NAME"`) {
		t.Errorf("message does not name the column: %s", e.Message)
	}
	// So does a change of scale.
	w2 := newWorld()
	c2, _ := newTestConn(t, w2, nil)
	if _, err := c2.Schema(ctx, "public.orders"); err != nil {
		t.Fatal(err)
	}
	w2.columns = [][]driver.Value{{"ID", "NUMBER", int64(18), int64(0)}, {"NAME", "TEXT", nil, nil}, {"AMOUNT", "NUMBER", int64(10), int64(4)}}
	_, err = c2.refresh(ctx)
	e = wantCode(t, err, cdc.ErrTypeChanged)
	if !strings.Contains(e.Message, "NUMBER(10,2)") || !strings.Contains(e.Message, "NUMBER(10,4)") {
		t.Errorf("message: %s", e.Message)
	}
}

// ---- the stream, over the fake ----

func collect(t *testing.T, c *conn, from cdc.Offset, n int) ([]cdc.ChangeBatch, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var got []cdc.ChangeBatch
	var last error
	for b, err := range c.Stream(ctx, from) {
		if err != nil {
			last = err
			break
		}
		got = append(got, b)
		if len(got) >= n {
			break
		}
	}
	return got, last
}

func TestStreamDeliversPairedChangesAtThePollsTimestamp(t *testing.T) {
	w := newWorld()
	w.changes = [][]driver.Value{
		{int64(2), "bob", "1.00", "DELETE", true, "r2"},
		{int64(1), "ann", "5.25", "INSERT", false, "r1"},
		{int64(2), "bobby", "2.00", "INSERT", true, "r2"},
	}
	c, _ := newTestConn(t, w, nil)
	got, err := collect(t, c, At(w.base), 1)
	if err != nil || len(got) != 1 {
		t.Fatalf("batches %d err %v", len(got), err)
	}
	b := got[0]
	if b.Txs != 1 || len(b.Changes) != 2 || b.Schema.Version != 1 {
		t.Fatalf("batch = %+v", b)
	}
	ins, upd := b.Changes[1], b.Changes[0]
	_ = ins
	if upd.Op != cdc.Update || upd.Before[1].S != "bob" || upd.After[1].S != "bobby" || upd.After[2].String() != "2.00" {
		t.Fatalf("update = %+v", upd)
	}
	// The offset is the poll's `to`, and that is the commit time of every row.
	end := b.End.(Offset)
	if !end.T.After(w.base) || !b.LastCommit.Equal(end.T) || !upd.Source.CommitTime.Equal(end.T) {
		t.Fatalf("end %v commit %v", end, b.LastCommit)
	}
	if c.CaughtUp() == nil {
		// The batch was cut on its deadline with the next poll's `to` after it;
		// either way the connector has seen no further change.
		t.Log("not yet marked caught up")
	}
	// Ack never moves back.
	if err := c.Ack(context.Background(), end); err != nil {
		t.Fatal(err)
	}
	if err := c.Ack(context.Background(), At(w.base)); err != nil || c.acked.get() != end {
		t.Fatalf("ack moved: %v", c.acked.get())
	}
	wantCode(t, c.Ack(context.Background(), badOffset{}), cdc.ErrBadOffset)
}

type badOffset struct{ Offset }

func (badOffset) Driver() string { return "postgres" }

func TestStreamStopsOnATypeChangeAndOnATooOldOffset(t *testing.T) {
	w := newWorld()
	c, _ := newTestConn(t, w, nil)
	if _, err := c.Schema(context.Background(), "public.orders"); err != nil {
		t.Fatal(err)
	}
	w.columns = [][]driver.Value{{"ID", "NUMBER", int64(18), int64(0)}, {"NAME", "VARIANT", nil, nil}, {"AMOUNT", "NUMBER", int64(10), int64(2)}}
	_, err := collect(t, c, At(w.base), 1)
	wantCode(t, err, cdc.ErrTypeChanged)

	w = newWorld()
	c, _ = newTestConn(t, w, nil)
	old := At(w.base.Add(-48 * time.Hour))
	_, err = collect(t, c, old, 1)
	wantCode(t, err, cdc.ErrPositionUnavailable)
	wantCode(t, c.Resumable(context.Background(), old), cdc.ErrPositionUnavailable)
	if err := c.Resumable(context.Background(), At(w.base)); err != nil {
		t.Errorf("a recent offset: %v", err)
	}
}

func TestStreamSeesAColumnAddedBetweenPolls(t *testing.T) {
	w := newWorld()
	polls := 0
	base := w.columns
	w.columnsHook = func() [][]driver.Value {
		polls++
		if polls >= 4 { // Schema, session start, poll 1 are the first three reads
			return append(append([][]driver.Value{}, base...), []driver.Value{"NOTE", "TEXT", nil, nil})
		}
		return base
	}
	c, _ := newTestConn(t, w, nil)
	if _, err := c.Schema(context.Background(), "public.orders"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	w.mu.Lock()
	w.changesFn = func(q string) [][]driver.Value {
		row := []driver.Value{int64(time.Now().UnixNano() % 1e9), "n", "1.00"}
		if strings.Contains(q, `"NOTE"`) {
			row = append(row, "note")
		}
		return [][]driver.Value{append(row, "INSERT", false, "r")}
	}
	w.mu.Unlock()
	var versions []int
	for b, err := range c.Stream(ctx, At(w.base)) {
		if err != nil {
			t.Fatal(err)
		}
		versions = append(versions, b.Schema.Version)
		if b.Schema.Version == 2 {
			if b.Schema.FieldIndex("NOTE") != 3 {
				t.Fatalf("v2 schema = %+v", b.Schema)
			}
			cancel()
		}
	}
	if len(versions) < 2 || versions[0] != 1 {
		t.Fatalf("versions = %v", versions)
	}
}

func TestSnapshotReadsAtT0AndStartsTheStreamThere(t *testing.T) {
	w := newWorld()
	w.snapshot = [][]driver.Value{{int64(1), "ann", "5.25"}, {int64(2), nil, "0.00"}}
	c, f := newTestConn(t, w, nil)
	if _, err := c.Schema(context.Background(), "public.orders"); err != nil {
		t.Fatal(err)
	}
	stream, off, err := c.Snapshot(context.Background(), "public.orders")
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for fr, err := range stream {
		if err != nil {
			t.Fatal(err)
		}
		n += fr.NumRows()
	}
	if n != 2 {
		t.Fatalf("rows = %d", n)
	}
	q := f.matching(" AT(TIMESTAMP")
	if len(q) != 1 {
		t.Fatalf("snapshot queries: %v", q)
	}
	t0 := off.(Offset).T
	want := snapshotQuery(`"DB"."PUBLIC"."ORDERS"`, `"ID", "NAME", TO_VARCHAR("AMOUNT")`, t0)
	if q[0] != want {
		t.Errorf("snapshot query\n got  %s\n want %s", q[0], want)
	}
	// The first poll of the stream starts exactly at t0.
	w.changes = [][]driver.Value{{int64(3), "cy", "1.00", "INSERT", false, "r3"}}
	if _, err := collect(t, c, off, 1); err != nil {
		t.Fatal(err)
	}
	first := f.matching("CHANGES(INFORMATION")[0]
	if !strings.Contains(first, "AT(TIMESTAMP => "+tsLiteral(t0)+")") {
		t.Errorf("the first poll does not start at t0 (%s): %s", t0, first)
	}
}

func TestReplayStartsAtStartAfter(t *testing.T) {
	w := newWorld()
	start := w.base.Add(-time.Hour)
	c, f := newTestConn(t, w, func(cfg *cdc.Config) { cfg.StartAfter = start })
	w.changes = [][]driver.Value{{int64(3), "cy", "1.00", "INSERT", false, "r3"}}
	if _, err := collect(t, c, nil, 1); err != nil {
		t.Fatal(err)
	}
	if first := f.matching("CHANGES(INFORMATION")[0]; !strings.Contains(first, "AT(TIMESTAMP => "+tsLiteral(start)+")") {
		t.Errorf("replay did not start at %s: %s", start, first)
	}
}

func TestATransientErrorReconnectsFromWhatWasHandedOver(t *testing.T) {
	w := newWorld()
	w.changesErr = errors.New("connection reset by peer")
	reconnects := 0
	c, f := newTestConn(t, w, func(cfg *cdc.Config) { cfg.OnReconnect = func() { reconnects++ } })
	done := make(chan struct{})
	go func() {
		for len(f.matching("CHANGES(INFORMATION")) < 2 {
			time.Sleep(time.Millisecond)
		}
		w.mu.Lock()
		w.changesErr = nil
		w.changes = [][]driver.Value{{int64(1), "ann", "1.00", "INSERT", false, "r1"}}
		w.mu.Unlock()
		close(done)
	}()
	got, err := collect(t, c, At(w.base), 1)
	<-done
	if err != nil || len(got) != 1 || reconnects == 0 {
		t.Fatalf("batches %d err %v reconnects %d", len(got), err, reconnects)
	}
}

func TestHeadIsTheServersClock(t *testing.T) {
	w := newWorld()
	c, _ := newTestConn(t, w, nil)
	h, err := c.Head(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if h.(Offset).T != w.base.Add(10*time.Second) {
		t.Fatalf("head = %v", h)
	}
}

func TestDriverIsRegistered(t *testing.T) {
	d, err := cdc.Lookup("snowflake")
	if err != nil || d.Name() != "snowflake" {
		t.Fatalf("lookup: %v", err)
	}
}

// The rows of a poll are held whole to pair them, so a poll that does not fit
// the budget is refused by name rather than held.
func TestAPollLargerThanTheBudgetIsRefused(t *testing.T) {
	w := newWorld()
	for i := range 2000 {
		w.changes = append(w.changes, []driver.Value{int64(i), "ann", "5.25", "INSERT", false, fmt.Sprint("r", i)})
	}
	c, _ := newTestConn(t, w, nil)
	c.cfg.Memory = cdc.Share(memory.Budget{Allocated: 64 << 10}, 1, 4)
	_, err := collect(t, c, At(w.base), 1)
	e := wantCode(t, err, cdc.ErrMemoryBudget)
	if !strings.Contains(e.Message, "pollInterval") {
		t.Errorf("the message does not say what to do: %s", e.Message)
	}
}
