package changetable

import (
	"context"
	"io"
	"log/slog"
	"math/big"
	"strings"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/frame"
)

func opts(kv ...string) cdc.Options {
	o := cdc.Options{}
	for i := 0; i+1 < len(kv); i += 2 {
		o[kv[i]] = kv[i+1]
	}
	return o
}

func TestDB2LayoutIsPreset(t *testing.T) {
	l, err := resolveLayout(opts(OptLayout, "db2-sqlrep"))
	if err != nil {
		t.Fatal(err)
	}
	if !l.db2 || l.opCol != "IBMSNAP_OPERATION" || l.seqCol != "IBMSNAP_COMMITSEQ" || l.txCol != "IBMSNAP_COMMITSEQ" ||
		l.orderCol != "IBMSNAP_INTENTSEQ" || l.tsCol != "IBMSNAP_LOGMARKER" || l.changeTable != "" {
		t.Errorf("preset = %+v", l)
	}
	for code, want := range map[string]opClass{"I": classInsert, "U": classUpdate, "D": classDelete} {
		if got, ok := l.classify(code); !ok || got != want {
			t.Errorf("%s = %v %v", code, got, ok)
		}
	}
	if _, ok := l.classify("X"); ok {
		t.Error("an unmapped code classified")
	}
	// A field of the document overrides the preset.
	l, err = resolveLayout(opts(OptLayout, "db2-sqlrep", OptSeqColumn, "MYSEQ", OptBeforePrefix, "X"))
	if err != nil || l.seqCol != "MYSEQ" || l.beforePrefix != "X" || l.txCol != "IBMSNAP_COMMITSEQ" {
		t.Errorf("override = %+v %v", l, err)
	}
}

func TestGenericLayoutNeedsItsFieldsAndMapsOps(t *testing.T) {
	full := opts(OptLayout, "generic", OptChangeTable, "audit.orders_j", OptOpColumn, "op", OptSeqColumn, "seq",
		OptOpsInsert, EncodeCodes([]string{"1", "2"}), OptOpsUpdate, EncodeCodes([]string{"3"}), OptOpsDelete, EncodeCodes([]string{"4"}))
	l, err := resolveLayout(full)
	if err != nil {
		t.Fatal(err)
	}
	if c, _ := l.classify("2"); c != classInsert {
		t.Error("2 is an insert")
	}
	if c, _ := l.classify(" 4 "); c != classDelete {
		t.Error("4 is a delete")
	}
	for _, drop := range []string{OptChangeTable, OptOpColumn, OptSeqColumn, OptOpsInsert, OptOpsUpdate, OptOpsDelete} {
		o := cdc.Options{}
		for k, v := range full {
			if k != drop {
				o[k] = v
			}
		}
		if _, err := resolveLayout(o); cdc.CodeOf(err) != cdc.ErrOptionMissing {
			t.Errorf("without %s: %v", drop, err)
		}
	}
	if _, err := resolveLayout(opts()); cdc.CodeOf(err) != cdc.ErrOptionMissing {
		t.Errorf("no layout: %v", err)
	}
	if _, err := resolveLayout(opts(OptLayout, "weird")); cdc.CodeOf(err) != cdc.ErrOptionInvalid {
		t.Errorf("bad layout: %v", err)
	}
	// beforeRow needs its code; a code cannot mean two things.
	if _, err := resolveLayout(full.With(OptBeforeRow, "true")); cdc.CodeOf(err) != cdc.ErrOptionMissing {
		t.Errorf("beforeRow without codes: %v", err)
	}
	if _, err := resolveLayout(full.With(OptOpsBefore, EncodeCodes([]string{"2"}))); cdc.CodeOf(err) != cdc.ErrOptionInvalid {
		t.Errorf("dup code: %v", err)
	}
	if _, err := resolveLayout(full.With(OptBeforeRow, "true").With(OptOpsBefore, EncodeCodes([]string{"9"})).With(OptBeforePrefix, "x_")); cdc.CodeOf(err) != cdc.ErrOptionInvalid {
		t.Errorf("both before forms: %v", err)
	}
}

func TestOffsetsRoundTripAndCompare(t *testing.T) {
	for _, p := range []string{"42", "-9223372036854775808", "123456789012345678901234567890", "0x00000000000000010203", "0x", "2026-11-03T10:00:00.123456Z"} {
		o, err := ParseOffset(p)
		if err != nil {
			t.Fatalf("%s: %v", p, err)
		}
		back, err := cdc.ParseOffset(cdc.Format(o))
		if err != nil || cdc.Format(back) != "changetable:"+o.Payload() {
			t.Errorf("%s round trip: %v %v", p, back, err)
		}
	}
	for _, bad := range []string{"", "abc", "0xZZ", "12.5", "2026-13-01"} {
		if _, err := ParseOffset(bad); cdc.CodeOf(err) != cdc.ErrBadOffset {
			t.Errorf("%q: %v", bad, err)
		}
	}
	num := func(s string) Offset { o, _ := ParseOffset(s); return o }
	if num("9").Compare(num("10")) >= 0 || num("-1").Compare(num("0")) >= 0 {
		t.Error("numeric order is numeric, not textual")
	}
	if num("0x0001").Compare(num("0x000000000002")) >= 0 || num("0x0100").Compare(num("0xFF")) <= 0 || num("0x00FF").Compare(num("0xFF")) != 0 {
		t.Error("binary order is big-endian numeric, leading zero bytes aside")
	}
	if num("2026-01-01T00:00:00Z").Compare(num("2026-01-01T00:00:00.5Z")) >= 0 {
		t.Error("timestamp order")
	}
	if !num("5").Covers(num("5")) || num("5").Covers(num("6")) {
		t.Error("covers")
	}
	if num("5").Merge(num("7")).(Offset).Payload() != "7" {
		t.Error("merge")
	}
	if num("5").LagUnit() != LagRows || num("2026-01-01T00:00:00Z").LagUnit() != cdc.LagSeconds {
		t.Error("lag units")
	}
	if a, b := num("0x0A").Sequence(), num("0x0B").Sequence(); a >= b {
		// 63-bit truncation: small values shift away, but ordering never reverses
		if a > b {
			t.Errorf("binary sequence order reversed: %d %d", a, b)
		}
	}
	if num("7").Sequence() != 7 || num("-5").Sequence() != 0 {
		t.Error("numeric sequence")
	}
	if floorOf(kindNum).Compare(num("-9223372036854775807")) >= 0 || floorOf(kindBin).Compare(num("0x00")) > 0 {
		t.Error("floors sit below any value")
	}
}

func TestSequenceKindFromColumnType(t *testing.T) {
	for _, c := range []struct {
		typ   string
		scale int64
		has   bool
		want  kind
		bad   bool
	}{
		{"INT8", 0, false, kindNum, false}, {"BIGINT", 0, false, kindNum, false}, {"NUMERIC", 0, true, kindNum, false},
		{"NUMERIC", 2, true, 0, true}, {"TIMESTAMPTZ", 0, false, kindTime, false}, {"DATETIME2", 0, false, kindTime, false},
		{"BYTEA", 0, false, kindBin, false}, {"VARBINARY", 0, false, kindBin, false}, {"CHAR() FOR BIT DATA", 0, false, kindBin, false},
		{"TEXT", 0, false, 0, true}, {"FLOAT8", 0, false, 0, true},
	} {
		k, err := seqKindOf("s", c.typ, c.scale, c.has)
		if c.bad {
			if cdc.CodeOf(err) != cdc.ErrUnsupportedType {
				t.Errorf("%s: %v", c.typ, err)
			}
			continue
		}
		if err != nil || k != c.want {
			t.Errorf("%s = %v %v", c.typ, k, err)
		}
	}
}

func TestOffsetOfReadsDriverValues(t *testing.T) {
	o, err := offsetOf(kindNum, int64(77))
	if err != nil || o.Payload() != "77" {
		t.Error(o, err)
	}
	if o, err = offsetOf(kindNum, "123456789012345678901234567890.000"); err != nil || o.Payload() != "123456789012345678901234567890" {
		t.Error(o, err)
	}
	if _, err = offsetOf(kindNum, "1.5"); cdc.CodeOf(err) != cdc.ErrBadValue {
		t.Error(err)
	}
	if o, err = offsetOf(kindBin, []byte{0, 1, 2}); err != nil || o.Payload() != "0x000102" {
		t.Error(o, err)
	}
	tm := time.Date(2026, 1, 2, 3, 4, 5, 6000, time.FixedZone("x", 3600))
	if o, err = offsetOf(kindTime, tm); err != nil || o.Payload() != "2026-01-02T02:04:05.000006+00:00" {
		t.Error(o, err)
	}
	if b, ok := numOffset(big.NewInt(5)).bind().(int64); !ok || b != 5 {
		t.Error("bind")
	}
}

// A time offset is written as +00:00; one that ends in Z is from a version
// before v1.7.5, and off MySQL it was already the instant it says.
func TestATimeOffsetSaysWhichFormItIs(t *testing.T) {
	c := testConn(layout{}, nil)
	c.prepared, c.m = true, &meta{cols: []column{{Name: "AT", Type: "TIMESTAMPTZ"}}, seqKind: kindTime}
	for text, legacy := range map[string]bool{"2026-06-01T12:00:00.25Z": true, "2026-06-01T12:00:00.25+00:00": false} {
		o, err := ParseOffset(text)
		if err != nil || o.legacy != legacy {
			t.Fatalf("%s: legacy %v, %v", text, o.legacy, err)
		}
		now, err := c.Rebase(context.Background(), o)
		if err != nil || now.Compare(o) != 0 || now.(Offset).legacy || now.Payload() != "2026-06-01T12:00:00.25+00:00" {
			t.Errorf("%s restated as %v, %v", text, now, err)
		}
	}
}

// ---- schema, before images, the DB2 CD table -------------------------------

func testConn(l layout, declared map[string]string, keys ...string) *conn {
	return &conn{cfg: cdc.Config{Table: "APP.ORDERS", Keys: keys, Declared: declared}, lay: l, dial: dANSI, log: slog.New(slog.NewTextHandler(io.Discard, nil))}
}

// db2CD is the CD table SQL Replication makes for APP.ORDERS (ID, CUSTOMER,
// AMOUNT) registered with before images and the prefix X: the IBMSNAP_*
// housekeeping columns first, then the columns, then the before images.
func db2CD() []column {
	return []column{
		{Name: "IBMSNAP_INTENTSEQ", Type: "BYTEA"}, {Name: "IBMSNAP_OPERATION", Type: "BPCHAR"}, {Name: "IBMSNAP_COMMITSEQ", Type: "BYTEA"},
		{Name: "IBMSNAP_LOGMARKER", Type: "TIMESTAMP"}, {Name: "IBMSNAP_UOWID", Type: "BYTEA"}, {Name: "IBMSNAP_REJ_CODE", Type: "BPCHAR"},
		{Name: "ID", Type: "INT8"}, {Name: "CUSTOMER", Type: "VARCHAR"}, {Name: "AMOUNT", Type: "NUMERIC", Precision: 12, Scale: 2, HasSize: true},
		{Name: "XID", Type: "INT8"}, {Name: "XCUSTOMER", Type: "VARCHAR"}, {Name: "XAMOUNT", Type: "NUMERIC", Precision: 12, Scale: 2, HasSize: true},
	}
}

func TestBuildMetaForADB2CDTable(t *testing.T) {
	l, _ := resolveLayout(opts(OptLayout, "db2-sqlrep", OptChangeTable, "ASN.CDORDERS", OptBeforePrefix, "X"))
	l.baseTable = "APP.ORDERS"
	c := testConn(l, map[string]string{"ID": "bigint", "CUSTOMER": "string"}, "ID")
	m, err := c.buildMeta(db2CD(), nil, 1)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, f := range m.schema.Fields {
		names = append(names, f.Name)
	}
	if strings.Join(names, ",") != "ID,CUSTOMER,AMOUNT" {
		t.Errorf("fields = %v: IBMSNAP_* and the X columns are not the table's", names)
	}
	if !m.hasBefore || m.seqKind != kindBin || m.tx < 0 || m.order < 0 || m.ts < 0 {
		t.Errorf("meta = %+v", m)
	}
	if got := m.schema.Fields[2]; got.Kind != frame.KindDecimal || got.Scale() != 2 {
		t.Errorf("amount = %+v", got)
	}
	want := `SELECT * FROM "ASN"."CDORDERS" WHERE "IBMSNAP_COMMITSEQ" > ? ORDER BY "IBMSNAP_COMMITSEQ", "IBMSNAP_INTENTSEQ"`
	// A row's columns are at their positions in the table.
	if m.seq != 2 || m.op != 1 || m.tx != 2 || m.ts != 3 || len(m.data) != 3 || m.data[0] != 6 || m.before[0] != 9 || m.before[2] != 11 {
		t.Errorf("positions: seq %d op %d tx %d ts %d data %v before %v", m.seq, m.op, m.tx, m.ts, m.data, m.before)
	}
	if m.pollSQL != want {
		t.Errorf("poll sql\n got %s\nwant %s", m.pollSQL, want)
	}
	if m.baseSQL != `SELECT "ID", "CUSTOMER", "AMOUNT" FROM "APP"."ORDERS"` {
		t.Errorf("base sql %s", m.baseSQL)
	}
	// No prefix: the X columns are columns of the table.
	l2, _ := resolveLayout(opts(OptLayout, "db2-sqlrep", OptChangeTable, "ASN.CDORDERS"))
	m2, err := testConn(l2, nil, "ID").buildMeta(db2CD(), nil, 1)
	if err != nil || len(m2.schema.Fields) != 6 || m2.hasBefore {
		t.Errorf("without a prefix: %v %v", m2, err)
	}
}

func TestDeclaredColumnMissingFromTheChangeTable(t *testing.T) {
	l, _ := resolveLayout(opts(OptLayout, "db2-sqlrep", OptChangeTable, "ASN.CDORDERS"))
	_, err := testConn(l, map[string]string{"ID": "bigint", "NOPE": "string"}, "ID").buildMeta(db2CD(), nil, 1)
	if cdc.CodeOf(err) != cdc.ErrColumnNotFound || !strings.Contains(err.Error(), "NOPE") {
		t.Errorf("%v", err)
	}
	_, err = testConn(l, map[string]string{"id": "bigint"}, "id").buildMeta(db2CD(), nil, 1)
	if cdc.CodeOf(err) != cdc.ErrColumnNotFound || !strings.Contains(err.Error(), "spelled ID") {
		t.Errorf("a case mismatch names the spelling: %v", err)
	}
	// A missing control column is the same code.
	cols := db2CD()
	cols = append(cols[:1], cols[2:]...) // drops IBMSNAP_OPERATION
	if _, err = testConn(l, nil, "ID").buildMeta(cols, nil, 1); cdc.CodeOf(err) != cdc.ErrColumnNotFound {
		t.Errorf("no operation column: %v", err)
	}
}

func TestSchemaEvolutionIsDetected(t *testing.T) {
	l, _ := resolveLayout(opts(OptLayout, "db2-sqlrep", OptChangeTable, "ASN.CDORDERS", OptBeforePrefix, "X"))
	c := testConn(l, map[string]string{"ID": "bigint", "CUSTOMER": "string"}, "ID")
	old, _ := c.buildMeta(db2CD(), nil, 1)

	added := append(db2CD(), column{Name: "NOTE", Type: "VARCHAR"})
	fresh, err := c.buildMeta(added, nil, 2)
	if err != nil {
		t.Fatal(err)
	}
	if changed, err := c.diffMeta(old, fresh); err != nil || !changed {
		t.Errorf("a new column: %v %v", changed, err)
	}
	// onNewColumn ignore: the baseline fixes the columns.
	fresh, _ = c.buildMeta(added, map[string]bool{"ID": true, "CUSTOMER": true, "AMOUNT": true}, 2)
	if changed, err := c.diffMeta(old, fresh); err != nil || changed {
		t.Errorf("an ignored column: %v %v", changed, err)
	}
	// A type change stops the stream.
	retyped := db2CD()
	retyped[7].Type = "INT8"
	fresh, _ = c.buildMeta(retyped, nil, 2)
	if _, err := c.diffMeta(old, fresh); cdc.CodeOf(err) != cdc.ErrTypeChanged {
		t.Errorf("a type change: %v", err)
	}
	// A dropped column the block does not project is a new schema version; a
	// dropped one it does is refused (conn.refresh checks that before building).
	noAmount := append(db2CD()[:8:8], db2CD()[9:11]...)
	fresh, err = c.buildMeta(noAmount, nil, 2)
	if err != nil {
		t.Fatal(err)
	}
	if changed, err := c.diffMeta(old, fresh); err != nil || !changed {
		t.Errorf("an unprojected column dropped: %v %v", changed, err)
	}
}

func TestPrefixAndSeparateRowBeforeImages(t *testing.T) {
	schema := &cdc.Schema{Table: "t", Version: 1, Key: []string{"id"},
		Fields: []frame.Field{{Name: "id", Kind: frame.KindInt}, {Name: "v", Kind: frame.KindString}}}
	row := func(id int64, v string) []frame.Value { return []frame.Value{frame.Int(id), frame.Str(v)} }
	seq := func(n string) Offset { o, _ := ParseOffset(n); return o }

	// Prefix form: the update row carries its own before image.
	a := newAssembler("t", schema, true)
	var txs []*cdc.Tx
	feed := func(r changeRow) {
		tx, err := a.add(r)
		if err != nil {
			t.Fatal(err)
		}
		if tx != nil {
			txs = append(txs, tx)
		}
	}
	feed(changeRow{Seq: seq("1"), Tx: "A", Class: classInsert, Values: row(1, "a")})
	feed(changeRow{Seq: seq("2"), Tx: "A", Class: classUpdate, Values: row(2, "b"), Before: row(1, "a")}) // key moves 1 -> 2
	feed(changeRow{Seq: seq("3"), Tx: "B", Class: classDelete, Values: row(2, "b")})
	if tx, _ := a.flush(); tx != nil {
		txs = append(txs, tx)
	}
	if len(txs) != 2 || len(txs[0].Changes) != 2 || len(txs[1].Changes) != 1 {
		t.Fatalf("transactions: %+v", txs)
	}
	up := txs[0].Changes[1]
	if up.Op != cdc.Update || len(up.OldKey) != 1 || up.OldKey[0].I != 1 || up.Key[0].I != 2 || up.Before == nil {
		t.Errorf("update = %+v", up)
	}
	if txs[0].End.Payload() != "2" || txs[1].End.Payload() != "3" {
		t.Errorf("ends %s %s", txs[0].End.Payload(), txs[1].End.Payload())
	}
	if d := txs[1].Changes[0]; d.Op != cdc.Delete || d.Key[0].I != 2 {
		t.Errorf("delete = %+v", d)
	}

	// Separate-row form: the old image is a row of its own.
	a = newAssembler("t", schema, true)
	txs = nil
	feed(changeRow{Seq: seq("5"), Tx: "C", Class: classBefore, Values: row(7, "old")})
	feed(changeRow{Seq: seq("5"), Tx: "C", Class: classUpdate, Values: row(7, "new")})
	if tx, _ := a.flush(); tx != nil {
		txs = append(txs, tx)
	}
	if len(txs) != 1 || len(txs[0].Changes) != 1 || txs[0].Changes[0].Op != cdc.Update || txs[0].Changes[0].Before[1].S != "old" || txs[0].Changes[0].After[1].S != "new" {
		t.Fatalf("two-row update: %+v", txs)
	}
	// An old image with no new image is a protocol error.
	a = newAssembler("t", schema, true)
	if _, err := a.add(changeRow{Seq: seq("6"), Tx: "D", Class: classBefore, Values: row(1, "x")}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.flush(); cdc.CodeOf(err) != cdc.ErrProtocol {
		t.Errorf("orphan before image: %v", err)
	}
}

func TestGroupingNeverSplitsATransactionOrASequenceValue(t *testing.T) {
	schema := &cdc.Schema{Table: "t", Version: 1, Key: []string{"id"}, Fields: []frame.Field{{Name: "id", Kind: frame.KindInt}}}
	seq := func(n string) Offset { o, _ := ParseOffset(n); return o }
	r := func(s, tx string, id int64) changeRow {
		return changeRow{Seq: seq(s), Tx: tx, Class: classInsert, Values: []frame.Value{frame.Int(id)}}
	}
	collect := func(hasTx bool, rows ...changeRow) []*cdc.Tx {
		a := newAssembler("t", schema, hasTx)
		var out []*cdc.Tx
		for _, row := range rows {
			tx, err := a.add(row)
			if err != nil {
				t.Fatal(err)
			}
			if tx != nil {
				out = append(out, tx)
			}
		}
		if tx, _ := a.flush(); tx != nil {
			out = append(out, tx)
		}
		return out
	}
	// A txColumn groups rows whose sequence values differ.
	got := collect(true, r("1", "A", 1), r("2", "A", 2), r("3", "A", 3), r("4", "B", 4))
	if len(got) != 2 || len(got[0].Changes) != 3 || got[0].End.Payload() != "3" {
		t.Errorf("by tx: %d groups", len(got))
	}
	// With no txColumn one row is one transaction; rows that share a sequence
	// value stay together, because the offset is that value.
	got = collect(false, r("1", "", 1), r("2", "", 2), r("2", "", 3), r("3", "", 4))
	if len(got) != 3 || len(got[1].Changes) != 2 {
		t.Errorf("by seq: %d groups", len(got))
	}
	// Rows of one tx that are not consecutive: refused, not guessed.
	a := newAssembler("t", schema, true)
	for _, row := range []changeRow{r("1", "A", 1), r("2", "B", 2)} {
		if _, err := a.add(row); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := a.add(r("3", "A", 3)); cdc.CodeOf(err) != cdc.ErrProtocol {
		t.Errorf("interleaved: %v", err)
	}
}

func TestDistanceIsZeroExactlyWhenEqual(t *testing.T) {
	c := &conn{}
	n := func(s string) Offset { o, _ := ParseOffset(s); return o }
	if c.Distance(n("5"), n("5")) != 0 || c.Distance(n("6"), n("5")) != 0 || c.Distance(n("5"), n("9")) != 4 {
		t.Error("numeric distance")
	}
	if c.Distance(n("2026-01-01T00:00:00Z"), n("2026-01-01T00:01:00Z")) != 60 || c.Distance(n("2026-01-01T00:00:00Z"), n("2026-01-01T00:00:00.1Z")) != 1 {
		t.Error("seconds")
	}
	if c.Distance(n("0x01"), n("0x02")) != 1 {
		t.Error("binary distance is at least 1 when behind")
	}
	c.pending, c.pendingFrom = 42, n("0x01")
	if c.Distance(n("0x01"), n("0x09")) != 42 {
		t.Error("pending rows cached at Head")
	}
}

func TestToValue(t *testing.T) {
	d := frame.DecimalField("a", 12, 2)
	if v, err := toValue("12.50", d, "NUMERIC"); err != nil || v.Null {
		t.Error(v, err)
	}
	if v, err := toValue([]byte("42"), frame.Field{Name: "i", Kind: frame.KindInt}, "INT"); err != nil || v.I != 42 {
		t.Error(v, err)
	}
	if v, err := toValue(nil, frame.Field{Name: "i", Kind: frame.KindInt}, "INT"); err != nil || !v.Null {
		t.Error(v, err)
	}
	if _, err := toValue(struct{}{}, frame.Field{Name: "i", Kind: frame.KindInt}, "INT"); cdc.CodeOf(err) != cdc.ErrBadValue {
		t.Error(err)
	}
	if _, err := fieldFor("t", column{Name: "b", Type: "BYTEA"}, ""); cdc.CodeOf(err) != cdc.ErrUnsupportedType {
		t.Error("binary without a declaration is refused")
	}
}

func TestRetentionDetection(t *testing.T) {
	n := func(s string) Offset { o, _ := ParseOffset(s); return o }
	for _, c := range []struct {
		offset, lowest string
		want           bool
	}{
		{"100", "101", false},       // the next row is the oldest one held: nothing is missing
		{"100", "40", false},        // rows before the offset are held too
		{"100", "250", true},        // 101..249 were pruned
		{"100", "102", true},        // 101 was pruned (or a gap: see the doc)
		{"0x0100", "0x0900", false}, // binary: no next value to compare with
		{"2026-01-01T00:00:00Z", "2026-02-01T00:00:00Z", false},
	} {
		if got := pruned(n(c.offset), n(c.lowest)); got != c.want {
			t.Errorf("offset %s, lowest %s: pruned = %v, want %v", c.offset, c.lowest, got, c.want)
		}
	}
}
