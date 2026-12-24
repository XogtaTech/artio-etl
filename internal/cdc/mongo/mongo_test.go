package mongo

import (
	"encoding/binary"
	"encoding/hex"
	"github.com/xogtatech/artio-etl/internal/decimal"
	"math"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/frame"
)

func raw(t *testing.T, v any) bson.Raw {
	t.Helper()
	b, err := bson.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return bson.Raw(b)
}

// token builds a resume token the way the server does: 0x82, the cluster time
// big endian, then whatever else orders events inside it.
func token(t *testing.T, secs, inc uint32, tail string) bson.Raw {
	t.Helper()
	b := []byte{0x82}
	b = binary.BigEndian.AppendUint32(b, secs)
	b = binary.BigEndian.AppendUint32(b, inc)
	b = append(b, tail...)
	return raw(t, bson.D{{Key: "_data", Value: strings.ToUpper(hex.EncodeToString(b))}})
}

func proj(t *testing.T, declared map[string]string, keys ...string) *projector {
	t.Helper()
	p, err := newProjector(declared, keys)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func get(p *projector, row []frame.Value, name string) frame.Value {
	for i, c := range p.cols {
		if c.name == name {
			return row[i]
		}
	}
	panic(name)
}

func TestProjectionMapsEveryBSONTypeAndDottedPaths(t *testing.T) {
	oid := bson.NewObjectID()
	when := time.Date(2026, 11, 3, 10, 30, 15, 123_000_000, time.UTC)
	dec, _ := bson.ParseDecimal128("123.45")
	p := proj(t, map[string]string{
		"_id": "string", "n32": "bigint", "n64": "bigint", "whole": "bigint", "f": "double", "fi": "double",
		"amt": "decimal(10,2)", "amti": "decimal(10,2)", "ok": "boolean", "ts": "timestamp", "d": "date",
		"s": "string", "addr.city": "string", "items.1.sku": "string", "tags": "string", "sub": "string",
		"bin": "string", "gone": "bigint", "nul": "string", "deep.x.y": "bigint",
	}, "_id")
	doc := raw(t, bson.D{
		{Key: "_id", Value: oid}, {Key: "n32", Value: int32(7)}, {Key: "n64", Value: int64(1) << 40}, {Key: "whole", Value: 42.0},
		{Key: "f", Value: 1.5}, {Key: "fi", Value: int32(3)},
		{Key: "amt", Value: dec}, {Key: "amti", Value: int64(5)},
		{Key: "ok", Value: true}, {Key: "ts", Value: when}, {Key: "d", Value: when},
		{Key: "s", Value: "hello"},
		{Key: "addr", Value: bson.D{{Key: "city", Value: "Oslo"}}},
		{Key: "items", Value: bson.A{bson.D{{Key: "sku", Value: "a"}}, bson.D{{Key: "sku", Value: "b"}}}},
		{Key: "tags", Value: bson.A{"x", int32(2)}},
		{Key: "sub", Value: bson.D{{Key: "k", Value: int32(1)}}},
		{Key: "bin", Value: bson.Binary{Subtype: 0, Data: []byte{1, 2, 3}}},
		{Key: "nul", Value: nil},
		{Key: "deep", Value: "not a document"},
	})
	row, err := p.row(doc, nil)
	if err != nil {
		t.Fatal(err)
	}
	check := func(name string, ok bool) {
		t.Helper()
		if !ok {
			t.Errorf("%s = %+v", name, get(p, row, name))
		}
	}
	check("_id", get(p, row, "_id").S == oid.Hex())
	check("n32", get(p, row, "n32").I == 7)
	check("n64", get(p, row, "n64").I == 1<<40)
	check("whole", get(p, row, "whole").I == 42)
	check("f", get(p, row, "f").F == 1.5)
	check("fi", get(p, row, "fi").F == 3)
	check("amt", get(p, row, "amt").I == 12345 && get(p, row, "amt").Scale == 2)
	check("amti", get(p, row, "amti").I == 500)
	check("ok", get(p, row, "ok").B)
	check("ts", get(p, row, "ts").T.Equal(when))
	check("d", get(p, row, "d").T.Equal(time.Date(2026, 11, 3, 0, 0, 0, 0, time.UTC)))
	check("s", get(p, row, "s").S == "hello")
	check("addr.city", get(p, row, "addr.city").S == "Oslo")
	check("items.1.sku", get(p, row, "items.1.sku").S == "b")
	check("tags", get(p, row, "tags").S == `["x",2]`)
	check("sub", get(p, row, "sub").S == `{"k":1}`)
	check("bin", get(p, row, "bin").S == "AQID")
	check("gone", get(p, row, "gone").Null)
	check("nul", get(p, row, "nul").Null)
	check("deep.x.y", get(p, row, "deep.x.y").Null) // a path through a scalar is a missing field
}

func TestProjectionPutsIDFirstAndIsDeterministic(t *testing.T) {
	a := proj(t, map[string]string{"z": "string", "a": "bigint", "_id": "string"}, "_id")
	if got := names(a.fields); strings.Join(got, ",") != "_id,a,z" {
		t.Fatalf("%v", got)
	}
}

func TestTypeMismatchNamesTheIDAndIsTyped(t *testing.T) {
	p := proj(t, map[string]string{"_id": "bigint", "amount": "bigint", "bin": "bigint", "price": "decimal(10,2)",
		"when": "timestamp", "flag": "boolean", "name": "string"}, "_id")
	for _, tc := range []struct {
		name string
		doc  bson.D
		col  string
	}{
		{"string in a bigint", bson.D{{Key: "_id", Value: int64(9)}, {Key: "amount", Value: "12"}}, "amount"},
		{"fractional double in a bigint", bson.D{{Key: "_id", Value: int64(9)}, {Key: "amount", Value: 1.5}}, "amount"},
		{"binary", bson.D{{Key: "_id", Value: int64(9)}, {Key: "bin", Value: bson.Binary{Data: []byte{1}}}}, "bin"},
		{"decimal with too many digits", bson.D{{Key: "_id", Value: int64(9)}, {Key: "price", Value: mustDec(t, "1.005")}}, "price"},
		{"decimal too wide", bson.D{{Key: "_id", Value: int64(9)}, {Key: "price", Value: mustDec(t, "123456789012.00")}}, "price"},
		{"number in a timestamp", bson.D{{Key: "_id", Value: int64(9)}, {Key: "when", Value: int64(5)}}, "when"},
		{"string in a boolean", bson.D{{Key: "_id", Value: int64(9)}, {Key: "flag", Value: "true"}}, "flag"},
		{"number in a declared string", bson.D{{Key: "_id", Value: int64(9)}, {Key: "name", Value: int32(3)}}, "name"},
		{"_id of the wrong type", bson.D{{Key: "_id", Value: "nine"}}, "_id"},
	} {
		_, err := p.row(raw(t, tc.doc), nil)
		if cdc.CodeOf(err) != cdc.ErrTypeMismatch {
			t.Errorf("%s: %v", tc.name, err)
			continue
		}
		msg := err.Error()
		if !strings.Contains(msg, `"`+tc.col+`"`) || !strings.Contains(msg, "_id") {
			t.Errorf("%s: %s does not name the column and the _id", tc.name, msg)
		}
		if tc.col != "_id" && !strings.Contains(msg, "9") {
			t.Errorf("%s: %s does not name the _id value", tc.name, msg)
		}
	}
}

func mustDec(t *testing.T, s string) bson.Decimal128 {
	d, err := bson.ParseDecimal128(s)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func TestDecimalRepresentations(t *testing.T) {
	for _, tc := range []struct {
		in    string
		scale int32
		want  int64
		ok    bool
	}{
		{"0", 2, 0, true}, {"-1.5", 2, -150, true}, {"1E+2", 2, 10000, true}, {"12.500", 2, 1250, true},
		{"0.001", 2, 0, false}, {"NaN", 2, 0, false}, {"Infinity", 2, 0, false},
	} {
		u, err := decimalUnscaled(mustDec(t, tc.in), tc.scale, 18)
		if (err == nil) != tc.ok || (tc.ok && u != decimal.I128(tc.want)) {
			t.Errorf("%s at %d: %v %v", tc.in, tc.scale, u, err)
		}
	}
	// A Decimal128 carries 34 digits; a decimal(38,2) column takes them all.
	u, err := decimalUnscaled(mustDec(t, "1234567890123456789012345678901.23"), 2, 38)
	if err != nil || decimal.FormatWide(u, 2) != "1234567890123456789012345678901.23" {
		t.Errorf("34 digits: %v %v", u, err)
	}
}

func TestUntypedKeyReadsAnyScalarAsText(t *testing.T) {
	p := proj(t, map[string]string{"v": "bigint"}, "_id")
	for _, id := range []any{int32(5), int64(5), "five", bson.NewObjectID(), bson.Binary{Subtype: 4, Data: []byte("0123456789abcdef")}} {
		row, err := p.row(raw(t, bson.D{{Key: "_id", Value: id}}), nil)
		if err != nil || get(p, row, "_id").Null {
			t.Errorf("%T: %v", id, err)
		}
	}
	if _, err := newProjector(map[string]string{"x": "array<string>"}, nil); cdc.CodeOf(err) != cdc.ErrUnsupportedType {
		t.Errorf("array column: %v", err)
	}
}

func TestPositionRoundTripsAndOrders(t *testing.T) {
	a, err := FromToken(token(t, 1000, 3, "\x46\x64\x01"))
	if err != nil {
		t.Fatal(err)
	}
	b, _ := FromToken(token(t, 1000, 3, "\x46\x64\x02")) // same instant, later in the transaction
	c, _ := FromToken(token(t, 1000, 4, "\x46\x64\x00"))
	d, _ := FromToken(token(t, 1001, 0, "\x46\x00"))
	bare := AtTime(bson.Timestamp{T: 1000, I: 3})
	if a.T != 1000 || a.I != 3 {
		t.Fatalf("cluster time %d.%d", a.T, a.I)
	}
	order := []Pos{a, b, bare, c, d}
	for i := range order {
		for j := range order {
			got := order[i].Compare(order[j])
			want := 0
			if i < j {
				want = -1
			} else if i > j {
				want = 1
			}
			if got != want {
				t.Errorf("compare(%d,%d) = %d, want %d", i, j, got, want)
			}
		}
	}
	if !c.Covers(a) || a.Covers(c) || !bare.Covers(b) || b.Covers(bare) {
		t.Error("covers disagrees with order")
	}
	if m := a.Merge(c); m != cdc.Offset(c) {
		t.Errorf("merge = %v", m)
	}
	for _, p := range []Pos{a, b, bare, c, d} {
		o, err := cdc.ParseOffset(cdc.Format(p))
		if err != nil || o.(Pos) != p {
			t.Errorf("%s did not round trip: %v %v", cdc.Format(p), o, err)
		}
	}
	if a.Sequence() != int64(1000)<<32|3 {
		t.Error("sequence")
	}
	for _, bad := range []string{"mongodb:nonsense", "mongodb:1.2", "mongodb:1.2/zz", "mongodb:1.2/" + hex.EncodeToString(raw(t, bson.D{{Key: "x", Value: 1}}))} {
		if _, err := cdc.ParseOffset(bad); cdc.CodeOf(err) != cdc.ErrBadOffset {
			t.Errorf("%q: %v", bad, err)
		}
	}
	// A token that says one cluster time inside another's text is refused.
	if _, err := ParsePos("5.5/" + hex.EncodeToString(a.Token())); err == nil {
		t.Error("mismatched cluster time accepted")
	}
}

// --- decoding recorded events -------------------------------------------------

func newTestDecoder(t *testing.T, images, needBefore bool, keys ...string) (*decoder, *projector) {
	p := proj(t, map[string]string{"_id": "bigint", "name": "string", "qty": "bigint", "sku": "string"}, keys...)
	schema := &cdc.Schema{Table: "shop.orders", Version: 1, Fields: p.fields, Key: keys}
	return newDecoder("shop.orders", p, schema, images, needBefore), p
}

func ev(t *testing.T, op string, secs, inc uint32, tail string, id int64, fields bson.D, extra ...bson.E) bson.Raw {
	d := bson.D{
		{Key: "_id", Value: bson.Raw(token(t, secs, inc, tail))},
		{Key: "operationType", Value: op},
		{Key: "clusterTime", Value: bson.Timestamp{T: secs, I: inc}},
		{Key: "wallTime", Value: time.UnixMilli(int64(secs)*1000 + 250)},
		{Key: "ns", Value: bson.D{{Key: "db", Value: "shop"}, {Key: "coll", Value: "orders"}}},
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: id}}},
	}
	if fields != nil {
		d = append(d, bson.E{Key: "fullDocument", Value: append(bson.D{{Key: "_id", Value: id}}, fields...)})
	}
	d = append(d, extra...)
	return raw(t, d)
}

func txn(n int64) []bson.E {
	return []bson.E{{Key: "lsid", Value: bson.D{{Key: "id", Value: bson.Binary{Subtype: 4, Data: []byte("0123456789abcdef")}}}}, {Key: "txnNumber", Value: n}}
}

func TestEventsOutsideATransactionAreOneTransactionEach(t *testing.T) {
	d, _ := newTestDecoder(t, false, false, "_id")
	var txs []cdc.Tx
	for _, e := range []bson.Raw{
		ev(t, "insert", 100, 1, "\x01", 1, bson.D{{Key: "name", Value: "a"}, {Key: "qty", Value: int32(1)}}),
		ev(t, "update", 100, 2, "\x01", 1, bson.D{{Key: "name", Value: "a"}, {Key: "qty", Value: int32(2)}}),
		ev(t, "delete", 100, 3, "\x01", 1, nil),
	} {
		out, err := d.feed(e)
		if err != nil {
			t.Fatal(err)
		}
		txs = append(txs, out...)
	}
	if len(txs) != 3 || d.pending() {
		t.Fatalf("%d transactions, pending %v", len(txs), d.pending())
	}
	ops := []cdc.Op{txs[0].Changes[0].Op, txs[1].Changes[0].Op, txs[2].Changes[0].Op}
	if ops[0] != cdc.Insert || ops[1] != cdc.Update || ops[2] != cdc.Delete {
		t.Errorf("%v", ops)
	}
	del := txs[2].Changes[0]
	if del.Key[0].I != 1 || del.Before == nil || del.Before[0].I != 1 {
		t.Errorf("a delete's key and old row: %+v", del)
	}
	if txs[1].Changes[0].After[2].I != 2 {
		t.Error("update after")
	}
	if txs[0].CommitTime.UnixMilli() != 100_250 {
		t.Errorf("commit time %v", txs[0].CommitTime)
	}
	if txs[2].End.(Pos).I != 3 || txs[2].Changes[0].Source.Position != txs[2].End {
		t.Error("position")
	}
}

func TestATransactionsEventsAreOneTxClosedByTheNextEventOrSilence(t *testing.T) {
	d, _ := newTestDecoder(t, false, false, "_id")
	// A transaction of three events, then a plain insert, then another transaction, then silence.
	feed := func(e bson.Raw) []cdc.Tx {
		out, err := d.feed(e)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	f := func(q int32) bson.D { return bson.D{{Key: "name", Value: "t"}, {Key: "qty", Value: q}} }
	for i := int64(1); i <= 3; i++ {
		if out := feed(ev(t, "insert", 200, 5, "\x01"+string(rune('a'+i)), i, f(1), txn(7)...)); len(out) != 0 {
			t.Fatalf("a transaction was cut after event %d", i)
		}
	}
	if !d.pending() {
		t.Fatal("not pending")
	}
	out := feed(ev(t, "insert", 201, 1, "\x01", 10, f(2)))
	if len(out) != 2 {
		t.Fatalf("%d transactions", len(out))
	}
	if len(out[0].Changes) != 3 || out[0].ID != 7 {
		t.Errorf("the transaction: %d changes, id %d", len(out[0].Changes), out[0].ID)
	}
	if e := out[0].End.(Pos); e.T != 200 || !strings.HasSuffix(string(e.data), "\x01d") {
		t.Errorf("a transaction ends at its last event's token: %x", e.data)
	}
	for _, c := range out[0].Changes {
		if c.Source.Position != out[0].End {
			t.Error("a change's position is not its transaction's end")
		}
	}
	if len(out[1].Changes) != 1 {
		t.Error("the plain insert")
	}
	// Two transactions that share a session and differ in number are two.
	feed(ev(t, "insert", 300, 1, "\x01a", 20, f(1), txn(8)...))
	two := feed(ev(t, "insert", 301, 1, "\x01a", 21, f(1), txn(9)...))
	if len(two) != 1 || len(two[0].Changes) != 1 {
		t.Fatalf("transactions 8 and 9 were merged: %d", len(two))
	}
	if last, err := d.flush(); err != nil || len(last) != 1 || last[0].ID != 9 || d.pending() {
		t.Errorf("flush: %+v", last)
	}
}

func TestABadEventInATransactionDeliversNoPartOfIt(t *testing.T) {
	d, _ := newTestDecoder(t, false, false, "_id")
	ok := bson.D{{Key: "name", Value: "t"}, {Key: "qty", Value: int32(1)}}
	bad := bson.D{{Key: "name", Value: "t"}, {Key: "qty", Value: "many"}}
	if _, err := d.feed(ev(t, "insert", 200, 5, "\x01a", 1, ok, txn(7)...)); err != nil {
		t.Fatal(err)
	}
	out, err := d.feed(ev(t, "insert", 200, 5, "\x01b", 2, bad, txn(7)...))
	if cdc.CodeOf(err) != cdc.ErrTypeMismatch || len(out) != 0 || d.pending() {
		t.Fatalf("%v %v pending=%v", out, err, d.pending())
	}
	if !strings.Contains(err.Error(), "_id 2") {
		t.Errorf("the error does not name the _id: %v", err)
	}
}

func TestDropRenameAndInvalidateStopTheStreamAfterWhatPrecededThem(t *testing.T) {
	for op, code := range map[string]string{"drop": cdc.ErrCollectionDropped, "dropDatabase": cdc.ErrCollectionDropped,
		"rename": cdc.ErrStreamInvalidated, "invalidate": cdc.ErrStreamInvalidated} {
		d, _ := newTestDecoder(t, false, false, "_id")
		f := bson.D{{Key: "name", Value: "t"}, {Key: "qty", Value: int32(1)}}
		if _, err := d.feed(ev(t, "insert", 200, 5, "\x01a", 1, f, txn(7)...)); err != nil {
			t.Fatal(err)
		}
		out, err := d.feed(raw(t, bson.D{{Key: "_id", Value: token(t, 201, 0, "\x01")}, {Key: "operationType", Value: op}}))
		if cdc.CodeOf(err) != code {
			t.Errorf("%s: %v", op, err)
		}
		if len(out) != 1 || len(out[0].Changes) != 1 {
			t.Errorf("%s: the transaction before it was not handed over: %v", op, out)
		}
	}
}

func TestUpdateOfADocumentDeletedBeforeTheLookupCarriesNothing(t *testing.T) {
	d, _ := newTestDecoder(t, false, false, "_id")
	out, err := d.feed(ev(t, "update", 100, 2, "\x01", 1, nil))
	if err != nil || len(out) != 0 {
		t.Fatalf("%v %v", out, err)
	}
}

func TestBeforeImagesGiveTheOldRowAndAChangedKey(t *testing.T) {
	d, _ := newTestDecoder(t, true, true, "sku")
	before := bson.E{Key: "fullDocumentBeforeChange", Value: bson.D{{Key: "_id", Value: int64(1)}, {Key: "sku", Value: "old"}, {Key: "qty", Value: int32(1)}}}
	out, err := d.feed(ev(t, "update", 100, 2, "\x01", 1, bson.D{{Key: "sku", Value: "new"}, {Key: "qty", Value: int32(1)}}, before))
	if err != nil || len(out) != 1 {
		t.Fatalf("%v %v", out, err)
	}
	c := out[0].Changes[0]
	if c.Key[0].S != "new" || len(c.OldKey) != 1 || c.OldKey[0].S != "old" || c.Before == nil {
		t.Errorf("%+v", c)
	}
	col, err := cdc.Collapse(out[0].Changes)
	if err != nil || len(col.Finals) != 2 || col.Finals[0].Op != cdc.Delete || col.Finals[1].Op != cdc.Update {
		t.Errorf("a key change is a delete and an upsert: %+v %v", col, err)
	}
	// A delete takes its key from the before-image.
	out, err = d.feed(ev(t, "delete", 101, 1, "\x01", 1, nil,
		bson.E{Key: "fullDocumentBeforeChange", Value: bson.D{{Key: "_id", Value: int64(1)}, {Key: "sku", Value: "new"}}}))
	if err != nil || out[0].Changes[0].Key[0].S != "new" {
		t.Errorf("%v %v", out, err)
	}
	// Without one, a key that is not _id cannot be matched.
	if _, err = d.feed(ev(t, "delete", 102, 1, "\x01", 1, nil)); cdc.CodeOf(err) != cdc.ErrBeforeImageMissing {
		t.Errorf("%v", err)
	}
}

func TestNaNAndHugeValuesNeverBecomeNullSilently(t *testing.T) {
	p := proj(t, map[string]string{"_id": "bigint", "n": "bigint"}, "_id")
	for _, x := range []float64{math.NaN(), math.Inf(1), 1e30} {
		if _, err := p.row(raw(t, bson.D{{Key: "_id", Value: int64(1)}, {Key: "n", Value: x}}), nil); cdc.CodeOf(err) != cdc.ErrTypeMismatch {
			t.Errorf("%v: %v", x, err)
		}
	}
}
