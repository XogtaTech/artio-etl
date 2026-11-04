package postgres

import (
	"bufio"
	"encoding/hex"
	"github.com/jackc/pglogrepl"
	"os"
	"testing"

	"github.com/xogtatech/snook-etl/internal/cdc"
	"github.com/xogtatech/snook-etl/internal/frame"
)

// session.hex is a pgoutput session recorded from a live Postgres 16 with
// pg_logical_slot_get_binary_changes: an insert, an insert into a table the
// decoder does not follow, a non-key update, a key-changing update, a
// three-statement transaction, an ADD COLUMN followed by an insert, and a
// truncate. One message per line, hex.
func recorded(t *testing.T) [][]byte {
	t.Helper()
	f, err := os.Open("testdata/session.hex")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var out [][]byte
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		b, err := hex.DecodeString(sc.Text())
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, b)
	}
	return out
}

func replay(t *testing.T, d *decoder) []*committed {
	t.Helper()
	var txs []*committed
	for _, m := range recorded(t) {
		c, err := d.handle(m)
		if err != nil {
			t.Fatalf("handle: %v", err)
		}
		if c != nil {
			txs = append(txs, c)
		}
	}
	return txs
}

func TestRecordedSessionDecodesToTransactions(t *testing.T) {
	d := newDecoder("public.rec_t", nil, []string{"id"})
	txs := replay(t, d)
	// insert; non-key update; key update; the 3-statement tx; insert after
	// ADD COLUMN; truncate. The insert into rec_other produces no transaction
	// for this table.
	if len(txs) != 6 {
		t.Fatalf("%d transactions, want 6", len(txs))
	}
	ins := txs[0].tx.Changes[0]
	if ins.Op != cdc.Insert || len(ins.After) != 8 {
		t.Fatalf("first change %v with %d values", ins.Op, len(ins.After))
	}
	// Types: bigint, text, int, numeric(10,2) as an exact decimal, bool, date,
	// timestamptz.
	f := ins.Schema.Fields
	want := []frame.Kind{frame.KindInt, frame.KindString, frame.KindInt, frame.KindDecimal, frame.KindBool, frame.KindDate, frame.KindTimestamp, frame.KindString}
	for i, k := range want {
		if f[i].Kind != k {
			t.Errorf("column %s is %v, want %v", f[i].Name, f[i].Kind, k)
		}
	}
	if f[3].Scale() != 2 || f[3].Precision() != 10 {
		t.Errorf("price is decimal(%d,%d)", f[3].Precision(), f[3].Scale())
	}
	if got := ins.After[3]; got.I != 1250 || got.Scale != 2 {
		t.Errorf("price = %d at scale %d, want 1250 at 2", got.I, got.Scale)
	}
	if !ins.After[4].B || ins.After[1].S != "ann" || ins.After[2].I != 3 {
		t.Errorf("row misread: %+v", ins.After)
	}
	if ts := ins.After[6]; ts.Null || ts.T.UTC().Format("2006-01-02T15:04:05.000000Z") != "2026-01-02T03:04:05.123456Z" {
		t.Errorf("timestamptz = %v", ts.T)
	}
	if !ins.After[7].Null {
		t.Error("a null column was not null")
	}
	if ks, _ := cdc.KeySig(ins.Key); ks == "" {
		t.Error("no key")
	}
	if pos := ins.Source.Position; pos == nil || pos.Driver() != "postgres" {
		t.Errorf("position = %v", pos)
	}

	// Non-key update: same key, no old key.
	up := txs[1].tx.Changes[0]
	if up.Op != cdc.Update || len(up.OldKey) != 0 || up.After[2].I != 4 {
		t.Errorf("update misread: op %v oldKey %v after %v", up.Op, up.OldKey, up.After[2])
	}
	// Key update carries the old key.
	mv := txs[2].tx.Changes[0]
	if mv.Op != cdc.Update || len(mv.OldKey) != 1 || mv.OldKey[0].I != 1 || mv.Key[0].I != 2 {
		t.Errorf("key update: old %v new %v", mv.OldKey, mv.Key)
	}
	// One transaction, three statements, in order.
	tx := txs[3].tx
	if len(tx.Changes) != 3 || tx.Changes[0].Op != cdc.Insert || tx.Changes[2].Op != cdc.Delete {
		t.Fatalf("multi-statement tx: %d changes", len(tx.Changes))
	}
	if tx.Changes[2].Key[0].I != 3 {
		t.Errorf("delete key = %v", tx.Changes[2].Key[0])
	}
	// ADD COLUMN: a new schema version with the column appended.
	add := txs[4].tx.Changes[0]
	if add.Schema.Version != 2 || add.Schema.Fields[8].Name != "extra" || add.After[8].S != "hello" {
		t.Errorf("added column: version %d, fields %d", add.Schema.Version, len(add.Schema.Fields))
	}
	if txs[4].schema.Version != 2 || txs[3].schema.Version != 1 {
		t.Errorf("schema versions %d %d", txs[3].schema.Version, txs[4].schema.Version)
	}
	if txs[5].tx.Changes[0].Op != cdc.Truncate {
		t.Errorf("last change %v", txs[5].tx.Changes[0].Op)
	}
	// Ends are strictly increasing.
	for i := 1; i < len(txs); i++ {
		if txs[i].tx.End.Compare(txs[i-1].tx.End) <= 0 {
			t.Errorf("tx %d ends at %v, not after %v", i, txs[i].tx.End, txs[i-1].tx.End)
		}
	}
}

func TestRecordedSessionWithADeclaredTypeWins(t *testing.T) {
	d := newDecoder("public.rec_t", map[string]string{"qty": "string", "price": "double"}, []string{"id"})
	txs := replay(t, d)
	row := txs[0].tx.Changes[0].After
	if row[2].Kind != frame.KindString || row[2].S != "3" {
		t.Errorf("qty declared string read as %+v", row[2])
	}
	if row[3].Kind != frame.KindFloat || row[3].F != 12.5 {
		t.Errorf("price declared double read as %+v", row[3])
	}
}

func TestATypeChangeStopsTheStream(t *testing.T) {
	msgs := recorded(t)
	d := newDecoder("public.rec_t", nil, []string{"id"})
	for _, m := range msgs {
		if _, err := d.handle(m); err != nil {
			t.Fatal(err)
		}
	}
	// The database now says qty was text all along; the next Relation message
	// for the table, which says int, is a change of type.
	d.schema.Fields[2].Kind = frame.KindString
	for _, m := range msgs {
		if _, err := d.handle(m); err != nil {
			if cdc.CodeOf(err) != cdc.ErrTypeChanged {
				t.Fatalf("error %v, want the typed code", err)
			}
			return
		}
	}
	t.Fatal("a column that changed type was accepted")
}

func TestReplicaIdentityRefusals(t *testing.T) {
	cases := []struct {
		name string
		s    cdc.Schema
		need []string
		code string
	}{
		{"nothing", cdc.Schema{Table: "t", Identity: "nothing", Fields: []frame.Field{{Name: "id"}}}, []string{"id"}, cdc.ErrReplicaIdentity},
		{"default without a key", cdc.Schema{Table: "t", Identity: "default", Fields: []frame.Field{{Name: "id"}}}, []string{"id"}, cdc.ErrReplicaIdentity},
		{"key the target does not merge on", cdc.Schema{Table: "t", Identity: "default", IdentityColumns: []string{"id"}, Fields: []frame.Field{{Name: "id"}, {Name: "email"}}}, []string{"email"}, cdc.ErrReplicaIdentity},
		{"missing column", cdc.Schema{Table: "t", Identity: "full", Fields: []frame.Field{{Name: "id"}}}, []string{"nope"}, cdc.ErrColumnNotFound},
		{"full is enough", cdc.Schema{Table: "t", Identity: "full", Fields: []frame.Field{{Name: "id"}, {Name: "email"}}}, []string{"email"}, ""},
		{"key present", cdc.Schema{Table: "t", Identity: "default", IdentityColumns: []string{"id"}, Fields: []frame.Field{{Name: "id"}}}, []string{"id"}, ""},
	}
	for _, c := range cases {
		err := CheckIdentity(&c.s, c.need)
		if got := cdc.CodeOf(err); got != c.code {
			t.Errorf("%s: %v, want code %q", c.name, err, c.code)
		}
	}
}

func TestADroppedKeyColumnStopsTheStream(t *testing.T) {
	d := newDecoder("public.t", nil, []string{"id"})
	prev := &cdc.Schema{Table: "public.t", Version: 1, Key: []string{"id"},
		Fields: []frame.Field{{Name: "id", Kind: frame.KindInt}, {Name: "v", Kind: frame.KindString}}}
	d.schema = prev
	next := &cdc.Schema{Table: "public.t", Fields: []frame.Field{{Name: "v", Kind: frame.KindString}}}
	_, err := d.evolve(prev, relMsg("public", "t", "v"), next)
	if cdc.CodeOf(err) != cdc.ErrKeyDropped {
		t.Fatalf("error %v, want the typed code", err)
	}
}

func TestLSNOffsetsSerialiseAndOrder(t *testing.T) {
	a, err := cdc.ParseOffset("postgres:0/16B3748")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := cdc.ParseOffset("postgres:1/0")
	if cdc.Format(a) != "postgres:0/16B3748" {
		t.Errorf("round trip = %s", cdc.Format(a))
	}
	if !cdc.Less(a, b) || a.Compare(b) >= 0 || b.Compare(a) <= 0 || a.Compare(a) != 0 {
		t.Error("order wrong")
	}
	if !b.Covers(a) || a.Covers(b) || a.Merge(b).Compare(b) != 0 {
		t.Error("covers/merge wrong")
	}
	for _, bad := range []string{"", "postgres:", "0/16B3748", "mysql:1", "postgres:zz"} {
		if _, err := cdc.ParseOffset(bad); err == nil {
			t.Errorf("%q parsed", bad)
		}
	}
	col, val := cdc.WatermarkColumn("postgres"), a.Payload()
	back, ok, err := cdc.FromWatermark(col, val)
	if err != nil || !ok || back.Compare(a) != 0 {
		t.Errorf("watermark round trip: %v %v %v", back, ok, err)
	}
	if _, ok, _ := cdc.FromWatermark("updated_at", "2020"); ok {
		t.Error("a SQL watermark was read as a cdc offset")
	}
}

func relMsg(ns, name string, cols ...string) *pglogrepl.RelationMessage {
	m := &pglogrepl.RelationMessage{Namespace: ns, RelationName: name}
	for _, c := range cols {
		m.Columns = append(m.Columns, &pglogrepl.RelationMessageColumn{Name: c, DataType: 25})
	}
	return m
}
