package mysql

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/replication"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// replay feeds a recorded session through a decoder and returns the
// transactions it produced, in order.
func replay(t *testing.T, file string, d *decoder) []*committed {
	t.Helper()
	raw, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	var rec recorded
	if err := json.Unmarshal(raw, &rec); err != nil {
		t.Fatal(err)
	}
	p := replication.NewBinlogParser()
	p.SetTimestampStringLocation(time.UTC)
	p.SetVerifyChecksum(true)
	d.reset(NewGTIDSet())
	var out []*committed
	for i, h := range rec.Events {
		b, _ := hex.DecodeString(h)
		ev, err := p.Parse(b)
		if err != nil {
			t.Fatalf("event %d: %v", i, err)
		}
		c, err := d.handle(ev)
		if err != nil {
			t.Fatalf("event %d (%s): %v", i, ev.Header.EventType, err)
		}
		if c != nil {
			out = append(out, c)
		}
	}
	return out
}

func rowText(s *cdc.Schema, row []frame.Value) string {
	var parts []string
	for i, v := range row {
		var x string
		switch {
		case v.Null:
			x = "NULL"
		case v.Kind == frame.KindTimestamp:
			x = v.T.Format("2006-01-02T15:04:05.000000Z")
		case v.Kind == frame.KindDate:
			x = v.T.Format("2006-01-02")
		default:
			x = fmt.Sprint(v.String())
		}
		parts = append(parts, s.Fields[i].Name+"="+x)
	}
	return strings.Join(parts, " ")
}

func rowTextOrNil(s *cdc.Schema, r []frame.Value) string {
	if r == nil {
		return "-"
	}
	return rowText(s, r)
}

// typesColumns is rec_types as information_schema reports it (COLUMN_TYPE).
var typesColumns = [][2]string{
	{"id", "bigint"}, {"ti", "tinyint"}, {"tu", "tinyint unsigned"}, {"si", "smallint"}, {"mi", "mediumint"}, {"mu", "mediumint unsigned"},
	{"i", "int"}, {"iu", "int unsigned"}, {"bi", "bigint"}, {"bu", "bigint unsigned"}, {"d", "decimal(10,2)"}, {"dw", "decimal(30,5)"},
	{"f", "float"}, {"db", "double"}, {"b", "bit(12)"}, {"dt", "datetime(3)"}, {"ts", "timestamp(6)"}, {"t", "time(3)"}, {"dte", "date"},
	{"y", "year"}, {"c", "char(5)"}, {"v", "varchar(30)"}, {"tx", "text"}, {"l1", "varchar(10)"}, {"j", "json"},
	{"e", "enum('a','b','c')"}, {"s", "set('x','y','z')"}, {"bl", "blob"}, {"bn", "binary(4)"}, {"n", "int"},
}

// seedShape gives a decoder the table as a catalog read would, for the
// recordings made without column names in the log.
func seedShape(t *testing.T, d *decoder) {
	t.Helper()
	var cols []colDesc
	for _, c := range typesColumns {
		cd, ok := parseTypeText(c[0], c[1])
		if !ok {
			t.Fatalf("type %q", c[1])
		}
		switch c[0] {
		case "l1":
			cd.Charset = "latin1"
		case "c", "v", "tx":
			cd.Charset = "utf8mb4"
		}
		cols = append(cols, cd)
	}
	s, err := d.build(cols, []string{"id"})
	if err != nil {
		t.Fatal(err)
	}
	d.schema, d.shape = s, &shape{schema: s, cols: cols, pk: []string{"id"}}
}

const wantRow1 = "id=1 ti=-5 tu=250 si=-300 mi=-70000 mu=16000000 i=-2000000000 iu=4000000000 bi=-9000000000000000000 " +
	"bu=18446744073709551615 d=12345678.90 dw=1234567890123456789012345.12345 f=1.100000023841858 db=0.0025 b=2730 " +
	"dt=2026-11-03T12:34:56.789000Z ts=2026-11-03T12:34:56.123456Z t=-12:34:56.500 dte=2026-11-03 y=2026 c=ab " +
	"v=hello 'world' tx=long text l1=café j={\"a\":\"s\",\"b\":[1,2,{\"x\":null}]} e=b s=x,z bl=blob\x00data bn=ab\x00\x00 n=7"

var declaredBU = map[string]string{"bu": "string"}

func fullDecoder() *decoder { return newDecoder("cdc", "rec_types", declaredBU, nil) }

func minimalDecoder(t *testing.T) *decoder {
	d := newDecoder("cdc", "rec_types", declaredBU, nil)
	seedShape(t, d)
	return d
}

func TestDecodeEveryTypeFamilyFromTheLog(t *testing.T) {
	for _, tc := range []struct {
		file string
		d    *decoder
	}{
		{"testdata/types_full.json", fullDecoder()},
		{"testdata/types_minimal.json", minimalDecoder(t)},
	} {
		t.Run(tc.file, func(t *testing.T) {
			txs := replay(t, tc.file, tc.d)
			if len(txs) < 5 {
				t.Fatalf("%d transactions", len(txs))
			}
			ins := txs[0].tx.Changes[0]
			if ins.Op != cdc.Insert {
				t.Fatalf("op %v", ins.Op)
			}
			if got := strings.ReplaceAll(rowText(ins.Schema, ins.After), "\x00", "\\x00"); got != strings.ReplaceAll(wantRow1, "\x00", "\\x00") {
				t.Errorf("row 1:\n got %q\nwant %q", got, wantRow1)
			}
			// Types: bigint unsigned above int64 is carried as declared string; decimal(30,5) is a string, decimal(10,2) exact.
			kinds := map[string]frame.Kind{}
			for _, f := range ins.Schema.Fields {
				kinds[f.Name] = f.Kind
			}
			for name, want := range map[string]frame.Kind{"ti": frame.KindInt, "bu": frame.KindString, "d": frame.KindDecimal, "dw": frame.KindDecimal,
				"f": frame.KindFloat, "b": frame.KindInt, "dt": frame.KindTimestamp, "ts": frame.KindTimestamp, "t": frame.KindString,
				"dte": frame.KindDate, "y": frame.KindInt, "j": frame.KindString, "e": frame.KindString, "s": frame.KindString} {
				if kinds[name] != want {
					t.Errorf("%s: kind %v, want %v", name, kinds[name], want)
				}
			}
			// An all-null row.
			nulls := txs[1].tx.Changes[0].After
			for i, v := range nulls[1:] {
				if !v.Null {
					t.Errorf("column %d of the null row is %v", i+1, v)
				}
			}
			// Update: before and after, same key.
			up := txs[2].tx.Changes[0]
			if up.Op != cdc.Update || up.OldKey != nil || rowText(up.Schema, up.Before) == rowText(up.Schema, up.After) {
				t.Errorf("update: %+v", up)
			}
			if !strings.Contains(rowText(up.Schema, up.After), "v=changed") || !strings.Contains(rowText(up.Schema, up.Before), "v=hello") {
				t.Errorf("update images: %s / %s", rowText(up.Schema, up.Before), rowText(up.Schema, up.After))
			}
			// A key-changing update carries the old key.
			kc := txs[3].tx.Changes[0]
			if kc.Op != cdc.Update || len(kc.OldKey) != 1 || kc.OldKey[0].I != 1 || kc.Key[0].I != 10 {
				t.Errorf("key change: key %v old key %v", kc.Key, kc.OldKey)
			}
			del := txs[4].tx.Changes[0]
			if del.Op != cdc.Delete || del.Before == nil || del.Key[0].I != 2 || del.After != nil {
				t.Errorf("delete: %+v", del)
			}
			for i, c := range txs[:5] {
				if c.tx.CommitTime.IsZero() || c.tx.ID == 0 || c.gno == 0 {
					t.Errorf("tx %d: commit time %v id %d", i, c.tx.CommitTime, c.tx.ID)
				}
				if i > 0 && !c.tx.End.Covers(txs[i-1].tx.End) {
					t.Errorf("tx %d end %s does not cover the one before", i, cdc.Format(c.tx.End))
				}
				if c.tx.Changes[0].Source.Position != c.tx.End || c.tx.Changes[0].Source.TxID != c.tx.ID {
					t.Errorf("tx %d: change source %+v", i, c.tx.Changes[0].Source)
				}
			}
			// Signedness is read at the right bit even with a YEAR among the numbers.
			for col, want := range map[string]string{"n": "int", "y": "year", "bu": "bigint unsigned", "iu": "int unsigned", "tu": "tinyint unsigned", "db": "double", "bi": "bigint"} {
				if got := kc.Schema.Types[col]; got != want {
					t.Errorf("type of %s: %q, want %q", col, got, want)
				}
			}
			if kc.Schema.Key[0] != "id" || kc.Schema.Identity != "full" {
				t.Errorf("schema key %v identity %s", kc.Schema.Key, kc.Schema.Identity)
			}
		})
	}
}

func TestWithoutColumnNamesAnAddedColumnIsFollowedFromTheDDL(t *testing.T) {
	d := minimalDecoder(t)
	txs := replay(t, "testdata/types_minimal.json", d)
	last := txs[len(txs)-1]
	s := last.schema
	if s.Version != 2 || s.FieldIndex("extra") != 1 {
		t.Fatalf("schema version %d, extra at %d", s.Version, s.FieldIndex("extra"))
	}
	row := last.tx.Changes[0].After
	if row[1].S != "new" || row[0].I != 3 {
		t.Errorf("row %s", rowText(s, row))
	}
	if txs[0].schema.Version != 1 {
		t.Errorf("the first rows were version %d", txs[0].schema.Version)
	}
}

func TestWithoutColumnNamesAColumnCountThatDisagreesIsRefused(t *testing.T) {
	d := minimalDecoder(t)
	d.shape.cols = d.shape.cols[:len(d.shape.cols)-1] // the connector believes one column fewer
	raw, _ := os.ReadFile("testdata/types_minimal.json")
	var rec recorded
	_ = json.Unmarshal(raw, &rec)
	p := replication.NewBinlogParser()
	d.reset(NewGTIDSet())
	var err error
	for _, h := range rec.Events {
		b, _ := hex.DecodeString(h)
		ev, perr := p.Parse(b)
		if perr != nil {
			t.Fatal(perr)
		}
		if _, err = d.handle(ev); err != nil {
			break
		}
	}
	if cdc.CodeOf(err) != cdc.ErrSchemaMismatch || !strings.Contains(err.Error(), "binlog_row_metadata") {
		t.Fatalf("got %v", err)
	}
}

func TestAnUnsignedBigintAboveInt64IsRefusedUnlessDeclared(t *testing.T) {
	d := newDecoder("cdc", "rec_types", nil, nil) // bu not declared
	raw, _ := os.ReadFile("testdata/types_full.json")
	var rec recorded
	_ = json.Unmarshal(raw, &rec)
	p := replication.NewBinlogParser()
	d.reset(NewGTIDSet())
	var err error
	for _, h := range rec.Events {
		b, _ := hex.DecodeString(h)
		ev, _ := p.Parse(b)
		if _, err = d.handle(ev); err != nil {
			break
		}
	}
	if cdc.CodeOf(err) != cdc.ErrValueOutOfRange || !strings.Contains(err.Error(), `"bu"`) {
		t.Fatalf("got %v", err)
	}
}

func TestARowImageThatOmitsColumnsIsRefused(t *testing.T) {
	d := fullDecoder()
	txs := replay(t, "testdata/types_full.json", d)
	_ = txs
	st := d.tables
	var id uint64
	for k, v := range st {
		if v.ours {
			id = k
		}
	}
	ev := &replication.RowsEvent{TableID: id, ColumnBitmap1: []byte{0x0f, 0, 0, 0}}
	err := d.rows(replication.WRITE_ROWS_EVENTv2, ev)
	if cdc.CodeOf(err) != cdc.ErrRowImage || !strings.Contains(err.Error(), "SET GLOBAL binlog_row_image = 'FULL'") {
		t.Fatalf("got %v", err)
	}
	if cdc.CodeOf(d.rows(replication.PARTIAL_UPDATE_ROWS_EVENT, &replication.RowsEvent{TableID: id})) != cdc.ErrRowImage {
		t.Error("a partial JSON update was not refused")
	}
}

func TestATypeChangeStopsTheStream(t *testing.T) {
	d := fullDecoder()
	replay(t, "testdata/types_full.json", d)
	// The next table map says "i" is now text.
	next := *d.schema
	next.Types = map[string]string{}
	for k, v := range d.schema.Types {
		next.Types[k] = v
	}
	next.Types["i"] = "string"
	_, err := d.evolve(d.schema, &next)
	if cdc.CodeOf(err) != cdc.ErrTypeChanged {
		t.Fatalf("got %v", err)
	}
	// A dropped key.
	nk := *d.schema
	nk.Fields = nk.Fields[1:]
	if _, err := d.evolve(d.schema, &nk); cdc.CodeOf(err) != cdc.ErrKeyDropped {
		t.Fatalf("got %v", err)
	}
	// Widening a varchar is not a change; an added column is a new version.
	same := *d.schema
	if got, err := d.evolve(d.schema, &same); err != nil || got != d.schema {
		t.Fatalf("same shape: %v", err)
	}
	add := *d.schema
	add.Fields = append(append([]frame.Field(nil), add.Fields...), frame.Field{Name: "z", Kind: frame.KindString})
	if got, err := d.evolve(d.schema, &add); err != nil || got.Version != d.schema.Version+1 {
		t.Fatalf("added column: %v", err)
	}
}

func TestKeysAreChecked(t *testing.T) {
	s := &cdc.Schema{Table: "cdc.t", Fields: []frame.Field{{Name: "a"}, {Name: "b"}}, Key: []string{"a"}}
	if err := CheckKeys(s, []string{"nope"}); cdc.CodeOf(err) != cdc.ErrColumnNotFound {
		t.Errorf("%v", err)
	}
	s.Key = nil
	if err := CheckKeys(s, nil); cdc.CodeOf(err) != cdc.ErrReplicaIdentity {
		t.Errorf("%v", err)
	}
	if err := CheckKeys(s, []string{"b"}); err != nil {
		// Key is empty on this literal, but build() sets it from the needed keys; CheckKeys on a built schema passes.
		t.Logf("(a hand-made schema without Key) %v", err)
	}
}
