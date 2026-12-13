package mysql

import (
	"math"
	"testing"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/frame"
)

func TestUnsignedIntegersAreWidenedAtTheirOwnWidth(t *testing.T) {
	for _, tc := range []struct {
		raw  any
		d    colDesc
		want int64
	}{
		{int8(-6), colDesc{Kind: "tinyint", Unsigned: true}, 250},
		{int8(-6), colDesc{Kind: "tinyint"}, -6},
		{int16(-300), colDesc{Kind: "smallint", Unsigned: true}, 65236},
		{int32(-1), colDesc{Kind: "mediumint", Unsigned: true}, 16777215},
		{int32(-70000), colDesc{Kind: "mediumint"}, -70000},
		{int32(-1), colDesc{Kind: "int", Unsigned: true}, 4294967295},
		{int64(-5), colDesc{Kind: "bigint"}, -5},
		{int(2026), colDesc{Kind: "year"}, 2026},
	} {
		v, err := normalLog(tc.raw, tc.d)
		if err != nil || v != any(tc.want) {
			t.Errorf("%v as %+v: %v %v, want %d", tc.raw, tc.d, v, err, tc.want)
		}
	}
	// bigint unsigned above int64 is a uint64, which a bigint field refuses and a string carries.
	v, _ := normalLog(int64(-1), colDesc{Name: "bu", Kind: "bigint", Unsigned: true})
	if v != any(uint64(math.MaxUint64)) {
		t.Fatalf("got %v", v)
	}
	if _, err := coerce(v, frame.Field{Name: "bu", Kind: frame.KindInt}, colDesc{Name: "bu"}, "d.t"); cdc.CodeOf(err) != cdc.ErrValueOutOfRange {
		t.Errorf("got %v", err)
	}
	if s, err := coerce(v, frame.Field{Name: "bu", Kind: frame.KindString}, colDesc{}, "d.t"); err != nil || s.S != "18446744073709551615" {
		t.Errorf("got %v %v", s, err)
	}
	// ...and the query side agrees.
	q, _ := normalQuery([]byte("18446744073709551615"), colDesc{Kind: "bigint", Unsigned: true})
	if q != v {
		t.Errorf("query side %v", q)
	}
	if q, _ := normalQuery([]byte("5"), colDesc{Kind: "bigint", Unsigned: true}); q != any(int64(5)) {
		t.Errorf("small unsigned: %v", q)
	}
}

func TestEnumSetBitAndCharsets(t *testing.T) {
	e := colDesc{Kind: "enum", Enum: []string{"a", "b", "c"}}
	if v, _ := normalLog(int64(2), e); v != "b" {
		t.Error(v)
	}
	if v, _ := normalLog(int64(0), e); v != "" {
		t.Error("enum 0 is the empty string")
	}
	s := colDesc{Kind: "set", Enum: []string{"x", "y", "z"}}
	if v, _ := normalLog(int64(5), s); v != "x,z" {
		t.Error(v)
	}
	if v, _ := normalLog(int64(0), s); v != "" {
		t.Error(v)
	}
	if v, _ := normalLog([]byte{0x63, 0x61, 0x66, 0xe9}, colDesc{Kind: "string", Charset: "latin1"}); v != "café" {
		t.Errorf("latin1: %v", v)
	}
	if v, _ := normalLog("€", colDesc{Kind: "string", Charset: "utf8mb4"}); v != "€" {
		t.Errorf("utf8: %v", v)
	}
	if v, _ := normalLog([]byte{0x80}, colDesc{Kind: "string", Charset: "latin1"}); v != "€" {
		t.Errorf("cp1252 euro: %v", v)
	}
	if v, _ := normalLog([]byte("{\"a\": 1,  \"b\": [1, 2]}"), colDesc{Kind: "json"}); v != `{"a":1,"b":[1,2]}` {
		t.Errorf("json: %v", v)
	}
	if v, _ := normalQuery([]byte{0x0a, 0xaa}, colDesc{Kind: "bit", Prec: 12}); v != any(int64(2730)) {
		t.Errorf("bit: %v", v)
	}
	if err := checkCharset("d.t", colDesc{Name: "x", Kind: "string", Charset: "sjis"}); cdc.CodeOf(err) != cdc.ErrCharset {
		t.Errorf("sjis: %v", err)
	}
	if err := checkCharset("d.t", colDesc{Name: "x", Kind: "string", Charset: "utf8mb4"}); err != nil {
		t.Error(err)
	}
}

func TestTemporalValues(t *testing.T) {
	f := frame.Field{Kind: frame.KindTimestamp}
	if v := parseTemporal("2026-11-03 12:34:56.123456", f); v.Null || v.T.UnixMicro()%1_000_000 != 123456 || v.T.Location().String() != "UTC" {
		t.Errorf("%v", v)
	}
	if v := parseTemporal("0000-00-00 00:00:00", f); !v.Null {
		t.Error("a zero date is null")
	}
	if v := parseTemporal("2026-00-10", frame.Field{Kind: frame.KindDate}); !v.Null {
		t.Error("a date with a zero month is null")
	}
	if v := parseTemporal("2026-11-03", frame.Field{Kind: frame.KindDate}); v.Null || v.T.Day() != 3 {
		t.Errorf("%v", v)
	}
}

func TestFieldMapping(t *testing.T) {
	for _, tc := range []struct {
		d    colDesc
		want frame.Kind
	}{
		{colDesc{Kind: "int"}, frame.KindInt}, {colDesc{Kind: "decimal", Prec: 10, Scale: 2}, frame.KindDecimal},
		{colDesc{Kind: "decimal", Prec: 30, Scale: 5}, frame.KindDecimal}, {colDesc{Kind: "float"}, frame.KindFloat},
		{colDesc{Kind: "timestamp"}, frame.KindTimestamp}, {colDesc{Kind: "datetime"}, frame.KindTimestamp},
		{colDesc{Kind: "date"}, frame.KindDate}, {colDesc{Kind: "time"}, frame.KindString}, {colDesc{Kind: "json"}, frame.KindString},
		{colDesc{Kind: "binary"}, frame.KindString}, {colDesc{Kind: "bit", Prec: 8}, frame.KindInt}, {colDesc{Kind: "year"}, frame.KindInt},
	} {
		if got := fieldFor(tc.d, "").Kind; got != tc.want {
			t.Errorf("%+v -> %v, want %v", tc.d, got, tc.want)
		}
	}
	if f := fieldFor(colDesc{Name: "x", Kind: "int"}, "string"); f.Kind != frame.KindString {
		t.Error("a declared type wins")
	}
	if (colDesc{Kind: "int"}).typeKey() == (colDesc{Kind: "int", Unsigned: true}).typeKey() {
		t.Error("signedness is part of the type")
	}
	if (colDesc{Kind: "decimal", Prec: 10, Scale: 2}).typeKey() == (colDesc{Kind: "decimal", Prec: 12, Scale: 2}).typeKey() {
		t.Error("decimal precision is part of the type")
	}
}
