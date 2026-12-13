package databricks

import (
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/frame"
)

func TestParseType(t *testing.T) {
	for in, want := range map[string]colType{
		"bigint":                  {Base: "bigint", Text: "bigint"},
		"DECIMAL(10,2)":           {Base: "decimal", Precision: 10, Scale: 2, Text: "decimal(10,2)"},
		"decimal(38, 18)":         {Base: "decimal", Precision: 38, Scale: 18, Text: "decimal(38,18)"},
		"decimal":                 {Base: "decimal", Precision: 10, Scale: 0, Text: "decimal(10,0)"},
		"array<int>":              {Base: "array", Text: "array<int>"},
		"struct<a:int, b:string>": {Base: "struct", Text: "struct<a:int, b:string>"},
		"timestamp_ntz":           {Base: "timestamp_ntz", Text: "timestamp_ntz"},
		"varchar(20)":             {Base: "varchar", Text: "varchar(20)"},
	} {
		if got := parseType(in); got != want {
			t.Errorf("%s: got %+v want %+v", in, got, want)
		}
	}
}

func TestFieldMapping(t *testing.T) {
	kind := func(typ, declared string) (frame.Field, error) {
		return fieldFor("main.s.t", "c", parseType(typ), declared)
	}
	for typ, want := range map[string]frame.Kind{
		"tinyint": frame.KindInt, "smallint": frame.KindInt, "int": frame.KindInt, "bigint": frame.KindInt,
		"float": frame.KindFloat, "double": frame.KindFloat,
		"boolean": frame.KindBool, "string": frame.KindString, "varchar(9)": frame.KindString,
		"date": frame.KindDate, "timestamp": frame.KindTimestamp, "timestamp_ntz": frame.KindTimestamp,
		"decimal(10,2)": frame.KindDecimal, "decimal(18,0)": frame.KindDecimal,
		"decimal(19,2)": frame.KindDecimal, "decimal(38,10)": frame.KindDecimal, // up to 38 digits, exactly
	} {
		f, err := kind(typ, "")
		if err != nil || f.Kind != want {
			t.Errorf("%s: %v %v, want %v", typ, f.Kind, err, want)
		}
	}
	f, _ := kind("decimal(10,2)", "")
	if f.Scale() != 2 {
		t.Errorf("scale %d", f.Scale())
	}
	// undeclared binary and nested types have no faithful mapping
	for _, typ := range []string{"binary", "array<int>", "map<string,int>", "struct<a:int>", "interval day", "variant"} {
		if _, err := kind(typ, ""); cdc.CodeOf(err) != cdc.ErrUnsupportedType {
			t.Errorf("%s undeclared: %v", typ, err)
		}
		if f, err := kind(typ, "string"); err != nil || f.Kind != frame.KindString {
			t.Errorf("%s declared string: %v %v", typ, f.Kind, err)
		}
	}
	if _, err := kind("binary", "bigint"); cdc.CodeOf(err) != cdc.ErrUnsupportedType {
		t.Errorf("binary declared bigint: %v", err)
	}
	if _, err := kind("array<int>", "bigint"); cdc.CodeOf(err) != cdc.ErrUnsupportedType {
		t.Errorf("array declared bigint: %v", err)
	}
	if f, err := kind("int", "bigint"); err != nil || f.Kind != frame.KindInt {
		t.Errorf("declared wins: %v %v", f.Kind, err)
	}
}

func TestSelectExpr(t *testing.T) {
	for typ, want := range map[string]string{
		"bigint":          "`c`",
		"string":          "`c`",
		"timestamp":       "`c`",
		"date":            "`c`",
		"decimal(10,2)":   "CAST(`c` AS STRING)",
		"timestamp_ntz":   "CAST(`c` AS STRING)",
		"binary":          "base64(`c`)",
		"array<int>":      "to_json(`c`)",
		"map<string,int>": "to_json(`c`)",
		"struct<a:int>":   "to_json(`c`)",
		"variant":         "CAST(`c` AS STRING)",
	} {
		if got := selectExpr("`c`", parseType(typ)); got != want {
			t.Errorf("%s: %s want %s", typ, got, want)
		}
	}
}

func TestToValue(t *testing.T) {
	ts := time.Date(2026, 11, 3, 12, 30, 5, 123456000, time.FixedZone("x", 3600))
	cases := []struct {
		typ, declared string
		raw           any
		check         func(frame.Value) bool
	}{
		{"bigint", "", int64(7), func(v frame.Value) bool { return v.I == 7 }},
		{"double", "", 1.5, func(v frame.Value) bool { return v.F == 1.5 }},
		{"boolean", "", true, func(v frame.Value) bool { return v.B }},
		{"string", "", "héllo", func(v frame.Value) bool { return v.S == "héllo" }},
		{"string", "", []byte("raw"), func(v frame.Value) bool { return v.S == "raw" }},
		{"decimal(10,2)", "", "12.30", func(v frame.Value) bool { return v.I == 1230 && v.Scale == 2 }},
		{"decimal(10,2)", "", "-0.05", func(v frame.Value) bool { return v.I == -5 }},
		{"decimal(38,10)", "", "12345678901234567890.0123456789", func(v frame.Value) bool {
			return v.Kind == frame.KindDecimal && v.String() == "12345678901234567890.0123456789"
		}},
		{"timestamp", "", ts, func(v frame.Value) bool { return v.T.Equal(ts) && v.T.Location() == time.UTC }},
		{"timestamp_ntz", "", "2026-11-03 12:30:05.123456", func(v frame.Value) bool {
			return v.T.Equal(time.Date(2026, 11, 3, 12, 30, 5, 123456000, time.UTC))
		}},
		{"date", "", time.Date(2026, 11, 3, 0, 0, 0, 0, time.UTC), func(v frame.Value) bool { return v.T.Day() == 3 && v.T.Month() == 11 }},
		{"binary", "string", []byte{0xde, 0xad}, func(v frame.Value) bool { return v.S == "3q0=" }}, // base64 of the bytes
		{"binary", "string", "3q0=", func(v frame.Value) bool { return v.S == "3q0=" }},             // base64() text from the warehouse
		{"array<int>", "string", `[1,2]`, func(v frame.Value) bool { return v.S == `[1,2]` }},
		{"struct<a:int>", "string", []byte(`{"a":1}`), func(v frame.Value) bool { return v.S == `{"a":1}` }},
		{"map<string,int>", "string", `{"k":1}`, func(v frame.Value) bool { return v.S == `{"k":1}` }},
	}
	for _, c := range cases {
		typ := parseType(c.typ)
		f, err := fieldFor("t", "c", typ, c.declared)
		if err != nil {
			t.Fatalf("%s: %v", c.typ, err)
		}
		v, err := toValue(c.raw, f, typ)
		if err != nil || v.Null || !c.check(v) {
			t.Errorf("%s %v: %+v %v", c.typ, c.raw, v, err)
		}
		if n, err := toValue(nil, f, typ); err != nil || !n.Null || n.Kind != f.Kind {
			t.Errorf("%s null: %+v %v", c.typ, n, err)
		}
	}
}

func TestBadValueNamesTheColumnNotTheData(t *testing.T) {
	typ := parseType("bigint")
	f, _ := fieldFor("t", "amount", typ, "")
	_, err := toValue("secret-text", f, typ)
	if cdc.CodeOf(err) != cdc.ErrBadValue {
		t.Fatalf("%v", err)
	}
	if contains(err.Error(), "secret-text") || !contains(err.Error(), `"amount"`) {
		t.Errorf("message: %s", err)
	}
}
