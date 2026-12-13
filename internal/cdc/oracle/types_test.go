package oracle

import (
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/frame"
)

func TestBaseOf(t *testing.T) {
	for in, want := range map[string]base{
		"NUMBER": bNumber, "FLOAT": bFloat, "BINARY_DOUBLE": bBinaryDouble, "BINARY_FLOAT": bBinaryFloat,
		"VARCHAR2": bVarchar, "NVARCHAR2": bNVarchar, "CHAR": bChar, "NCHAR": bNChar, "DATE": bDate,
		"TIMESTAMP(6)": bTimestamp, "TIMESTAMP(9)": bTimestamp, "TIMESTAMP(6) WITH TIME ZONE": bTimestampTZ,
		"TIMESTAMP(6) WITH LOCAL TIME ZONE": bTimestampLTZ, "RAW": bRaw, "CLOB": bCLOB, "NCLOB": bCLOB, "BLOB": bBLOB,
		"LONG": bLong, "XMLTYPE": bXML, "INTERVAL YEAR(2) TO MONTH": bInterval, "INTERVAL DAY(2) TO SECOND(6)": bInterval,
		"ROWID": bRowid, "UROWID": bRowid, "SDO_GEOMETRY": bOther, "number": bNumber,
	} {
		if got := baseOf(in); got != want {
			t.Errorf("%q = %d, want %d", in, got, want)
		}
	}
}

func TestNumberKind(t *testing.T) {
	for _, tc := range []struct {
		p, s int
		kind frame.Kind
		ps   [2]int32
	}{
		{18, 0, frame.KindInt, [2]int32{}},
		{10, noValue, frame.KindInt, [2]int32{}}, // NUMBER(10): scale defaults to 0
		{1, 0, frame.KindInt, [2]int32{}},
		{19, 0, frame.KindDecimal, [2]int32{19, 0}},      // more than an int64 holds: an exact decimal
		{38, 0, frame.KindDecimal, [2]int32{38, 0}},      // INTEGER
		{noValue, 0, frame.KindString, [2]int32{}},       // NUMBER(*,0)
		{noValue, noValue, frame.KindString, [2]int32{}}, // NUMBER
		{12, 2, frame.KindDecimal, [2]int32{12, 2}},
		{18, 18, frame.KindDecimal, [2]int32{18, 18}},
		{19, 2, frame.KindDecimal, [2]int32{19, 2}}, // up to 38 digits, exactly, as the other drivers do
		{3, 5, frame.KindString, [2]int32{}},        // scale larger than the precision
		{5, -2, frame.KindInt, [2]int32{}},          // rounds to hundreds
		{17, -3, frame.KindDecimal, [2]int32{20, 0}},
		{36, -3, frame.KindString, [2]int32{}},
	} {
		k, p, s := numberKind(tc.p, tc.s)
		if k != tc.kind || p != tc.ps[0] || s != tc.ps[1] {
			t.Errorf("NUMBER(%d,%d) = %s(%d,%d), want %s%v", tc.p, tc.s, k, p, s, tc.kind, tc.ps)
		}
	}
}

func TestFieldFor(t *testing.T) {
	for name, tc := range map[string]struct {
		col      colInfo
		declared string
		kind     frame.Kind
		code     string
	}{
		"bigint":         {colInfo{Name: "ID", Type: "NUMBER", Precision: 10, Scale: 0}, "", frame.KindInt, ""},
		"decimal":        {colInfo{Name: "AMT", Type: "NUMBER", Precision: 12, Scale: 2}, "", frame.KindDecimal, ""},
		"wide number":    {colInfo{Name: "BIG", Type: "NUMBER", Precision: 30, Scale: 0}, "", frame.KindDecimal, ""},
		"float":          {colInfo{Name: "F", Type: "BINARY_DOUBLE"}, "", frame.KindFloat, ""},
		"date":           {colInfo{Name: "D", Type: "DATE"}, "", frame.KindTimestamp, ""},
		"timestamp":      {colInfo{Name: "T", Type: "TIMESTAMP(6)"}, "", frame.KindTimestamp, ""},
		"tstz":           {colInfo{Name: "T", Type: "TIMESTAMP(6) WITH TIME ZONE"}, "", frame.KindTimestamp, ""},
		"varchar":        {colInfo{Name: "V", Type: "VARCHAR2"}, "", frame.KindString, ""},
		"declared wins":  {colInfo{Name: "N", Type: "NUMBER", Precision: 10, Scale: 0}, "string", frame.KindString, ""},
		"declared date":  {colInfo{Name: "D", Type: "DATE"}, "date", frame.KindDate, ""},
		"raw undeclared": {colInfo{Name: "R", Type: "RAW"}, "", 0, cdc.ErrUnsupportedType},
		"raw string":     {colInfo{Name: "R", Type: "RAW"}, "string", frame.KindString, ""},
		"raw bigint":     {colInfo{Name: "R", Type: "RAW"}, "bigint", 0, cdc.ErrUnsupportedType},
		"clob":           {colInfo{Name: "C", Type: "CLOB"}, "", 0, cdc.ErrUnsupportedType},
		"clob declared":  {colInfo{Name: "C", Type: "CLOB"}, "string", 0, cdc.ErrUnsupportedType},
		"blob":           {colInfo{Name: "B", Type: "BLOB"}, "", 0, cdc.ErrUnsupportedType},
		"long":           {colInfo{Name: "L", Type: "LONG"}, "", 0, cdc.ErrUnsupportedType},
		"interval":       {colInfo{Name: "I", Type: "INTERVAL DAY(2) TO SECOND(6)"}, "", 0, cdc.ErrUnsupportedType},
		"xml":            {colInfo{Name: "X", Type: "XMLTYPE"}, "", 0, cdc.ErrUnsupportedType},
		"spatial":        {colInfo{Name: "G", Type: "SDO_GEOMETRY"}, "", 0, cdc.ErrUnsupportedType},
	} {
		t.Run(name, func(t *testing.T) {
			f, err := fieldFor("S.T", tc.col, "x", tc.declared)
			if tc.code != "" {
				if cdc.CodeOf(err) != tc.code {
					t.Fatalf("err = %v, want %s", err, tc.code)
				}
				return
			}
			if err != nil || f.Kind != tc.kind {
				t.Fatalf("%v %v, want %s", f, err, tc.kind)
			}
			if tc.col.Type == "NUMBER" && tc.kind == frame.KindDecimal && (f.Precision() != int32(tc.col.Precision) || f.Scale() != int32(tc.col.Scale)) {
				t.Errorf("decimal(%d,%d)", f.Precision(), f.Scale())
			}
		})
	}
}

func TestColumnKeyIgnoresLengthButNotType(t *testing.T) {
	a := colInfo{Type: "VARCHAR2", DataLen: 50, CharLen: 50}
	b := colInfo{Type: "VARCHAR2", DataLen: 100, CharLen: 100}
	if a.key() != b.key() {
		t.Error("widening a VARCHAR2 is not a type change")
	}
	if (colInfo{Type: "NUMBER", Precision: 10, Scale: 0}).key() == (colInfo{Type: "NUMBER", Precision: 10, Scale: 2}).key() {
		t.Error("a NUMBER whose scale moved is a type change")
	}
	if (colInfo{Type: "NUMBER", Precision: 10, Scale: 0}).key() != (colInfo{Type: "NUMBER", Precision: 12, Scale: 0}).key() {
		t.Error("a NUMBER that stays a bigint is not a type change")
	}
	if (colInfo{Type: "NUMBER", Precision: 10, Scale: 0}).key() == (colInfo{Type: "VARCHAR2"}).key() {
		t.Error("NUMBER to VARCHAR2 is a type change")
	}
}

func TestNormNumber(t *testing.T) {
	for in, want := range map[string]string{
		"1": "1", "-1": "-1", "+1": "1", ".5": "0.5", "-.5": "-0.5", "0.5": "0.5", "1.": "1", "": "",
		"1.5E+010": "15000000000", "1E+30": "1000000000000000000000000000000", "1.5E-10": "0.00000000015",
		"-1.25E-001": "-0.125", "1E0": "1", "12E-1": "1.2", "0E0": "0", "-0": "0",
		"123456789012345678901234567890": "123456789012345678901234567890",
	} {
		if got := normNumber(in); got != want {
			t.Errorf("normNumber(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestConvertEveryKind(t *testing.T) {
	col := func(typ string) colInfo { return colInfo{Name: "C", Type: typ} }
	str := func(s string) redoValue { return redoValue{Kind: vString, S: s} }
	for name, tc := range map[string]struct {
		v    redoValue
		f    frame.Field
		c    colInfo
		want frame.Value
		code string
	}{
		"int":          {str("42"), frame.Field{Kind: frame.KindInt}, col("NUMBER"), frame.Int(42), ""},
		"int exact":    {str("-9007199254740993"), frame.Field{Kind: frame.KindInt}, col("NUMBER"), frame.Int(-9007199254740993), ""},
		"int exponent": {str("1E+003"), frame.Field{Kind: frame.KindInt}, col("NUMBER"), frame.Int(1000), ""},
		"int fraction": {str("1.5"), frame.Field{Kind: frame.KindInt}, col("NUMBER"), frame.Value{}, cdc.ErrBadValue},
		"decimal":      {str("-12.34"), frame.DecimalField("C", 12, 4), col("NUMBER"), frame.Decimal(-123400, 4), ""},
		"decimal .5":   {str(".5"), frame.DecimalField("C", 12, 4), col("NUMBER"), frame.Decimal(5000, 4), ""},
		"decimal over": {str("1.00001"), frame.DecimalField("C", 12, 4), col("NUMBER"), frame.Value{}, cdc.ErrBadValue},
		"float":        {str("1.5E+010"), frame.Field{Kind: frame.KindFloat}, col("BINARY_DOUBLE"), frame.Float(1.5e10), ""},
		"float nan":    {str("Nan"), frame.Field{Kind: frame.KindFloat}, col("BINARY_DOUBLE"), frame.Value{}, ""},
		"number text":  {str(".000001234"), frame.Field{Kind: frame.KindString}, col("NUMBER"), frame.Str("0.000001234"), ""},
		"big text":     {str("123456789012345678901234567890"), frame.Field{Kind: frame.KindString}, col("NUMBER"), frame.Str("123456789012345678901234567890"), ""},
		"varchar":      {str("a'b"), frame.Field{Kind: frame.KindString}, col("VARCHAR2"), frame.Str("a'b"), ""},
		"bool":         {str("1"), frame.Field{Kind: frame.KindBool}, col("NUMBER"), frame.Bool(true), ""},
		"null":         {redoValue{}, frame.Field{Kind: frame.KindInt}, col("NUMBER"), frame.NullOf(frame.KindInt), ""},
		"timestamp":    {redoValue{Kind: vTime, T: time.Date(2020, 2, 3, 4, 5, 6, 7, time.UTC)}, frame.Field{Kind: frame.KindTimestamp}, col("TIMESTAMP(6)"), frame.Time(time.Date(2020, 2, 3, 4, 5, 6, 7, time.UTC)), ""},
		"date as date": {redoValue{Kind: vTime, T: time.Date(2020, 2, 3, 4, 5, 6, 0, time.UTC)}, frame.Field{Kind: frame.KindDate}, col("DATE"), frame.Date(time.Date(2020, 2, 3, 0, 0, 0, 0, time.UTC)), ""},
		"date text":    {redoValue{Kind: vTime, T: time.Date(2020, 2, 3, 4, 5, 6, 0, time.UTC)}, frame.Field{Kind: frame.KindString}, col("DATE"), frame.Str("2020-02-03T04:05:06"), ""},
		"raw":          {redoValue{Kind: vRaw, B: []byte{0, 0xff, 0x10}}, frame.Field{Kind: frame.KindString}, col("RAW"), frame.Str("AP8Q"), ""},
		"empty raw":    {redoValue{Kind: vRaw}, frame.Field{Kind: frame.KindString}, col("RAW"), frame.NullOf(frame.KindString), ""},
		"raw as int":   {redoValue{Kind: vRaw, B: []byte{1}}, frame.Field{Kind: frame.KindInt}, col("RAW"), frame.Value{}, cdc.ErrBadValue},
		"lob":          {redoValue{Kind: vLOB}, frame.Field{Kind: frame.KindString}, col("CLOB"), frame.Value{}, cdc.ErrUnsupportedType},
		"interval":     {redoValue{Kind: vOther, S: "+01-02"}, frame.Field{Kind: frame.KindString}, col("INTERVAL YEAR TO MONTH"), frame.Value{}, cdc.ErrBadValue},
		"time as int":  {redoValue{Kind: vTime}, frame.Field{Kind: frame.KindInt}, col("DATE"), frame.Value{}, cdc.ErrBadValue},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := convert(tc.v, tc.f, tc.c)
			if tc.code != "" {
				if cdc.CodeOf(err) != tc.code {
					t.Fatalf("err = %v, want %s", err, tc.code)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if name == "float nan" {
				if got.Null || got.F == got.F {
					t.Errorf("nan = %+v", got)
				}
				return
			}
			if got != tc.want {
				t.Errorf("got %+v, want %+v", got, tc.want)
			}
		})
	}
}

// A conversion error names the column and never the value.
func TestConvertErrorsDoNotCarryTheValue(t *testing.T) {
	_, err := convert(redoValue{Kind: vString, S: "secret-9999"}, frame.Field{Kind: frame.KindInt}, colInfo{Name: "SSN", Type: "NUMBER"})
	if err == nil {
		t.Fatal("converted")
	}
	if msg := err.Error(); !contains(msg, "SSN") || contains(msg, "secret") {
		t.Errorf("%s", msg)
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}

func TestCellValueAndSnapshotExpressions(t *testing.T) {
	d := colInfo{Name: "D", Type: "DATE"}
	if v, err := cellValue("2020-02-03 04:05:06", d); err != nil || v.Kind != vTime || !v.T.Equal(time.Date(2020, 2, 3, 4, 5, 6, 0, time.UTC)) {
		t.Errorf("date: %+v %v", v, err)
	}
	tz := colInfo{Name: "T", Type: "TIMESTAMP(6) WITH TIME ZONE"}
	if v, err := cellValue("2020-02-03 04:05:06.123456000 +05:30", tz); err != nil || !v.T.Equal(time.Date(2020, 2, 2, 22, 35, 6, 123456000, time.UTC)) || !v.Zoned {
		t.Errorf("tz: %+v %v", v, err)
	}
	if v, _ := cellValue("", colInfo{Type: "VARCHAR2"}); v.Kind != vNull {
		t.Error("an empty string is null in Oracle")
	}
	if v, _ := cellValue([]byte{1, 2}, colInfo{Type: "RAW"}); v.Kind != vRaw {
		t.Error("raw")
	}
	if v, _ := cellValue(nil, d); v.Kind != vNull {
		t.Error("nil")
	}
	if _, err := cellValue(struct{}{}, d); cdc.CodeOf(err) != cdc.ErrBadValue {
		t.Error("unknown driver type")
	}
	for typ, want := range map[string]string{
		"NUMBER":                      `TO_CHAR("X", 'TM9')`,
		"BINARY_DOUBLE":               `TO_CHAR("X", 'TM9')`,
		"DATE":                        `TO_CHAR("X", 'YYYY-MM-DD HH24:MI:SS')`,
		"TIMESTAMP(6)":                `TO_CHAR("X", 'YYYY-MM-DD HH24:MI:SS.FF9')`,
		"TIMESTAMP(6) WITH TIME ZONE": `TO_CHAR("X", 'YYYY-MM-DD HH24:MI:SS.FF9 TZH:TZM')`,
		"VARCHAR2":                    `"X"`,
		"RAW":                         `"X"`,
	} {
		if got := snapshotExpr(`"X"`, colInfo{Type: typ}); got != want {
			t.Errorf("%s: %s, want %s", typ, got, want)
		}
	}
}
