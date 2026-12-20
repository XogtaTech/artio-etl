package oracle

import (
	"encoding/base64"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/decimal"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// base is a column's type family, without lengths, precisions or time zones.
type base uint8

const (
	bOther base = iota
	bNumber
	bFloat // FLOAT(p): a NUMBER with binary precision
	bBinaryFloat
	bBinaryDouble
	bVarchar // VARCHAR2, VARCHAR
	bChar
	bNVarchar
	bNChar
	bDate
	bTimestamp
	bTimestampTZ
	bTimestampLTZ
	bRaw
	bRowid
	bCLOB
	bBLOB
	bLong
	bInterval
	bXML
)

func (b base) text() bool  { return b == bVarchar || b == bChar || b == bNVarchar || b == bNChar }
func (b base) ntext() bool { return b == bNVarchar || b == bNChar }
func (b base) timeish() bool {
	return b == bDate || b == bTimestamp || b == bTimestampTZ || b == bTimestampLTZ
}
func (b base) numeric() bool {
	return b == bNumber || b == bFloat || b == bBinaryFloat || b == bBinaryDouble
}

// colInfo is a column as ALL_TAB_COLS states it.
type colInfo struct {
	Name string
	// Type is DATA_TYPE as Oracle prints it: NUMBER, VARCHAR2,
	// TIMESTAMP(6) WITH TIME ZONE, ...
	Type string
	// Precision and Scale are DATA_PRECISION and DATA_SCALE, -1000 when null.
	Precision, Scale int
	// CharLen is CHAR_LENGTH, DataLen DATA_LENGTH.
	CharLen, DataLen int
	// SegCol is SEGMENT_COLUMN_ID, the n of "COL n" in redo written under an
	// older definition of the table.
	SegCol  int
	ColID   int
	Virtual bool
	Hidden  bool
}

const noValue = -1000

func (c colInfo) base() base { return baseOf(c.Type) }

func baseOf(dataType string) base {
	t := strings.ToUpper(strings.TrimSpace(dataType))
	switch {
	case strings.HasPrefix(t, "TIMESTAMP"):
		switch {
		case strings.Contains(t, "LOCAL TIME ZONE"):
			return bTimestampLTZ
		case strings.Contains(t, "TIME ZONE"):
			return bTimestampTZ
		}
		return bTimestamp
	case strings.HasPrefix(t, "INTERVAL"):
		return bInterval
	}
	if i := strings.IndexByte(t, '('); i >= 0 {
		t = t[:i]
	}
	switch t {
	case "NUMBER", "NUMERIC", "DECIMAL", "INTEGER", "INT", "SMALLINT":
		return bNumber
	case "FLOAT":
		return bFloat
	case "BINARY_FLOAT":
		return bBinaryFloat
	case "BINARY_DOUBLE":
		return bBinaryDouble
	case "VARCHAR2", "VARCHAR":
		return bVarchar
	case "CHAR":
		return bChar
	case "NVARCHAR2":
		return bNVarchar
	case "NCHAR":
		return bNChar
	case "DATE":
		return bDate
	case "RAW":
		return bRaw
	case "ROWID", "UROWID":
		return bRowid
	case "CLOB", "NCLOB":
		return bCLOB
	case "BLOB", "BFILE":
		return bBLOB
	case "LONG", "LONG RAW":
		return bLong
	case "XMLTYPE":
		return bXML
	}
	return bOther
}

// numberKind says how a NUMBER(p,s) is carried: the kind, and the decimal's
// precision and scale for a decimal. An integer that fits 18 digits is a
// bigint; a wider integer, up to 38 digits, is an exact decimal(p,0); a
// decimal of up to 38 digits is an exact decimal; everything else (no
// declared precision, more than 38 digits, a scale larger than the precision)
// is text, which keeps every digit.
func numberKind(p, s int) (frame.Kind, int32, int32) {
	switch {
	case p == noValue:
		return frame.KindString, 0, 0
	case p < 1 || p > decimal.MaxPrecision:
		return frame.KindString, 0, 0
	case s == noValue || s == 0:
		if p > decimal.NarrowPrecision {
			return frame.KindDecimal, int32(p), 0
		}
		return frame.KindInt, 0, 0
	case s < 0:
		// NUMBER(5,-2) rounds to hundreds: integers, wider than p digits.
		switch {
		case p-s > decimal.MaxPrecision:
			return frame.KindString, 0, 0
		case p-s > decimal.NarrowPrecision:
			return frame.KindDecimal, int32(p - s), 0 // #nosec G115 -- p-s is at most decimal.MaxPrecision (38), checked by the case above
		}
		return frame.KindInt, 0, 0
	case s > p:
		return frame.KindString, 0, 0
	}
	return frame.KindDecimal, int32(p), int32(s) // #nosec G115 -- 1 <= p <= decimal.MaxPrecision (38) and 0 < s <= p, checked by the cases above
}

// key is the type for change detection: what the column is as the engine
// reads it, so a VARCHAR2(50) widened to (100) is not a change and a NUMBER
// whose scale moves is.
func (c colInfo) key() string {
	b := c.base()
	switch b {
	case bNumber:
		k, p, s := numberKind(c.Precision, c.Scale)
		return fmt.Sprintf("number:%s(%d,%d)", k, p, s)
	case bFloat, bBinaryFloat, bBinaryDouble:
		return "float"
	case bVarchar, bChar, bNVarchar, bNChar:
		return map[base]string{bVarchar: "varchar2", bChar: "char", bNVarchar: "nvarchar2", bNChar: "nchar"}[b]
	case bDate:
		return "date"
	case bTimestamp:
		return "timestamp"
	case bTimestampTZ:
		return "timestamp with time zone"
	case bTimestampLTZ:
		return "timestamp with local time zone"
	}
	return strings.ToLower(c.Type)
}

func (c colInfo) String() string { return c.key() }

// unsupportedWhy is why the connector cannot read a column of this type, or "".
func (c colInfo) unsupportedWhy() string {
	switch c.base() {
	case bCLOB:
		return "a " + c.Type + ": LogMiner logs a LOB's bytes in separate redo records and an update that does not touch it does not carry it at all, so the value cannot be reconstructed from the change"
	case bBLOB:
		return "a " + c.Type + ": LOBs are not carried by a change stream"
	case bLong:
		return "a " + c.Type + ", which LogMiner does not log"
	case bXML:
		return "an XMLType, which LogMiner does not log as text"
	case bInterval:
		return "an INTERVAL, which has no engine type"
	case bOther:
		return "a " + c.Type + ", which has no mapping"
	}
	return ""
}

// fieldFor is the frame field of a column. The declared type of the block
// wins when there is one, the rule a table read follows.
func fieldFor(table string, c colInfo, name, declared string) (frame.Field, error) {
	if why := c.unsupportedWhy(); why != "" {
		return frame.Field{}, cdc.Errorf(cdc.ErrUnsupportedType,
			"column %q of %s is %s. Leave it out of the block's columns to read the rest of the table", c.Name, table, why)
	}
	b := c.base()
	if declared != "" {
		f := frame.FieldFromContract(name, declared)
		if b == bRaw && f.Kind != frame.KindString {
			return frame.Field{}, cdc.Errorf(cdc.ErrUnsupportedType,
				"column %q of %s is RAW and is declared %s; binary data is carried only as a string, which is its base64 text", c.Name, table, declared)
		}
		return f, nil
	}
	switch b {
	case bNumber:
		k, p, s := numberKind(c.Precision, c.Scale)
		if k == frame.KindDecimal {
			return frame.DecimalField(name, p, s), nil
		}
		return frame.Field{Name: name, Kind: k}, nil
	case bFloat, bBinaryFloat, bBinaryDouble:
		return frame.Field{Name: name, Kind: frame.KindFloat}, nil
	case bDate, bTimestamp, bTimestampTZ, bTimestampLTZ:
		return frame.Field{Name: name, Kind: frame.KindTimestamp}, nil
	case bRaw:
		return frame.Field{}, cdc.Errorf(cdc.ErrUnsupportedType,
			"column %q of %s is RAW; declare it as a string in the block to read it as base64 text", c.Name, table)
	}
	return frame.Field{Name: name, Kind: frame.KindString}, nil
}

// snapshotExpr is how a column is selected so the driver hands back text that
// the same converter as a redo literal reads: NUMBER and floats as Oracle's
// shortest text (TM9), so nothing goes through a float64; dates and
// timestamps as ISO text with nine fractional digits, in UTC.
func snapshotExpr(quoted string, c colInfo) string {
	switch c.base() {
	case bNumber, bFloat, bBinaryFloat, bBinaryDouble:
		return fmt.Sprintf("TO_CHAR(%s, 'TM9')", quoted)
	case bDate:
		return fmt.Sprintf("TO_CHAR(%s, 'YYYY-MM-DD HH24:MI:SS')", quoted)
	case bTimestamp, bTimestampLTZ:
		return fmt.Sprintf("TO_CHAR(%s, 'YYYY-MM-DD HH24:MI:SS.FF9')", quoted)
	case bTimestampTZ:
		return fmt.Sprintf("TO_CHAR(%s, 'YYYY-MM-DD HH24:MI:SS.FF9 TZH:TZM')", quoted)
	}
	return quoted
}

// cellValue turns what the driver returned for a snapshot column into the
// literal the redo path would have produced.
func cellValue(raw any, c colInfo) (redoValue, error) {
	switch v := raw.(type) {
	case nil:
		return redoValue{}, nil
	case string:
		if v == "" && c.base().text() {
			return redoValue{}, nil // Oracle has no empty string
		}
		if c.base().timeish() {
			t, zoned, err := parseOraTime(v)
			if err != nil {
				return redoValue{}, err
			}
			return redoValue{Kind: vTime, T: t, Zoned: zoned}, nil
		}
		return redoValue{Kind: vString, S: v}, nil
	case []byte:
		if c.base() == bRaw {
			return redoValue{Kind: vRaw, B: v}, nil
		}
		return redoValue{Kind: vString, S: string(v)}, nil
	case int64:
		return redoValue{Kind: vString, S: strconv.FormatInt(v, 10)}, nil
	case float64:
		return redoValue{Kind: vString, S: strconv.FormatFloat(v, 'g', -1, 64)}, nil
	case time.Time:
		return redoValue{Kind: vTime, T: time.Date(v.Year(), v.Month(), v.Day(), v.Hour(), v.Minute(), v.Second(), v.Nanosecond(), time.UTC)}, nil
	}
	return redoValue{}, cdc.Errorf(cdc.ErrBadValue, "column %q came back from the driver as a %T, which the connector does not read", c.Name, raw)
}

// convert reads a literal into the field's kind. The error names the column
// and the shapes, never the value.
func convert(v redoValue, f frame.Field, c colInfo) (frame.Value, error) {
	bad := func(what string) (frame.Value, error) {
		return frame.Value{}, cdc.Errorf(cdc.ErrBadValue, "a value of column %q (%s) does not read as %s: %s", c.Name, c.Type, f.Kind, what)
	}
	switch v.Kind {
	case vNull:
		return frame.NullOf(f.Kind), nil
	case vLOB:
		return frame.Value{}, cdc.Errorf(cdc.ErrUnsupportedType, "column %q holds a LOB, which a change stream does not carry", c.Name)
	case vOther:
		return bad("an interval or a function the connector does not read")
	case vRaw:
		if f.Kind != frame.KindString {
			return bad("a RAW is read only as a string")
		}
		if len(v.B) == 0 {
			return frame.NullOf(f.Kind), nil
		}
		return frame.Str(base64.StdEncoding.EncodeToString(v.B)), nil
	case vTime:
		switch f.Kind {
		case frame.KindTimestamp:
			return frame.Time(v.T.UTC()), nil
		case frame.KindDate:
			return frame.Date(time.Date(v.T.Year(), v.T.Month(), v.T.Day(), 0, 0, 0, 0, time.UTC)), nil
		case frame.KindString:
			if c.base() == bDate {
				return frame.Str(v.T.UTC().Format("2006-01-02T15:04:05")), nil
			}
			return frame.Str(v.T.UTC().Format(time.RFC3339Nano)), nil
		}
		return bad("a date or timestamp")
	}
	s := v.S
	switch f.Kind {
	case frame.KindString:
		if c.base().numeric() {
			return frame.Str(normNumber(s)), nil
		}
		return frame.Str(s), nil
	case frame.KindInt:
		s = normNumber(s)
		if n, err := strconv.ParseInt(s, 10, 64); err == nil {
			return frame.Int(n), nil
		}
		if x, err := strconv.ParseFloat(s, 64); err == nil && x == math.Trunc(x) && math.Abs(x) < 1<<62 {
			return frame.Int(int64(x)), nil
		}
		return bad("not a whole number that fits 64 bits")
	case frame.KindFloat:
		if x, err := strconv.ParseFloat(strings.TrimSpace(s), 64); err == nil {
			return frame.Float(x), nil
		}
		return bad("not a number")
	case frame.KindBool:
		switch strings.ToLower(strings.TrimSpace(s)) {
		case "1", "true", "y", "t":
			return frame.Bool(true), nil
		case "0", "false", "n", "f":
			return frame.Bool(false), nil
		}
		return bad("not a boolean")
	case frame.KindDecimal:
		u, err := decimal.ParseWide(normNumber(s), f.Scale())
		if err != nil {
			return bad(err.Error())
		}
		return frame.DecimalOf(u, f.Scale(), 0), nil
	case frame.KindDate, frame.KindTimestamp:
		t, _, err := parseOraTime(s)
		if err != nil {
			return bad("not a date")
		}
		if f.Kind == frame.KindDate {
			return frame.Date(time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)), nil
		}
		return frame.Time(t), nil
	}
	return bad("a type the connector does not produce")
}

// normNumber is the canonical decimal text of an Oracle number: no plus sign,
// a leading zero before the point (".5" is "0.5"), no exponent.
func normNumber(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return s
	}
	neg := false
	switch s[0] {
	case '-':
		neg, s = true, s[1:]
	case '+':
		s = s[1:]
	}
	if i := strings.IndexAny(s, "eE"); i >= 0 {
		exp, err := strconv.Atoi(strings.TrimPrefix(s[i+1:], "+"))
		if err != nil || exp > 400 || exp < -400 {
			return s // not a number we can expand; the converter will refuse it
		}
		s = shiftPoint(s[:i], exp)
	}
	if strings.HasPrefix(s, ".") {
		s = "0" + s
	}
	s = strings.TrimSuffix(s, ".")
	if neg && strings.Trim(s, "0.") != "" {
		return "-" + s
	}
	return s
}

// shiftPoint moves the decimal point of a plain number by exp places.
func shiftPoint(mant string, exp int) string {
	intPart, frac, _ := strings.Cut(mant, ".")
	digits := intPart + frac
	point := len(intPart) + exp
	switch {
	case point <= 0:
		digits = "0." + strings.Repeat("0", -point) + digits
	case point >= len(digits):
		digits += strings.Repeat("0", point-len(digits))
	default:
		digits = digits[:point] + "." + digits[point:]
	}
	if strings.Contains(digits, ".") {
		digits = strings.TrimRight(digits, "0")
		digits = strings.TrimSuffix(digits, ".")
	}
	digits = strings.TrimLeft(digits, "0")
	if digits == "" || digits[0] == '.' {
		digits = "0" + digits
	}
	return digits
}
