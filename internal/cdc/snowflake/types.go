package snowflake

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/decimal"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// colType is a column's type as INFORMATION_SCHEMA.COLUMNS states it.
type colType struct {
	Name      string // DATA_TYPE, upper case, VARCHAR spelled TEXT
	Precision int    // NUMERIC_PRECISION, for NUMBER
	Scale     int    // NUMERIC_SCALE, for NUMBER
}

// normType upper-cases a DATA_TYPE and folds the spellings Snowflake uses for
// one type (the catalog says TEXT, DDL says VARCHAR).
func normType(s string) string {
	n := strings.ToUpper(strings.TrimSpace(s))
	switch n {
	case "VARCHAR", "STRING", "CHAR", "CHARACTER":
		return "TEXT"
	case "DECIMAL", "NUMERIC", "FIXED", "INT", "INTEGER", "BIGINT", "SMALLINT", "TINYINT", "BYTEINT":
		return "NUMBER"
	case "DOUBLE", "DOUBLE PRECISION", "REAL", "FLOAT4", "FLOAT8":
		return "FLOAT"
	case "DATETIME", "TIMESTAMP":
		return "TIMESTAMP_NTZ"
	case "VARBINARY":
		return "BINARY"
	}
	return n
}

// key identifies the type for change detection: the name, and for NUMBER the
// precision and scale, which are part of what the column can hold. A varchar's
// length is not: Snowflake widens it in place and the target holds a string
// either way.
func (t colType) key() string {
	if t.Name == "NUMBER" {
		return fmt.Sprintf("NUMBER(%d,%d)", t.Precision, t.Scale)
	}
	return t.Name
}

func (t colType) String() string { return t.key() }

func (t colType) isBinary() bool { return t.Name == "BINARY" }

// isText says the type reads as text only when the block declares a string.
func (t colType) textOnly() bool {
	switch t.Name {
	case "VARIANT", "OBJECT", "ARRAY", "BINARY", "GEOGRAPHY", "GEOMETRY":
		return true
	}
	return false
}

// fieldFor is the frame field of a column. The declared type of the block wins
// when there is one, the rule a table read follows; the Snowflake type decides
// otherwise. VARIANT, OBJECT and ARRAY (JSON text), BINARY (base64) and
// GEOGRAPHY/GEOMETRY (WKT) have no faithful engine type and are read only when
// the block declares them a string.
func fieldFor(table, name string, t colType, declared string) (frame.Field, error) {
	if t.textOnly() {
		if declared == "" || frame.FieldFromContract(name, declared).Kind != frame.KindString {
			what := map[string]string{"VARIANT": "JSON text", "OBJECT": "JSON text", "ARRAY": "JSON text", "BINARY": "base64 text", "GEOGRAPHY": "WKT text", "GEOMETRY": "WKT text"}[t.Name]
			return frame.Field{}, cdc.Errorf(cdc.ErrUnsupportedType,
				"column %q of %s is %s, which has no engine type; declare it {\"name\": %q, \"type\": \"string\"} to read it as %s, or leave it out of the block",
				name, table, t.Name, name, what)
		}
		return frame.Field{Name: name, Kind: frame.KindString}, nil
	}
	if declared != "" {
		return frame.FieldFromContract(name, declared), nil
	}
	switch t.Name {
	case "NUMBER":
		switch {
		case t.Scale == 0 && t.Precision >= 1 && t.Precision <= decimal.NarrowPrecision:
			return frame.Field{Name: name, Kind: frame.KindInt}, nil
		case t.Scale >= 0 && t.Precision >= 1 && t.Precision <= decimal.MaxPrecision && t.Scale <= t.Precision:
			// NUMBER(38,0), Snowflake's default integer, is wider than a
			// bigint: an exact decimal(38,0) keeps every digit.
			return frame.DecimalField(name, int32(t.Precision), int32(t.Scale)), nil // #nosec G115 -- precision is in 1..decimal.MaxPrecision (38) and scale in 0..precision, checked on the line above
		}
		return frame.Field{Name: name, Kind: frame.KindString}, nil // text keeps every digit
	case "FLOAT":
		return frame.Field{Name: name, Kind: frame.KindFloat}, nil
	case "BOOLEAN":
		return frame.Field{Name: name, Kind: frame.KindBool}, nil
	case "DATE":
		return frame.Field{Name: name, Kind: frame.KindDate}, nil
	case "TIMESTAMP_NTZ", "TIMESTAMP_LTZ", "TIMESTAMP_TZ":
		return frame.Field{Name: name, Kind: frame.KindTimestamp}, nil
	case "TEXT", "TIME":
		return frame.Field{Name: name, Kind: frame.KindString}, nil
	}
	return frame.Field{}, cdc.Errorf(cdc.ErrUnsupportedType,
		"column %q of %s is %s, which has no mapping; leave it out of the block", name, table, t.Name)
}

// selectExpr is how a column is read so that the driver hands back one thing
// per type and nothing is rounded on the way: exact numerics that are not a
// plain 64-bit integer as text (a float64 would lose digits), TIME as text,
// semi-structured values as JSON, binary as base64.
func selectExpr(quoted string, t colType, f frame.Field) string {
	switch t.Name {
	case "NUMBER":
		if f.Kind == frame.KindInt && t.Scale == 0 && t.Precision >= 1 && t.Precision <= decimal.NarrowPrecision {
			return quoted
		}
		return fmt.Sprintf("TO_VARCHAR(%s)", quoted)
	case "TIME":
		return fmt.Sprintf("TO_VARCHAR(%s, 'HH24:MI:SS.FF9')", quoted)
	case "VARIANT", "OBJECT", "ARRAY":
		return fmt.Sprintf("TO_JSON(%s)", quoted)
	case "BINARY":
		return fmt.Sprintf("BASE64_ENCODE(%s)", quoted)
	case "GEOGRAPHY", "GEOMETRY":
		return fmt.Sprintf("TO_VARCHAR(%s)", quoted)
	}
	return quoted
}

// toValue converts what the driver returned for a column into the field's kind.
func toValue(raw any, f frame.Field, t colType) (frame.Value, error) {
	if raw == nil {
		return frame.NullOf(f.Kind), nil
	}
	bad := func() (frame.Value, error) {
		return frame.Value{}, cdc.Errorf(cdc.ErrBadValue, "a %s value %s of column %q does not read as %s", t.Name, redact(raw), f.Name, f.Kind)
	}
	switch f.Kind {
	case frame.KindString:
		switch v := raw.(type) {
		case string:
			return frame.Str(v), nil
		case []byte:
			return frame.Str(string(v)), nil
		case int64:
			return frame.Str(strconv.FormatInt(v, 10)), nil
		case float64:
			return frame.Str(strconv.FormatFloat(v, 'g', -1, 64)), nil
		case bool:
			return frame.Str(strconv.FormatBool(v)), nil
		case time.Time:
			if t.Name == "DATE" {
				return frame.Str(v.Format("2006-01-02")), nil
			}
			return frame.Str(v.UTC().Format(time.RFC3339Nano)), nil
		}
	case frame.KindInt:
		switch v := raw.(type) {
		case int64:
			return frame.Int(v), nil
		case bool:
			if v {
				return frame.Int(1), nil
			}
			return frame.Int(0), nil
		case float64:
			if v == math.Trunc(v) && math.Abs(v) < 1<<62 {
				return frame.Int(int64(v)), nil
			}
		case string:
			if n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64); err == nil {
				return frame.Int(n), nil
			}
		case []byte:
			if n, err := strconv.ParseInt(strings.TrimSpace(string(v)), 10, 64); err == nil {
				return frame.Int(n), nil
			}
		}
	case frame.KindFloat:
		switch v := raw.(type) {
		case float64:
			return frame.Float(v), nil
		case int64:
			return frame.Float(float64(v)), nil
		case string:
			if x, err := strconv.ParseFloat(strings.TrimSpace(v), 64); err == nil {
				return frame.Float(x), nil
			}
		}
	case frame.KindBool:
		switch v := raw.(type) {
		case bool:
			return frame.Bool(v), nil
		case int64:
			return frame.Bool(v != 0), nil
		case string:
			switch strings.ToLower(strings.TrimSpace(v)) {
			case "true", "1":
				return frame.Bool(true), nil
			case "false", "0":
				return frame.Bool(false), nil
			}
		}
	case frame.KindDate:
		if v, ok := raw.(time.Time); ok {
			return frame.Date(time.Date(v.Year(), v.Month(), v.Day(), 0, 0, 0, 0, time.UTC)), nil
		}
	case frame.KindTimestamp:
		switch v := raw.(type) {
		case time.Time:
			// TIMESTAMP_NTZ is a wall clock with no zone, read as UTC; _LTZ and
			// _TZ are instants and are converted to UTC.
			if t.Name == "TIMESTAMP_NTZ" {
				return frame.Time(time.Date(v.Year(), v.Month(), v.Day(), v.Hour(), v.Minute(), v.Second(), v.Nanosecond(), time.UTC)), nil
			}
			return frame.Time(v.UTC()), nil
		}
	case frame.KindDecimal:
		var text string
		switch v := raw.(type) {
		case string:
			text = v
		case []byte:
			text = string(v)
		case int64:
			if u, err := decimal.RescaleWide(decimal.I128(v), 0, f.Scale()); err == nil {
				return frame.DecimalOf(u, f.Scale(), 0), nil
			}
			return bad()
		default:
			return bad()
		}
		if u, err := decimal.ParseWide(text, f.Scale()); err == nil {
			return frame.DecimalOf(u, f.Scale(), 0), nil
		}
	}
	return bad()
}

// redact is a value for an error message: its type, never its contents, which
// may be a person's data.
func redact(raw any) string { return fmt.Sprintf("(%T)", raw) }
