package databricks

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

// colType is a column's Delta type as DESCRIBE TABLE states it.
type colType struct {
	Base      string // lower case: bigint, decimal, timestamp_ntz, array, ...
	Precision int
	Scale     int
	Text      string // the whole type text, lower case: decimal(10,2), array<int>
}

// key identifies the type for change detection.
func (t colType) key() string { return t.Text }

func (t colType) isBinary() bool { return t.Base == "binary" }

func (t colType) isComplex() bool {
	return t.Base == "array" || t.Base == "map" || t.Base == "struct"
}

func (t colType) String() string { return t.Text }

// parseType reads a data_type cell of DESCRIBE TABLE.
func parseType(text string) colType {
	s := strings.ToLower(strings.TrimSpace(text))
	t := colType{Text: s, Base: s}
	if i := strings.IndexAny(s, "(<"); i >= 0 {
		t.Base = strings.TrimSpace(s[:i])
	}
	if i := strings.IndexByte(s, ' '); i >= 0 && !strings.ContainsAny(s[:i], "(<") {
		t.Base = s[:i] // "interval day to second"
	}
	if t.Base == "decimal" || t.Base == "numeric" || t.Base == "dec" {
		t.Base = "decimal"
		t.Precision, t.Scale = 10, 0 // Delta's default
		if i, j := strings.IndexByte(s, '('), strings.IndexByte(s, ')'); i >= 0 && j > i {
			p, sc, _ := strings.Cut(s[i+1:j], ",")
			if n, err := strconv.Atoi(strings.TrimSpace(p)); err == nil {
				t.Precision = n
			}
			if n, err := strconv.Atoi(strings.TrimSpace(sc)); err == nil {
				t.Scale = n
			}
		}
		t.Text = fmt.Sprintf("decimal(%d,%d)", t.Precision, t.Scale)
	}
	return t
}

// fieldFor is the frame field of a column. The declared type of the block wins
// when there is one, the rule a table read follows; the Delta type decides
// otherwise. A type with no faithful mapping is an error naming the column,
// unless the block declares it a string: binary then reads as base64, ARRAY, MAP
// and STRUCT as JSON text, and anything else as its text form.
func fieldFor(table, name string, t colType, declared string) (frame.Field, error) {
	if declared != "" {
		f := frame.FieldFromContract(name, declared)
		switch {
		case t.isBinary() && f.Kind != frame.KindString:
			return frame.Field{}, cdc.Errorf(cdc.ErrUnsupportedType,
				"column %q of %s is binary and is declared %s; binary data is carried only as a string, which is its base64 text", name, table, declared)
		case t.isComplex() && f.Kind != frame.KindString:
			return frame.Field{}, cdc.Errorf(cdc.ErrUnsupportedType,
				"column %q of %s is %s and is declared %s; a nested value is carried only as a string, which is its JSON text", name, table, t.Base, declared)
		}
		return f, nil
	}
	switch t.Base {
	case "tinyint", "smallint", "int", "bigint", "short", "long", "integer", "byte":
		return frame.Field{Name: name, Kind: frame.KindInt}, nil
	case "boolean":
		return frame.Field{Name: name, Kind: frame.KindBool}, nil
	case "float", "double", "real":
		return frame.Field{Name: name, Kind: frame.KindFloat}, nil
	case "decimal":
		if t.Precision >= 1 && t.Precision <= decimal.MaxPrecision && t.Scale >= 0 && t.Scale <= t.Precision {
			return frame.DecimalField(name, int32(t.Precision), int32(t.Scale)), nil // #nosec G115 -- precision is in 1..decimal.MaxPrecision (38) and scale in 0..precision, checked on the line above
		}
		return frame.Field{Name: name, Kind: frame.KindString}, nil // text keeps every digit
	case "date":
		return frame.Field{Name: name, Kind: frame.KindDate}, nil
	case "timestamp", "timestamp_ntz":
		return frame.Field{Name: name, Kind: frame.KindTimestamp}, nil
	case "string", "varchar", "char":
		return frame.Field{Name: name, Kind: frame.KindString}, nil
	}
	return frame.Field{}, cdc.Errorf(cdc.ErrUnsupportedType,
		"column %q of %s is %s, which is not read as that type; declare it as a string in the block to read it as text (binary as base64, array, map and struct as JSON), or leave it out of the block",
		name, table, t.Text)
}

// selectExpr is how a column is read so that the driver hands back one thing per
// type and nothing is rounded on the way: decimals as text (a float64 would lose
// digits), binary as base64, nested values as JSON, TIMESTAMP_NTZ as text.
func selectExpr(quoted string, t colType) string {
	switch t.Base {
	case "decimal":
		return fmt.Sprintf("CAST(%s AS STRING)", quoted)
	case "binary":
		return fmt.Sprintf("base64(%s)", quoted)
	case "array", "map", "struct":
		return fmt.Sprintf("to_json(%s)", quoted)
	case "timestamp_ntz":
		return fmt.Sprintf("CAST(%s AS STRING)", quoted)
	case "tinyint", "smallint", "int", "bigint", "boolean", "float", "double", "date", "timestamp", "string", "varchar", "char":
		return quoted
	}
	return fmt.Sprintf("CAST(%s AS STRING)", quoted) // interval, variant, ...: the text form
}

var timeLayouts = []string{
	"2006-01-02 15:04:05.999999999",
	"2006-01-02T15:04:05.999999999",
	time.RFC3339Nano,
	"2006-01-02",
}

func parseTime(s string) (time.Time, bool) {
	s = strings.TrimSpace(s)
	for _, l := range timeLayouts {
		if t, err := time.ParseInLocation(l, s, time.UTC); err == nil {
			return t.UTC(), true
		}
	}
	return time.Time{}, false
}

// toValue converts what the driver returned for a column into the field's kind.
// TIMESTAMP is an instant and reads as UTC; TIMESTAMP_NTZ has no zone and its
// wall-clock reading is taken as UTC.
func toValue(raw any, f frame.Field, t colType) (frame.Value, error) {
	if raw == nil {
		return frame.NullOf(f.Kind), nil
	}
	bad := func() (frame.Value, error) {
		return frame.Value{}, cdc.Errorf(cdc.ErrBadValue, "a %s value %s of column %q does not read as %s", t.Text, redact(raw), f.Name, f.Kind)
	}
	switch f.Kind {
	case frame.KindString:
		switch v := raw.(type) {
		case string:
			return frame.Str(v), nil
		case []byte:
			if t.isBinary() {
				return frame.Str(base64.StdEncoding.EncodeToString(v)), nil
			}
			return frame.Str(string(v)), nil
		case int64:
			return frame.Str(strconv.FormatInt(v, 10)), nil
		case float64:
			return frame.Str(strconv.FormatFloat(v, 'g', -1, 64)), nil
		case bool:
			return frame.Str(strconv.FormatBool(v)), nil
		case time.Time:
			if t.Base == "date" {
				return frame.Str(v.UTC().Format("2006-01-02")), nil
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
		switch v := raw.(type) {
		case time.Time:
			return frame.Date(time.Date(v.Year(), v.Month(), v.Day(), 0, 0, 0, 0, time.UTC)), nil
		case string:
			if p, ok := parseTime(v); ok {
				return frame.Date(time.Date(p.Year(), p.Month(), p.Day(), 0, 0, 0, 0, time.UTC)), nil
			}
		}
	case frame.KindTimestamp:
		switch v := raw.(type) {
		case time.Time:
			return frame.Time(v.UTC()), nil
		case string:
			if p, ok := parseTime(v); ok {
				return frame.Time(p), nil
			}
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
