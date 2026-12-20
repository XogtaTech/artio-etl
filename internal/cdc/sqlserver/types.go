package sqlserver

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

// colType is a column's SQL Server type as the catalog states it.
type colType struct {
	Name      string // sys.types name of the system type, lower case
	MaxLen    int    // bytes; -1 for max
	Precision int
	Scale     int
}

// key identifies the type for change detection: the name, and the precision,
// scale and length where they are part of what the column can hold.
func (t colType) key() string {
	switch t.Name {
	case "decimal", "numeric":
		return fmt.Sprintf("%s(%d,%d)", t.Name, t.Precision, t.Scale)
	case "time", "datetime2", "datetimeoffset":
		return fmt.Sprintf("%s(%d)", t.Name, t.Scale)
	case "nvarchar", "varchar", "varbinary", "nchar", "char", "binary":
		// Length is part of what a column holds: the change table keeps the
		// length it was created with, so a column widened afterwards would
		// have its longer values refused or cut by the capture job.
		if t.MaxLen == -1 {
			return t.Name + "(max)"
		}
		return fmt.Sprintf("%s(%d)", t.Name, t.MaxLen)
	}
	return t.Name
}

func (t colType) isBinary() bool {
	return t.Name == "binary" || t.Name == "varbinary" || t.Name == "image"
}

func (t colType) String() string { return t.key() }

// fieldFor is the frame field of a column. The declared type of the block wins
// when there is one, the rule a table read follows; the SQL Server type decides
// otherwise. A type with no faithful mapping is an error naming the column,
// unless the block declares it a string: binary then reads as base64 and
// anything else the engine can cast reads as its text form.
func fieldFor(table, name string, t colType, declared string) (frame.Field, error) {
	if t.Name == "timestamp" || t.Name == "rowversion" {
		return frame.Field{}, cdc.Errorf(cdc.ErrUnsupportedType,
			"column %q of %s is a rowversion; its value changes on every update and carries no data, so the stream will not read it. "+
				"Leave it out of the capture instance's @captured_column_list", name, table)
	}
	if declared != "" {
		f := frame.FieldFromContract(name, declared)
		if t.isBinary() && f.Kind != frame.KindString {
			return frame.Field{}, cdc.Errorf(cdc.ErrUnsupportedType,
				"column %q of %s is %s and is declared %s; binary data is carried only as a string, which is its base64 text", name, table, t.Name, declared)
		}
		return f, nil
	}
	switch t.Name {
	case "tinyint", "smallint", "int", "bigint":
		return frame.Field{Name: name, Kind: frame.KindInt}, nil
	case "bit":
		return frame.Field{Name: name, Kind: frame.KindBool}, nil
	case "float", "real":
		return frame.Field{Name: name, Kind: frame.KindFloat}, nil
	case "decimal", "numeric":
		if t.Precision >= 1 && t.Precision <= decimal.MaxPrecision && t.Scale >= 0 && t.Scale <= t.Precision {
			return frame.DecimalField(name, int32(t.Precision), int32(t.Scale)), nil // #nosec G115 -- precision is in 1..decimal.MaxPrecision (38) and scale in 0..precision, checked on the line above
		}
		return frame.Field{Name: name, Kind: frame.KindString}, nil // text keeps every digit
	case "money":
		// ±922,337,203,685,477.5807: nineteen digits, four of them places.
		return frame.DecimalField(name, 19, 4), nil
	case "smallmoney":
		return frame.DecimalField(name, 10, 4), nil
	case "date":
		return frame.Field{Name: name, Kind: frame.KindDate}, nil
	case "datetime", "datetime2", "smalldatetime", "datetimeoffset":
		return frame.Field{Name: name, Kind: frame.KindTimestamp}, nil
	case "time", "char", "nchar", "varchar", "nvarchar", "text", "ntext", "xml", "uniqueidentifier", "sysname":
		return frame.Field{Name: name, Kind: frame.KindString}, nil
	}
	return frame.Field{}, cdc.Errorf(cdc.ErrUnsupportedType,
		"column %q of %s is %s, which has no mapping; declare it as a string in the block to read it as text (binary types as base64)", name, table, t.Name)
}

// selectExpr is how a column is read so that the driver hands back one thing
// per type and nothing is rounded on the way: exact numerics and money as
// text (a float64 would lose digits), uniqueidentifier and xml as text.
func selectExpr(quoted string, t colType) string {
	switch t.Name {
	case "uniqueidentifier":
		return fmt.Sprintf("CAST(%s AS char(36))", quoted)
	case "xml":
		return fmt.Sprintf("CAST(%s AS nvarchar(max))", quoted)
	case "money", "smallmoney":
		return fmt.Sprintf("CONVERT(varchar(32), %s, 2)", quoted) // style 2: four digits, no separators
	case "decimal", "numeric":
		return fmt.Sprintf("CAST(%s AS varchar(64))", quoted)
	case "time":
		return fmt.Sprintf("CAST(%s AS varchar(16))", quoted)
	case "binary", "varbinary", "image":
		return fmt.Sprintf("CAST(%s AS varbinary(max))", quoted)
	case "tinyint", "smallint", "int", "bigint", "bit", "float", "real", "date", "datetime", "datetime2", "smalldatetime", "datetimeoffset",
		"char", "nchar", "varchar", "nvarchar", "text", "ntext", "sysname":
		return quoted
	}
	return fmt.Sprintf("CAST(%s AS nvarchar(max))", quoted)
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
			if t.Name == "date" {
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
		if v, ok := raw.(time.Time); ok {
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
