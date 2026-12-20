package changetable

import (
	"context"
	"database/sql"
	"encoding/hex"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/decimal"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// column is one column of the change table as the database reports it.
type column struct {
	Name      string
	Type      string // the database's name for the type, upper case
	Precision int64
	Scale     int64
	HasSize   bool
}

// typeKey identifies the type for change detection.
func (c column) typeKey() string {
	if c.HasSize {
		return fmt.Sprintf("%s(%d,%d)", c.Type, c.Precision, c.Scale)
	}
	return c.Type
}

// describe reads the columns of a table without reading a row.
func describe(ctx context.Context, db queryer, d dialect, table string) ([]column, error) {
	query := "SELECT * FROM " + d.qualified(table) + " WHERE 1 = 0" // nosemgrep: go.lang.security.audit.database.string-formatted-query.string-formatted-query -- identifiers are quoted by dial.quote/dial.qualified; values are bound
	rows, err := db.QueryContext(ctx, query)
	if err != nil && ctx.Err() == nil {
		// A driver that caches the statement (pgx) refuses it once after the
		// table's columns change ("cached plan must not change result type")
		// and plans it afresh the next time.
		rows, err = db.QueryContext(ctx, query)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	types, err := rows.ColumnTypes()
	if err != nil {
		return nil, err
	}
	out := make([]column, 0, len(types))
	for _, t := range types {
		c := column{Name: t.Name(), Type: strings.ToUpper(t.DatabaseTypeName())}
		c.Precision, c.Scale, c.HasSize = t.DecimalSize()
		out = append(out, c)
	}
	return out, rows.Err()
}

type queryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// fieldFor is the frame field of a column. The declared type of the block wins
// when there is one, the rule a table read follows.
func fieldFor(table string, c column, declared string) (frame.Field, error) {
	if declared != "" {
		return frame.FieldFromContract(c.Name, declared), nil
	}
	t := c.Type
	has := func(subs ...string) bool {
		for _, s := range subs {
			if strings.Contains(t, s) {
				return true
			}
		}
		return false
	}
	switch {
	case has("TIMESTAMP", "DATETIME"):
		return frame.Field{Name: c.Name, Kind: frame.KindTimestamp}, nil
	case t == "DATE":
		return frame.Field{Name: c.Name, Kind: frame.KindDate}, nil
	case has("BOOL") || t == "BIT":
		return frame.Field{Name: c.Name, Kind: frame.KindBool}, nil
	case has("FLOAT", "DOUBLE", "REAL"):
		return frame.Field{Name: c.Name, Kind: frame.KindFloat}, nil
	case has("NUMERIC", "DECIMAL", "NUMBER", "MONEY"):
		if c.HasSize && c.Precision >= 1 && c.Precision <= int64(decimal.MaxPrecision) && c.Scale >= 0 && c.Scale <= c.Precision {
			return frame.DecimalField(c.Name, int32(c.Precision), int32(c.Scale)), nil // #nosec G115 -- precision is in 1..decimal.MaxPrecision (38) and scale in 0..precision, checked on the line above
		}
		return frame.Field{Name: c.Name, Kind: frame.KindString}, nil // text keeps every digit
	case has("INT", "SERIAL") && !has("INTERVAL"):
		return frame.Field{Name: c.Name, Kind: frame.KindInt}, nil
	case has("BYTEA", "BINARY", "BLOB", "IMAGE", "RAW", "BIT DATA"):
		return frame.Field{}, cdc.Errorf(cdc.ErrUnsupportedType,
			"column %q of %s is %s; declare it as a string in the block to read it as base64 text, or leave it out", c.Name, table, c.Type)
	case has("CHAR", "TEXT", "STRING", "UUID", "JSON", "XML", "TIME", "CLOB", "NAME", "ENUM", "SET"):
		return frame.Field{Name: c.Name, Kind: frame.KindString}, nil
	}
	return frame.Field{}, cdc.Errorf(cdc.ErrUnsupportedType,
		"column %q of %s is %s, which has no mapping; declare it as a string in the block to read it as text", c.Name, table, c.Type)
}

// textOf is a control column's value as text: an operation code or a
// transaction id, however the driver typed it.
func textOf(raw any) string {
	switch v := raw.(type) {
	case nil:
		return ""
	case string:
		return strings.TrimSpace(v)
	case []byte:
		return strings.TrimSpace(string(v))
	case int64:
		return strconv.FormatInt(v, 10)
	case int32:
		return strconv.FormatInt(int64(v), 10)
	case int16:
		return strconv.FormatInt(int64(v), 10)
	case float64:
		if v == math.Trunc(v) {
			return strconv.FormatInt(int64(v), 10)
		}
		return strconv.FormatFloat(v, 'g', -1, 64)
	case bool:
		return strconv.FormatBool(v)
	case time.Time:
		return v.UTC().Format(time.RFC3339Nano)
	}
	return fmt.Sprint(raw)
}

// txKeyOf is a transaction column's value as an exact key: binary values as
// hex (never trimmed, a byte that is white space is a byte), anything else as
// its text.
func txKeyOf(raw any) string {
	switch v := raw.(type) {
	case []byte:
		return hex.EncodeToString(v)
	case string:
		return v
	}
	return textOf(raw)
}

// toValue converts what the driver returned for a column into the field's kind.
func toValue(raw any, f frame.Field, typ string) (frame.Value, error) {
	if raw == nil {
		return frame.NullOf(f.Kind), nil
	}
	bad := func() (frame.Value, error) {
		return frame.Value{}, cdc.Errorf(cdc.ErrBadValue, "a %s value %s of column %q does not read as %s", typ, fmt.Sprintf("(%T)", raw), f.Name, f.Kind)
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
			return frame.Str(v.UTC().Format(time.RFC3339Nano)), nil
		}
		return frame.Str(fmt.Sprint(raw)), nil
	case frame.KindInt:
		switch v := raw.(type) {
		case int64:
			return frame.Int(v), nil
		case int32:
			return frame.Int(int64(v)), nil
		case int16:
			return frame.Int(int64(v)), nil
		case bool:
			if v {
				return frame.Int(1), nil
			}
			return frame.Int(0), nil
		case float64:
			if v == math.Trunc(v) && math.Abs(v) < 1<<62 {
				return frame.Int(int64(v)), nil
			}
		case []byte, string:
			if n, err := strconv.ParseInt(textOf(v), 10, 64); err == nil {
				return frame.Int(n), nil
			}
		}
	case frame.KindFloat:
		switch v := raw.(type) {
		case float64:
			return frame.Float(v), nil
		case float32:
			return frame.Float(float64(v)), nil
		case int64:
			return frame.Float(float64(v)), nil
		case []byte, string:
			if x, err := strconv.ParseFloat(textOf(v), 64); err == nil {
				return frame.Float(x), nil
			}
		}
	case frame.KindBool:
		switch v := raw.(type) {
		case bool:
			return frame.Bool(v), nil
		case int64:
			return frame.Bool(v != 0), nil
		case []byte, string:
			switch strings.ToLower(textOf(v)) {
			case "true", "t", "1", "y":
				return frame.Bool(true), nil
			case "false", "f", "0", "n":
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
			return frame.Time(v.UTC()), nil
		case []byte, string:
			if o, err := timeText(textOf(v)); err == nil {
				return frame.Time(o.tm), nil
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
		case float64:
			text = strconv.FormatFloat(v, 'f', -1, 64)
		default:
			return bad()
		}
		if u, err := decimal.ParseWide(strings.TrimSpace(text), f.Scale()); err == nil {
			return frame.DecimalOf(u, f.Scale(), 0), nil
		}
	}
	return bad()
}
