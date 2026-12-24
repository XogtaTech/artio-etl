package sources

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/decimal"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// cellAdjusters returns the per-column fixes a driver's values need before
// they mean what the database meant, or nil when none does.
//
// trino-go-client parses a zone-less DATE, TIME or TIMESTAMP in the process's
// local zone (time.Local), so the same row read on a machine in New York and
// one in Kolkata landed as different instants, and a DATE east of UTC landed
// as the day before. A zone-less value is a wall clock, which this engine
// reads as UTC (as a Postgres session here is pinned to UTC): it is rebuilt in
// UTC from the fields the driver parsed. A TIME has no date and the contract
// no time type, so it becomes its own text at its precision, 15:04:05.fff. And a REAL travels
// as JSON text, which the driver parses as a float64 — not the float32 the
// column holds (REAL 0.1 arrived as 0.1, not 0.10000000149011612); it is
// narrowed back, which is the value Trino holds and the one Spark's JDBC
// read widens to a double.
//
// go-sql-driver/mysql (from 1.11) hands a BIGINT UNSIGNED above 2^63-1 back
// as its decimal text rather than a uint64. Read back into a uint64, it
// meets the rule every unsigned integer does here (convert: a value the
// declared type cannot hold is a null), where the text would have been
// parsed by the declared type's own rules instead: a bool column read it as
// false, a timestamp column as null.
func cellAdjusters(driver string, rows *sql.Rows) []func(any) any {
	if driver != "trino" && driver != "mysql" && driver != "odbc" {
		return nil
	}
	types, err := rows.ColumnTypes()
	if err != nil {
		return nil
	}
	if driver == "odbc" {
		out := make([]func(any) any, len(types))
		for i := range out {
			out[i] = odbcWallClock
		}
		return out
	}
	var out []func(any) any
	set := func(i int, f func(any) any) {
		if out == nil {
			out = make([]func(any) any, len(types))
		}
		out[i] = f
	}
	for i, ct := range types {
		if driver == "mysql" {
			if strings.ToUpper(ct.DatabaseTypeName()) == "UNSIGNED BIGINT" {
				set(i, unsignedFromText)
			}
			continue
		}
		switch strings.ToUpper(ct.DatabaseTypeName()) {
		case "DATE", "TIMESTAMP":
			set(i, func(v any) any {
				if t, ok := v.(time.Time); ok {
					return wallClockUTC(t)
				}
				return v
			})
		case "TIME":
			layout := "15:04:05"
			if p, _, ok := ct.DecimalSize(); ok && p > 0 && p <= 9 {
				layout += "." + strings.Repeat("0", int(p)) // TIME(3) is 12:34:56.789, as Trino prints it
			}
			set(i, func(v any) any {
				if t, ok := v.(time.Time); ok {
					return t.Format(layout)
				}
				return v
			})
		case "REAL":
			set(i, func(v any) any {
				if f, ok := v.(float64); ok {
					return float32(f)
				}
				return v
			})
		}
	}
	return out
}

// unsignedFromText reads an unsigned integer a driver sent as text back into
// the uint64 it is, and leaves anything else alone.
func unsignedFromText(v any) any {
	var text string
	switch t := v.(type) {
	case []byte:
		text = string(t)
	case string:
		text = t
	default:
		return v
	}
	if n, err := strconv.ParseUint(text, 10, 64); err == nil {
		return n
	}
	return v
}

// odbcWallClock is a value the ODBC driver returned, with a date or time read
// as a UTC wall clock. ODBC's date and timestamp types carry no zone and the
// driver fills them in with the process's (time.Local), so the same row read in
// New York and in Kolkata was two instants, and a DATE east of UTC the day
// before. Anything else is returned as it is.
func odbcWallClock(v any) any {
	if t, ok := v.(time.Time); ok {
		return wallClockUTC(t)
	}
	return v
}

// wallClockUTC is the same wall clock read in UTC.
func wallClockUTC(t time.Time) time.Time {
	return time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), time.UTC)
}

// declaredCase gives each column the spelling the document declared it with.
// Oracle folds an unquoted identifier to upper case, so a document that reads
// "id" gets "ID" back; every later stage looks columns up by the declared
// name. A column the document does not declare keeps what the database says.
func declaredCase(names []string, cols []contract.Column) []string {
	out := make([]string, len(names))
	for i, n := range names {
		out[i] = n
		for _, c := range cols {
			if strings.EqualFold(c.Name, n) {
				out[i] = c.Name
				break
			}
		}
	}
	return out
}

// convert coerces a driver value into a typed frame value.
//
// The drivers hand back what their wire protocol carries, not a database/sql
// standard type: ClickHouse's gives each integer width its own Go type
// (int8, uint16, uint64...), a big.Int for the 128- and 256-bit ones, and a
// *string for LowCardinality(Nullable(String)). Before those were handled
// here they fell through to the text default, and a text value staged into
// an integer column landed as 0 — an Int8 of -128 read as 0 with no error.
// An integer the declared type cannot hold (a UInt64 past 2^63-1) is a null,
// as an over-precise decimal is: never a wrapped number.
func convert(v any, k frame.Kind, scale int32) frame.Value {
	v = derefDriverValue(v)
	if v == nil {
		return frame.NullOf(k)
	}
	if i, isInt, fits := integerOf(v); isInt {
		switch k {
		case frame.KindInt, frame.KindFloat, frame.KindDecimal, frame.KindBool:
			if !fits {
				return frame.NullOf(k)
			}
			switch k {
			case frame.KindInt:
				return frame.Int(i)
			case frame.KindFloat:
				return frame.Float(float64(i))
			case frame.KindBool:
				return frame.Bool(i != 0)
			}
			if unscaled, err := decimal.RescaleWide(decimal.I128(i), 0, scale); err == nil {
				return frame.DecimalOf(unscaled, scale, 0)
			}
			return frame.NullOf(k)
		}
	}
	if b, ok := v.(big.Int); ok {
		v = b.String() // a value whose String is on the pointer prints as a struct
	}
	switch k {
	case frame.KindDecimal:
		// Never through float64. A driver hands numeric back as bytes or a
		// string precisely because it does not fit a float, and routing it
		// through one here would undo the whole point of the type.
		switch t := v.(type) {
		case []byte:
			return decimalFrom(string(t), scale)
		case string:
			return decimalFrom(t, scale)
		case int64:
			if unscaled, err := decimal.RescaleWide(decimal.I128(t), 0, scale); err == nil {
				return frame.DecimalOf(unscaled, scale, 0)
			}

			return frame.NullOf(k)
		case fmt.Stringer:
			// A driver's own decimal type (ClickHouse hands back one for a
			// Decimal column): its text is every digit, exactly.
			return decimalFrom(t.String(), scale)
		}

		return frame.NullOf(k)
	case frame.KindInt:
		switch t := v.(type) {
		case int64:
			return frame.Int(t)
		case int32:
			return frame.Int(int64(t))
		case float64:
			return frame.Int(int64(t))
		case []byte:
			return parseInto(string(t), k)
		case string:
			return parseInto(t, k)
		}
	case frame.KindFloat:
		switch t := v.(type) {
		case float64:
			return frame.Float(t)
		case float32:
			return frame.Float(float64(t))
		case int64:
			return frame.Float(float64(t))
		case []byte:
			return parseInto(string(t), k)
		case string:
			return parseInto(t, k)
		}
	case frame.KindBool:
		switch t := v.(type) {
		case bool:
			return frame.Bool(t)
		case int64:
			return frame.Bool(t != 0)
		case []byte:
			return frame.Bool(string(t) == "1" || strings.EqualFold(string(t), "true"))
		}
	case frame.KindDate, frame.KindTimestamp:
		switch t := v.(type) {
		case time.Time:
			if k == frame.KindDate {
				return frame.Date(t.UTC())
			}
			return frame.Time(t.UTC())
		case []byte:
			return parseInto(string(t), k)
		case string:
			return parseInto(t, k)
		}
	}
	// Default: render whatever arrived as text.
	switch t := v.(type) {
	case []byte:
		return frame.Str(string(t))
	case string:
		return frame.Str(t)
	case time.Time:
		return frame.Str(t.UTC().Format(time.RFC3339))
	default:
		if _, ok := t.(fmt.Stringer); !ok {
			if text, ok := nestedText(t); ok {
				return frame.Str(text)
			}
		}
		return frame.Str(fmt.Sprint(t))
	}
}

// derefDriverValue unwraps a pointer a driver returned for a nullable cell —
// nil is a null — and leaves alone a pointer whose String is the value.
func derefDriverValue(v any) any {
	if v == nil {
		return nil
	}
	if b, ok := v.(*big.Int); ok {
		if b == nil {
			return nil
		}
		return *b
	}
	if _, ok := v.(fmt.Stringer); ok {
		return v
	}
	rv := reflect.ValueOf(v)
	for rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return nil
		}
		rv = rv.Elem()
	}
	return rv.Interface()
}

// integerOf reads any Go integer a driver may return, and a big.Int, as an
// int64: isInt says the value was an integer, fits that it is within int64.
func integerOf(v any) (i int64, isInt, fits bool) {
	switch t := v.(type) {
	case int64:
		return t, true, true
	case int32:
		return int64(t), true, true
	case int16:
		return int64(t), true, true
	case int8:
		return int64(t), true, true
	case int:
		return int64(t), true, true
	case uint8:
		return int64(t), true, true
	case uint16:
		return int64(t), true, true
	case uint32:
		return int64(t), true, true
	case uint64:
		return int64(t), true, t <= math.MaxInt64 // #nosec G115 -- fits is t <= MaxInt64, and its only caller returns a null rather than the int64 when fits is false
	case uint:
		return int64(t), true, uint64(t) <= math.MaxInt64 // #nosec G115 -- fits is t <= MaxInt64, and its only caller returns a null rather than the int64 when fits is false
	case big.Int:
		return t.Int64(), true, t.IsInt64()
	}
	return 0, false, false
}

// nestedText renders an array, map or tuple a driver returned, for a column
// declared string, as JSON text with map keys sorted — the database's value,
// not Go's %v of it ("[1 2]", "map[k:1]"). It reports false for anything
// that is not a container.
func nestedText(v any) (string, bool) {
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Slice, reflect.Array, reflect.Map:
	default:
		return "", false
	}
	var b strings.Builder
	writeNested(&b, rv)
	return b.String(), true
}

func writeNested(b *strings.Builder, rv reflect.Value) {
	for rv.Kind() == reflect.Pointer || rv.Kind() == reflect.Interface {
		if rv.IsNil() {
			b.WriteString("null")
			return
		}
		rv = rv.Elem()
	}
	if rv.CanInterface() {
		switch t := rv.Interface().(type) {
		case time.Time:
			b.WriteString(strconv.Quote(t.UTC().Format(time.RFC3339Nano)))
			return
		case big.Int:
			b.WriteString(t.String())
			return
		case json.Number: // trino-go-client's number inside an array, map or row
			b.WriteString(t.String())
			return
		case fmt.Stringer:
			b.WriteString(strconv.Quote(t.String()))
			return
		}
	}
	switch rv.Kind() {
	case reflect.Slice, reflect.Array:
		b.WriteByte('[')
		for i := 0; i < rv.Len(); i++ {
			if i > 0 {
				b.WriteByte(',')
			}
			writeNested(b, rv.Index(i))
		}
		b.WriteByte(']')
	case reflect.Map:
		keys := rv.MapKeys()
		text := make([]string, len(keys))
		for i, k := range keys {
			var kb strings.Builder
			writeNested(&kb, k)
			text[i] = kb.String()
		}
		order := make([]int, len(keys))
		for i := range order {
			order[i] = i
		}
		sort.Slice(order, func(a, c int) bool { return text[order[a]] < text[order[c]] })
		b.WriteByte('{')
		for n, i := range order {
			if n > 0 {
				b.WriteByte(',')
			}
			if keys[i].Kind() == reflect.String {
				b.WriteString(text[i])
			} else {
				b.WriteString(strconv.Quote(text[i]))
			}
			b.WriteByte(':')
			writeNested(b, rv.MapIndex(keys[i]))
		}
		b.WriteByte('}')
	case reflect.String:
		b.WriteString(strconv.Quote(rv.String()))
	case reflect.Bool:
		b.WriteString(strconv.FormatBool(rv.Bool()))
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		b.WriteString(strconv.FormatInt(rv.Int(), 10))
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		b.WriteString(strconv.FormatUint(rv.Uint(), 10))
	case reflect.Float32:
		b.WriteString(strconv.FormatFloat(rv.Float(), 'g', -1, 32))
	case reflect.Float64:
		b.WriteString(strconv.FormatFloat(rv.Float(), 'g', -1, 64))
	default:
		b.WriteString(strconv.Quote(fmt.Sprint(rv.Interface())))
	}
}

func parseInto(s string, k frame.Kind) frame.Value { return parseIntoField(s, frame.Field{Kind: k}) }

// parseIntoField reads a driver's text into the declared type.
//
// It takes the field rather than the kind because a decimal is not a type
// without its scale: "12.5" is 125 at scale 1 and 1250 at scale 2, and a
// parser told only "decimal" has to guess. When the decimal kind was added,
// this function was not given a case for it, so a text column declared
// decimal fell past every case to the null at the bottom — a money column
// that read as empty rather than as wrong, which is harder to notice and no
// better.
func parseIntoField(s string, f frame.Field) frame.Value {
	s = strings.TrimSpace(s)
	k := f.Kind
	switch k {
	case frame.KindDecimal:
		// At the column's own scale, so the value that lands is the value the
		// schema promised. A string that is not a number stays null, as it
		// does for every other kind here.
		unscaled, err := decimal.ParseWide(s, f.Scale())
		if err != nil || !unscaled.FitsPrecision(f.Precision()) {
			return frame.NullOf(k)
		}

		return frame.DecimalOf(unscaled, f.Scale(), f.Precision())
	case frame.KindInt:
		var i int64
		if _, err := fmt.Sscanf(s, "%d", &i); err == nil {
			return frame.Int(i)
		}
	case frame.KindFloat:
		var f float64
		if _, err := fmt.Sscanf(s, "%g", &f); err == nil {
			return frame.Float(f)
		}
	case frame.KindDate, frame.KindTimestamp:
		for _, layout := range []string{
			time.RFC3339Nano, time.RFC3339, "2006-01-02 15:04:05", "2006-01-02",
		} {
			if t, err := time.Parse(layout, s); err == nil {
				if k == frame.KindDate {
					return frame.Date(t.UTC())
				}
				return frame.Time(t.UTC())
			}
		}
	}
	return frame.NullOf(k)
}

// decimalFrom parses a driver's textual numeric at the column's scale.
//
// A value carrying more precision than the column declares is a null rather
// than a rounded number: the column said what it holds, and quietly rounding
// a payment to fit is the failure this type exists to prevent. The read
// reports it as a null the quality gate can catch.
func decimalFrom(text string, scale int32) frame.Value {
	if unscaled, err := decimal.Parse(text, scale); err == nil {
		return frame.Decimal(unscaled, scale)
	}
	// Past eighteen digits: the same parse at 128 bits.
	unscaled, err := decimal.ParseWide(text, scale)
	if err != nil {
		return frame.NullOf(frame.KindDecimal)
	}

	return frame.DecimalOf(unscaled, scale, 0)
}
