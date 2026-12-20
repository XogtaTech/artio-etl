package mysql

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/decimal"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/sources"
)

// The type mapping, from the MySQL type to the frame kind, when the block
// declares nothing (a declared type wins, as on a table read):
//
//	TINYINT .. BIGINT, YEAR, BIT(n<=63)  bigint   BIGINT UNSIGNED and BIT(64) are bigint too, and
//	                                              a value above 2^63-1 is REFUSED (CDC_VALUE_OUT_OF_RANGE)
//	                                              rather than wrapped; declare the column string or
//	                                              double to carry it
//	DECIMAL(p<=38,s)                     decimal(p,s), exact (MySQL's DECIMAL stops at 65 digits;
//	                                              wider than 38 is a string, every digit kept)
//	FLOAT, DOUBLE                        double (a FLOAT is widened exactly)
//	DATE                                 date            ('0000-00-00' is null)
//	DATETIME, TIMESTAMP                  timestamp       (see below; zero dates are null)
//	TIME                                 string          "[-]HH:MM:SS[.ffffff]" (MySQL's TIME exceeds a time of day)
//	CHAR, VARCHAR, TEXT, ENUM, SET       string          (utf8mb4, utf8mb3, ascii as is; latin1 converted; any other
//	                                                      character set is refused: CDC_CHARSET)
//	JSON                                 string          compact JSON text
//	BINARY, VARBINARY, BLOB, GEOMETRY    string          the raw bytes, as a table read of them gives
//
// Time zones. A DATETIME has no zone: its wall-clock reading is carried as that
// reading in UTC. A TIMESTAMP is an instant, stored as UTC seconds in the log,
// and is carried as that instant, whatever the session time_zone of the writer.
// The snapshot reads under time_zone='+00:00' so it agrees.

// colDesc is one column as the connector knows it, from whichever source
// described it: the binlog's TABLE_MAP, information_schema or a parsed DDL.
type colDesc struct {
	Name string
	// Kind is the canonical type family: tinyint, smallint, mediumint, int,
	// bigint, decimal, float, double, bit, timestamp, datetime, time, date,
	// year, enum, set, json, string, binary or geometry.
	Kind     string
	Unsigned bool
	Prec     int // decimal precision; bit width
	Scale    int
	Charset  string // for string and, when a collation is known, enum/set
	Enum     []string
	// Len is the byte length of a BINARY(n), which the log sends without its
	// trailing zero padding and a query returns with it.
	Len int
}

// typeKey is what a change of type is judged by. Widening a VARCHAR, adding an
// ENUM member or changing a DATETIME's fractional digits is not one; INT to
// VARCHAR, DECIMAL(10,2) to DECIMAL(12,4) or signed to unsigned is.
func (d colDesc) typeKey() string {
	k := d.Kind
	if d.Unsigned {
		k += " unsigned"
	}
	if d.Kind == "decimal" {
		k = fmt.Sprintf("decimal(%d,%d)", d.Prec, d.Scale)
	}
	return k
}

// label is the type as an operator would write it.
func (d colDesc) label() string {
	if d.Kind == "decimal" {
		return fmt.Sprintf("decimal(%d,%d)", d.Prec, d.Scale)
	}
	if d.Unsigned {
		return d.Kind + " unsigned"
	}
	return d.Kind
}

// fieldFor is the frame field of a column.
func fieldFor(d colDesc, declared string) frame.Field {
	if declared != "" {
		return frame.FieldFromContract(d.Name, declared)
	}
	switch d.Kind {
	case "tinyint", "smallint", "mediumint", "int", "bigint", "year", "bit":
		return frame.Field{Name: d.Name, Kind: frame.KindInt}
	case "float", "double":
		return frame.Field{Name: d.Name, Kind: frame.KindFloat}
	case "decimal":
		if d.Prec >= 1 && d.Prec <= decimal.MaxPrecision && d.Scale >= 0 && d.Scale <= d.Prec {
			return frame.DecimalField(d.Name, int32(d.Prec), int32(d.Scale)) // #nosec G115 -- precision is in 1..decimal.MaxPrecision (38) and scale in 0..precision, checked on the line above
		}
		return frame.Field{Name: d.Name, Kind: frame.KindString}
	case "date":
		return frame.Field{Name: d.Name, Kind: frame.KindDate}
	case "datetime", "timestamp":
		return frame.Field{Name: d.Name, Kind: frame.KindTimestamp}
	}
	return frame.Field{Name: d.Name, Kind: frame.KindString}
}

// charsetOK is what the connector can turn into UTF-8.
func charsetOK(cs string) bool {
	switch strings.ToLower(cs) {
	case "", "utf8mb4", "utf8mb3", "utf8", "ascii", "latin1", "binary":
		return true
	}
	return false
}

func checkCharset(table string, d colDesc) error {
	if (d.Kind == "string" || d.Kind == "enum" || d.Kind == "set") && !charsetOK(d.Charset) {
		return cdc.Errorf(cdc.ErrCharset,
			"column %q of %s uses character set %s, which this connector does not convert to UTF-8; "+
				"convert it with ALTER TABLE %s MODIFY %s ... CHARACTER SET utf8mb4", d.Name, table, d.Charset, table, d.Name)
	}
	return nil
}

// parseTypeText reads a column type as MySQL writes it in COLUMN_TYPE or in
// a DDL statement: "bigint unsigned", "decimal(10,2)", "varchar(20) character
// set latin1", "enum('a','b')".
func parseTypeText(name, text string) (colDesc, bool) {
	toks := lexType(text)
	if len(toks) == 0 {
		return colDesc{}, false
	}
	d := colDesc{Name: name}
	base := strings.ToLower(toks[0])
	// A parenthesised argument list follows the base word.
	var args string
	rest := toks[1:]
	if len(rest) > 0 && rest[0] == "(" {
		depth, i := 0, 0
		var b strings.Builder
		for ; i < len(rest); i++ {
			switch rest[i] {
			case "(":
				depth++
				if depth == 1 {
					continue
				}
			case ")":
				depth--
				if depth == 0 {
					i++
					goto done
				}
			}
			b.WriteString(rest[i])
		}
	done:
		args = b.String()
		rest = rest[i:]
	}
	for i := 0; i < len(rest); i++ {
		switch strings.ToLower(rest[i]) {
		case "unsigned":
			d.Unsigned = true
		case "character", "charset":
			j := i + 1
			if strings.EqualFold(rest[i], "character") && j < len(rest) && strings.EqualFold(rest[j], "set") {
				j++
			}
			if j < len(rest) {
				d.Charset = strings.ToLower(rest[j])
				i = j
			}
		case "ascii":
			d.Charset = "ascii"
		case "unicode":
			d.Charset = "ucs2"
		case "binary":
			// CHAR(10) BINARY is a binary-collated string, still text.
		}
	}
	nums := func() []int {
		var out []int
		for _, p := range strings.Split(args, ",") {
			if n, err := strconv.Atoi(strings.TrimSpace(p)); err == nil {
				out = append(out, n)
			}
		}
		return out
	}
	switch base {
	case "tinyint", "smallint", "mediumint", "int", "bigint":
		d.Kind = base
	case "integer":
		d.Kind = "int"
	case "bool", "boolean":
		d.Kind = "tinyint"
	case "decimal", "numeric", "dec", "fixed":
		d.Kind = "decimal"
		d.Prec, d.Scale = 10, 0
		if n := nums(); len(n) >= 1 {
			d.Prec = n[0]
			if len(n) >= 2 {
				d.Scale = n[1]
			}
		}
	case "float":
		d.Kind = "float"
	case "double", "real":
		d.Kind = "double"
	case "bit":
		d.Kind, d.Prec = "bit", 1
		if n := nums(); len(n) >= 1 {
			d.Prec = n[0]
		}
	case "date":
		d.Kind = "date"
	case "datetime":
		d.Kind = "datetime"
	case "timestamp":
		d.Kind = "timestamp"
	case "time":
		d.Kind = "time"
	case "year":
		d.Kind = "year"
	case "json":
		d.Kind = "json"
	case "enum", "set":
		d.Kind = base
		d.Enum = splitQuoted(args)
	case "char", "varchar", "tinytext", "text", "mediumtext", "longtext", "nchar", "nvarchar", "national":
		d.Kind = "string"
		// The charset, if the text names none, is the table's default, which
		// the caller resolves when it knows it.
	case "binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob":
		d.Kind, d.Charset = "binary", "binary"
		if n := nums(); base == "binary" && len(n) >= 1 {
			d.Len = n[0]
		} else if base == "binary" {
			d.Len = 1
		}
	case "geometry", "point", "linestring", "polygon", "multipoint", "multilinestring", "multipolygon", "geometrycollection", "geomcollection":
		d.Kind = "geometry"
	case "vector":
		return colDesc{}, false
	default:
		return colDesc{}, false
	}
	if d.Kind != "decimal" && d.Kind != "bit" {
		d.Prec, d.Scale = 0, 0
	}
	return d, true
}

// lexType splits a type into words and punctuation, keeping quoted strings
// whole with their quotes.
func lexType(s string) []string {
	var out []string
	i := 0
	for i < len(s) {
		c := s[i]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			i++
		case c == '(' || c == ')' || c == ',':
			out = append(out, string(c))
			i++
		case c == '\'' || c == '"':
			j := i + 1
			for j < len(s) {
				if s[j] == '\\' {
					j += 2
					continue
				}
				if s[j] == c {
					if j+1 < len(s) && s[j+1] == c {
						j += 2
						continue
					}
					break
				}
				j++
			}
			if j >= len(s) {
				j = len(s) - 1
			}
			out = append(out, s[i:j+1])
			i = j + 1
		default:
			j := i
			for j < len(s) && !strings.ContainsRune(" \t\n\r(),'\"", rune(s[j])) {
				j++
			}
			out = append(out, s[i:j])
			i = j
		}
	}
	return out
}

// splitQuoted reads the members of an ENUM or SET argument list.
func splitQuoted(args string) []string {
	var out []string
	for _, t := range lexType(args) {
		if len(t) >= 2 && (t[0] == '\'' || t[0] == '"') {
			q := t[0]
			body := t[1 : len(t)-1]
			body = strings.ReplaceAll(body, string([]byte{q, q}), string(q))
			body = strings.ReplaceAll(body, `\'`, "'")
			out = append(out, body)
		}
	}
	return out
}

// --- values ------------------------------------------------------------------

// A raw value is what a source hands over; normal is what the type family
// reduces it to, the same whether it came from the log or from a query:
// nil, int64, uint64 (only above the int64 range), float64 or string.

// cp1252 holds the code points of bytes 0x80..0x9F, where MySQL's latin1 (which
// is Windows-1252) and ISO 8859-1 differ.
var cp1252 = [32]rune{
	0x20AC, 0x81, 0x201A, 0x0192, 0x201E, 0x2026, 0x2020, 0x2021, 0x02C6, 0x2030, 0x0160, 0x2039, 0x0152, 0x8D, 0x017D, 0x8F,
	0x90, 0x2018, 0x2019, 0x201C, 0x201D, 0x2022, 0x2013, 0x2014, 0x02DC, 0x2122, 0x0161, 0x203A, 0x0153, 0x9D, 0x017E, 0x0178,
}

func latin1ToUTF8(b []byte) string {
	ascii := true
	for _, c := range b {
		if c >= 0x80 {
			ascii = false
			break
		}
	}
	if ascii {
		return string(b)
	}
	var sb strings.Builder
	for _, c := range b {
		switch {
		case c < 0x80:
			sb.WriteByte(c)
		case c < 0xA0:
			sb.WriteRune(cp1252[c-0x80])
		default:
			sb.WriteRune(rune(c))
		}
	}
	return sb.String()
}

// text turns the bytes of a character column into a string.
func text(b []byte, charset string) string {
	if strings.EqualFold(charset, "latin1") {
		return latin1ToUTF8(b)
	}
	return string(b)
}

func compactJSON(s string) string {
	if s == "" {
		return s
	}
	var buf bytes.Buffer
	if err := json.Compact(&buf, []byte(s)); err != nil {
		return s
	}
	return buf.String()
}

// normalLog reduces a value the binlog parser produced.
func normalLog(v any, d colDesc) (any, error) {
	switch x := v.(type) {
	case nil:
		return nil, nil
	case int8:
		return signedInt(int64(x), 8, d), nil
	case int16:
		return signedInt(int64(x), 16, d), nil
	case int32:
		if d.Kind == "mediumint" {
			return signedInt(int64(x), 24, d), nil
		}
		return signedInt(int64(x), 32, d), nil
	case int:
		return int64(x), nil // YEAR
	case int64:
		switch d.Kind {
		case "bit":
			if d.Prec >= 64 && x < 0 {
				return uint64(x), nil // #nosec G115 -- a BIT(64) value arrives as the int64 holding its 64 bits; uint64 gives back the unsigned bit pattern
			}
			return x, nil
		case "enum":
			if x >= 1 && int(x) <= len(d.Enum) {
				return d.Enum[x-1], nil
			}
			return "", nil
		case "set":
			var parts []string
			for i, m := range d.Enum {
				if x&(1<<uint(i)) != 0 {
					parts = append(parts, m)
				}
			}
			return strings.Join(parts, ","), nil
		}
		if d.Unsigned && x < 0 {
			return uint64(x), nil // #nosec G115 -- an UNSIGNED BIGINT arrives from go-mysql as the int64 with the same 64 bits; uint64 gives back the unsigned value
		}
		return x, nil
	case uint64:
		return x, nil
	case float32:
		return float64(x), nil
	case float64:
		return x, nil
	case string:
		switch d.Kind {
		case "json":
			return compactJSON(x), nil
		case "string":
			return text([]byte(x), d.Charset), nil
		}
		return padBinary(x, d), nil
	case []byte:
		switch d.Kind {
		case "json":
			return compactJSON(string(x)), nil
		case "string":
			return text(x, d.Charset), nil
		}
		return padBinary(string(x), d), nil
	case bool:
		if x {
			return int64(1), nil
		}
		return int64(0), nil
	}
	return nil, cdc.Errorf(cdc.ErrProtocol, "a value of Go type %T for a %s column cannot be read", v, d.Kind)
}

// padBinary restores the zero padding of a BINARY(n).
func padBinary(s string, d colDesc) string {
	if d.Kind == "binary" && d.Len > len(s) {
		return s + strings.Repeat("\x00", d.Len-len(s))
	}
	return s
}

// signedInt widens an integer the log delivers sign-extended: an unsigned
// column's bits are reinterpreted at the column's own width.
func signedInt(x int64, bits uint, d colDesc) int64 {
	if d.Unsigned && x < 0 {
		return x & (1<<bits - 1)
	}
	return x
}

// normalQuery reduces a value a text-protocol query returned (raw bytes).
func normalQuery(b []byte, d colDesc) (any, error) {
	if b == nil {
		return nil, nil
	}
	s := string(b)
	switch d.Kind {
	case "tinyint", "smallint", "mediumint", "int", "bigint", "year":
		if d.Unsigned && d.Kind == "bigint" {
			u, err := strconv.ParseUint(s, 10, 64) // nosemgrep: trailofbits.go.string-to-int-signedness-cast.string-to-int-signedness-cast -- the value is checked against math.MaxInt64 before the conversion
			if err != nil {
				return nil, fmt.Errorf("column %q: %q is not an integer", d.Name, s)
			}
			if u > math.MaxInt64 {
				return u, nil
			}
			return int64(u), nil
		}
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("column %q: %q is not an integer", d.Name, s)
		}
		return n, nil
	case "bit":
		var u uint64
		for _, c := range b {
			u = u<<8 | uint64(c)
		}
		if u > math.MaxInt64 {
			return u, nil
		}
		return int64(u), nil
	case "float", "double":
		f, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return nil, fmt.Errorf("column %q: %q is not a number", d.Name, s)
		}
		return f, nil
	case "json":
		return compactJSON(s), nil
	case "string":
		// The query connection is utf8mb4, so the server has converted.
		return s, nil
	}
	return s, nil
}

// coerce makes a normal value the field's kind.
func coerce(v any, f frame.Field, d colDesc, table string) (frame.Value, error) {
	if v == nil {
		return frame.NullOf(f.Kind), nil
	}
	switch f.Kind {
	case frame.KindString:
		switch x := v.(type) {
		case string:
			return frame.Str(x), nil
		case int64:
			return frame.Str(strconv.FormatInt(x, 10)), nil
		case uint64:
			return frame.Str(strconv.FormatUint(x, 10)), nil
		case float64:
			return frame.Str(strconv.FormatFloat(x, 'g', -1, 64)), nil
		}
	case frame.KindInt:
		switch x := v.(type) {
		case int64:
			return frame.Int(x), nil
		case uint64:
			return frame.Value{}, cdc.Errorf(cdc.ErrValueOutOfRange,
				"column %q of %s holds %d, above the largest bigint (%d); declare the column in the block as string, double or decimal(18,0) to carry it, or narrow the values",
				d.Name, table, x, int64(math.MaxInt64))
		case float64:
			return frame.Int(int64(x)), nil
		case string:
			if n, err := strconv.ParseInt(x, 10, 64); err == nil {
				return frame.Int(n), nil
			}
			return sources.ParseText(x, f), nil
		}
	case frame.KindFloat:
		switch x := v.(type) {
		case float64:
			return frame.Float(x), nil
		case int64:
			return frame.Float(float64(x)), nil
		case uint64:
			return frame.Float(float64(x)), nil
		case string:
			return sources.ParseText(x, f), nil
		}
	case frame.KindBool:
		switch x := v.(type) {
		case int64:
			return frame.Bool(x != 0), nil
		case uint64:
			return frame.Bool(x != 0), nil
		case string:
			return frame.Bool(x == "1" || strings.EqualFold(x, "true")), nil
		}
	case frame.KindDate, frame.KindTimestamp:
		if s, ok := v.(string); ok {
			return parseTemporal(s, f), nil
		}
	case frame.KindDecimal:
		switch x := v.(type) {
		case string:
			if u, err := decimal.ParseWide(x, f.Scale()); err == nil {
				return frame.DecimalOf(u, f.Scale(), 0), nil
			}
			return frame.NullOf(f.Kind), nil
		case int64:
			if u, err := decimal.RescaleWide(decimal.I128(x), 0, f.Scale()); err == nil {
				return frame.DecimalOf(u, f.Scale(), 0), nil
			}
			return frame.NullOf(f.Kind), nil
		}
	}
	if s, ok := v.(string); ok {
		return sources.ParseText(s, f), nil
	}
	return frame.NullOf(f.Kind), nil
}

// parseTemporal reads MySQL's DATE, DATETIME and TIMESTAMP text. A zero date
// ("0000-00-00") is not a date and is null, as the Go MySQL driver reads it.
func parseTemporal(s string, f frame.Field) frame.Value {
	if strings.HasPrefix(s, "0000-00-00") || len(s) >= 10 && (s[5:7] == "00" || s[8:10] == "00") {
		return frame.NullOf(f.Kind)
	}
	for _, layout := range []string{"2006-01-02 15:04:05.999999999", "2006-01-02 15:04:05", "2006-01-02"} {
		if t, err := time.ParseInLocation(layout, s, time.UTC); err == nil {
			if f.Kind == frame.KindDate {
				return frame.Date(t.UTC())
			}
			return frame.Time(t.UTC())
		}
	}
	return frame.NullOf(f.Kind)
}
