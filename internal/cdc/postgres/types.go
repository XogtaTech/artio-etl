package postgres

import (
	"strconv"
	"strings"
	"time"

	"github.com/xogtatech/artio-etl/internal/decimal"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/sources"
)

// Postgres type OIDs the mapping names. Anything else reads as text, which is
// lossless and what the declared type of a block can narrow.
const (
	oidBool        = 16
	oidInt8        = 20
	oidInt2        = 21
	oidInt4        = 23
	oidOID         = 26
	oidFloat4      = 700
	oidFloat8      = 701
	oidNumeric     = 1700
	oidDate        = 1082
	oidTimestamp   = 1114
	oidTimestamptz = 1184
)

// fieldFor is the frame field of a column. The declared type of the block wins
// when there is one — the rule a table read follows — and the Postgres type
// decides otherwise: integers to bigint, floats to double, numeric(p,s) to an
// exact decimal when it fits, bool, date and timestamp to their kinds, and
// everything else to string.
func fieldFor(name string, oid uint32, typmod int32, declared string) frame.Field {
	if declared != "" {
		return frame.FieldFromContract(name, declared)
	}
	switch oid {
	case oidBool:
		return frame.Field{Name: name, Kind: frame.KindBool}
	case oidInt2, oidInt4, oidInt8, oidOID:
		return frame.Field{Name: name, Kind: frame.KindInt}
	case oidFloat4, oidFloat8:
		return frame.Field{Name: name, Kind: frame.KindFloat}
	case oidDate:
		return frame.Field{Name: name, Kind: frame.KindDate}
	case oidTimestamp, oidTimestamptz:
		return frame.Field{Name: name, Kind: frame.KindTimestamp}
	case oidNumeric:
		if typmod >= 4 {
			p, s := int32((typmod-4)>>16)&0xffff, int32(typmod-4)&0xffff
			if p >= 1 && p <= decimal.MaxPrecision && s >= 0 && s <= p {
				return frame.DecimalField(name, p, s)
			}
		}
		// An unconstrained or wider numeric cannot be an exact decimal here;
		// text keeps every digit.
		return frame.Field{Name: name, Kind: frame.KindString}
	}
	return frame.Field{Name: name, Kind: frame.KindString}
}

// parseValue reads Postgres's text form of a value into a field's type. A
// value that does not read is null, as a table read treats one.
func parseValue(text string, f frame.Field) frame.Value {
	switch f.Kind {
	case frame.KindString:
		return frame.Str(text)
	case frame.KindInt:
		if n, err := strconv.ParseInt(text, 10, 64); err == nil {
			return frame.Int(n)
		}
	case frame.KindFloat:
		if x, err := strconv.ParseFloat(text, 64); err == nil {
			return frame.Float(x)
		}
	case frame.KindBool:
		switch strings.ToLower(text) {
		case "t", "true", "1":
			return frame.Bool(true)
		case "f", "false", "0":
			return frame.Bool(false)
		}
	case frame.KindDate:
		if t, err := time.Parse("2006-01-02", text); err == nil {
			return frame.Date(t.UTC())
		}
	case frame.KindTimestamp:
		for _, layout := range []string{
			"2006-01-02 15:04:05.999999999Z07:00:00",
			"2006-01-02 15:04:05.999999999Z07:00",
			"2006-01-02 15:04:05.999999999Z07",
			"2006-01-02 15:04:05.999999999",
		} {
			if t, err := time.Parse(layout, text); err == nil {
				return frame.Time(t.UTC())
			}
		}
	case frame.KindDecimal:
		if u, err := decimal.ParseWide(text, f.Scale()); err == nil {
			return frame.DecimalOf(u, f.Scale(), 0)
		}
	}
	// What the table read can parse that this did not anticipate.
	return sources.ParseText(text, f)
}
