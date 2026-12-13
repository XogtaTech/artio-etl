package kafka

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
	"time"

	"github.com/xogtatech/artio-etl/internal/decimal"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// colInfo is what a Debezium schema wrapper says about one column: the
// Connect type, the logical type's name and the parameters a decimal needs.
// A record without the wrapper has none of it, and the column's declared type
// has to carry the meaning alone.
type colInfo struct {
	typ       string // int32, int64, string, bytes, struct, ...
	logical   string // io.debezium.time.Timestamp, org.apache.kafka.connect.data.Decimal, ...
	scale     int32
	hasScale  bool
	precision int32
}

// The logical types Debezium and Kafka Connect name. Everything else is read
// by its Connect type.
const (
	ltDate           = "io.debezium.time.Date"
	ltTimestamp      = "io.debezium.time.Timestamp"
	ltMicroTimestamp = "io.debezium.time.MicroTimestamp"
	ltNanoTimestamp  = "io.debezium.time.NanoTimestamp"
	ltZonedTimestamp = "io.debezium.time.ZonedTimestamp"
	ltTime           = "io.debezium.time.Time"
	ltMicroTime      = "io.debezium.time.MicroTime"
	ltNanoTime       = "io.debezium.time.NanoTime"
	ltZonedTime      = "io.debezium.time.ZonedTime"
	ltConnectDate    = "org.apache.kafka.connect.data.Date"
	ltConnectTime    = "org.apache.kafka.connect.data.Time"
	ltConnectTS      = "org.apache.kafka.connect.data.Timestamp"
	ltDecimal        = "org.apache.kafka.connect.data.Decimal"
	ltVarDecimal     = "io.debezium.data.VariableScaleDecimal"
)

type temporalUnit int

const (
	unitNone temporalUnit = iota
	unitDays
	unitMillis
	unitMicros
	unitNanos
	unitZoned    // an ISO-8601 string
	unitTimeMs   // time of day, milliseconds since midnight
	unitTimeUs   // microseconds
	unitTimeNs   // nanoseconds
	unitTimeText // an ISO-8601 time string with an offset
)

func unitOf(logical string) temporalUnit {
	switch logical {
	case ltDate, ltConnectDate:
		return unitDays
	case ltTimestamp, ltConnectTS:
		return unitMillis
	case ltMicroTimestamp:
		return unitMicros
	case ltNanoTimestamp:
		return unitNanos
	case ltZonedTimestamp:
		return unitZoned
	case ltTime, ltConnectTime:
		return unitTimeMs
	case ltMicroTime:
		return unitTimeUs
	case ltNanoTime:
		return unitTimeNs
	case ltZonedTime:
		return unitTimeText
	}
	return unitNone
}

func (u temporalUnit) timeOfDay() bool {
	return u == unitTimeMs || u == unitTimeUs || u == unitTimeNs || u == unitTimeText
}

// valueError says one cell could not be read as its declared type.
type valueError struct{ msg string }

func (e *valueError) Error() string { return e.msg }

func verr(format string, a ...any) error { return &valueError{fmt.Sprintf(format, a...)} }

// bytesToUnscaled reads a Connect Decimal's two's-complement big-endian
// unscaled value from its base64 form.
func bytesToUnscaled(b64 string) (decimal.Int128, error) {
	raw, err := base64.StdEncoding.DecodeString(b64)
	if err != nil {
		return decimal.Int128{}, verr("a decimal's bytes are not base64: %v", err)
	}
	if len(raw) == 0 {
		return decimal.Int128{}, nil
	}
	if len(raw) <= 8 {
		// The common case, without allocating a big.Int: sign-extend.
		var u uint64
		if raw[0]&0x80 != 0 {
			u = math.MaxUint64
		}
		for _, c := range raw {
			u = u<<8 | uint64(c)
		}
		return decimal.I128(int64(u)), nil
	}
	n := new(big.Int).SetBytes(raw)
	if raw[0]&0x80 != 0 {
		n.Sub(n, new(big.Int).Lsh(big.NewInt(1), uint(8*len(raw))))
	}
	u, ok := decimal.FromBig(n)
	if !ok || !u.FitsPrecision(decimal.MaxPrecision) {
		return decimal.Int128{}, verr("a decimal of more than 38 digits does not fit an exact decimal")
	}
	return u, nil
}

// decimalOf reads raw as a Connect Decimal or a VariableScaleDecimal, when it
// is one: a base64 string under a Decimal schema, or the struct
// {"scale":s,"value":"base64"}.
func decimalOf(raw any, ci colInfo) (unscaled decimal.Int128, scale int32, ok bool, err error) {
	switch t := raw.(type) {
	case string:
		if ci.logical != ltDecimal {
			return decimal.Int128{}, 0, false, nil
		}
		u, err := bytesToUnscaled(t)
		return u, ci.scale, true, err
	case map[string]any:
		v, hasV := t["value"].(string)
		sc, hasS := t["scale"].(json.Number)
		if !hasV || !hasS {
			return decimal.Int128{}, 0, false, nil
		}
		s, perr := strconv.ParseInt(string(sc), 10, 32)
		if perr != nil {
			return decimal.Int128{}, 0, true, verr("a variable-scale decimal's scale %q is not an integer", sc)
		}
		u, err := bytesToUnscaled(v)
		return u, int32(s), true, err
	}
	return decimal.Int128{}, 0, false, nil
}

func number(raw any) (json.Number, bool) {
	n, ok := raw.(json.Number)
	return n, ok
}

func intOf(n json.Number) (int64, error) {
	s := string(n)
	if i, err := strconv.ParseInt(s, 10, 64); err == nil {
		return i, nil
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return 0, verr("%q is not a number", s)
	}
	if f != math.Trunc(f) || f > math.MaxInt64 || f < math.MinInt64 {
		return 0, verr("%q is not an integer", s)
	}
	return int64(f), nil
}

// toValue reads one decoded JSON value as the field's declared type.
func toValue(raw any, f frame.Field, ci colInfo) (frame.Value, error) {
	if raw == nil {
		return frame.NullOf(f.Kind), nil
	}
	switch f.Kind {
	case frame.KindString:
		return toString(raw, ci)
	case frame.KindInt:
		if u, s, ok, err := decimalOf(raw, ci); ok {
			if err != nil {
				return frame.Value{}, err
			}
			r, err := decimal.RescaleWide(u, s, 0)
			if err != nil {
				return frame.Value{}, verr("%v", err)
			}
			if !r.IsInt64() {
				return frame.Value{}, verr("%s does not fit a bigint", decimal.FormatWide(u, s))
			}
			return frame.Int(r.Int64()), nil
		}
		switch t := raw.(type) {
		case json.Number:
			i, err := intOf(t)
			return frame.Int(i), err
		case string:
			i, err := strconv.ParseInt(strings.TrimSpace(t), 10, 64)
			if err != nil {
				return frame.Value{}, verr("%q is not an integer", t)
			}
			return frame.Int(i), nil
		}
	case frame.KindFloat:
		if u, s, ok, err := decimalOf(raw, ci); ok {
			if err != nil {
				return frame.Value{}, err
			}
			return frame.Float(decimal.FloatWide(u, s)), nil
		}
		switch t := raw.(type) {
		case json.Number:
			x, err := strconv.ParseFloat(string(t), 64)
			if err != nil {
				return frame.Value{}, verr("%q is not a number", t)
			}
			return frame.Float(x), nil
		case string:
			x, err := strconv.ParseFloat(strings.TrimSpace(t), 64)
			if err != nil {
				return frame.Value{}, verr("%q is not a number", t)
			}
			return frame.Float(x), nil
		}
	case frame.KindBool:
		switch t := raw.(type) {
		case bool:
			return frame.Bool(t), nil
		case json.Number:
			switch string(t) {
			case "0":
				return frame.Bool(false), nil
			case "1":
				return frame.Bool(true), nil
			}
		case string:
			switch strings.ToLower(t) {
			case "t", "true", "1":
				return frame.Bool(true), nil
			case "f", "false", "0":
				return frame.Bool(false), nil
			}
		}
	case frame.KindDecimal:
		if u, s, ok, err := decimalOf(raw, ci); ok {
			if err != nil {
				return frame.Value{}, err
			}
			r, err := decimal.RescaleWide(u, s, f.Scale())
			if err != nil {
				return frame.Value{}, verr("%v", err)
			}
			return frame.DecimalOf(r, f.Scale(), 0), nil
		}
		var text string
		switch t := raw.(type) {
		case json.Number:
			text = string(t)
		case string:
			text = t
		default:
			return frame.Value{}, verr("%v is not a decimal", raw)
		}
		u, err := decimal.ParseWide(text, f.Scale())
		if err != nil {
			return frame.Value{}, verr("%v", err)
		}
		return frame.DecimalOf(u, f.Scale(), 0), nil
	case frame.KindDate, frame.KindTimestamp:
		return toTemporal(raw, f, ci)
	}
	return frame.Value{}, verr("%v (%T) cannot be read as %s", raw, raw, f.Kind)
}

func toString(raw any, ci colInfo) (frame.Value, error) {
	if u, s, ok, err := decimalOf(raw, ci); ok {
		if err != nil {
			return frame.Value{}, err
		}
		return frame.Str(decimal.FormatWide(u, s)), nil
	}
	switch t := raw.(type) {
	case string:
		return frame.Str(t), nil
	case json.Number:
		if unit := unitOf(ci.logical); unit != unitNone {
			n, err := intOf(t)
			if err != nil {
				return frame.Value{}, err
			}
			return frame.Str(formatTemporal(n, unit)), nil
		}
		return frame.Str(string(t)), nil
	case bool:
		return frame.Str(strconv.FormatBool(t)), nil
	}
	b, err := json.Marshal(raw)
	if err != nil {
		return frame.Value{}, verr("%v", err)
	}
	return frame.Str(string(b)), nil
}

func formatTemporal(n int64, u temporalUnit) string {
	switch u {
	case unitDays:
		return time.Unix(n*86400, 0).UTC().Format("2006-01-02")
	case unitMillis, unitMicros, unitNanos:
		return epoch(n, u).Format(time.RFC3339Nano)
	case unitTimeMs:
		return time.Unix(0, n*int64(time.Millisecond)).UTC().Format("15:04:05.999999999")
	case unitTimeUs:
		return time.Unix(0, n*int64(time.Microsecond)).UTC().Format("15:04:05.999999999")
	case unitTimeNs:
		return time.Unix(0, n).UTC().Format("15:04:05.999999999")
	}
	return strconv.FormatInt(n, 10)
}

func epoch(n int64, u temporalUnit) time.Time {
	switch u {
	case unitDays:
		return time.Unix(n*86400, 0).UTC()
	case unitMillis:
		return time.UnixMilli(n).UTC()
	case unitMicros:
		return time.UnixMicro(n).UTC()
	default:
		return time.Unix(0, n).UTC()
	}
}

// guessUnit chooses the epoch unit of a bare number for a timestamp column
// that carries no schema: Debezium's are milliseconds (time.precision.mode
// adaptive for 0-3 digits), microseconds (4-6) or nanoseconds (7-9), and the
// magnitudes do not overlap for any date between 1970 and the year 5000.
func guessUnit(n int64) temporalUnit {
	a := n
	if a < 0 {
		a = -a
	}
	switch {
	case a < 100_000_000_000_000: // < 1e14 ms: year 5138
		return unitMillis
	case a < 100_000_000_000_000_000: // < 1e17 us
		return unitMicros
	}
	return unitNanos
}

var textLayouts = []string{
	time.RFC3339Nano,
	"2006-01-02T15:04:05.999999999",
	"2006-01-02 15:04:05.999999999Z07:00",
	"2006-01-02 15:04:05.999999999",
	"2006-01-02",
}

func parseTimeText(s string) (time.Time, bool) {
	s = strings.TrimSpace(s)
	for _, l := range textLayouts {
		if t, err := time.Parse(l, s); err == nil {
			return t.UTC(), true
		}
	}
	return time.Time{}, false
}

func toTemporal(raw any, f frame.Field, ci colInfo) (frame.Value, error) {
	unit := unitOf(ci.logical)
	if unit.timeOfDay() {
		return frame.Value{}, verr("a time of day (%s) cannot be read as a %s", ci.logical, f.Kind)
	}
	var t time.Time
	switch v := raw.(type) {
	case json.Number:
		n, err := intOf(v)
		if err != nil {
			return frame.Value{}, err
		}
		switch {
		case unit != unitNone && unit != unitZoned:
		case f.Kind == frame.KindDate:
			unit = unitDays
		default:
			unit = guessUnit(n)
		}
		t = epoch(n, unit)
	case string:
		var ok bool
		if t, ok = parseTimeText(v); !ok {
			return frame.Value{}, verr("%q is not a date or timestamp", v)
		}
	default:
		return frame.Value{}, verr("%v (%T) is not a date or timestamp", raw, raw)
	}
	if f.Kind == frame.KindDate {
		y, m, d := t.Date()
		return frame.Date(time.Date(y, m, d, 0, 0, 0, 0, time.UTC)), nil
	}
	return frame.Time(t), nil
}

// inferType is the declared-type text of a column the declaration did not
// name, for the onNewColumn path: from the Debezium schema when there is
// one, and otherwise from the JSON value.
func inferType(v any, ci colInfo) string {
	switch ci.logical {
	case ltDate, ltConnectDate:
		return "date"
	case ltTimestamp, ltMicroTimestamp, ltNanoTimestamp, ltZonedTimestamp, ltConnectTS:
		return "timestamp"
	case ltDecimal:
		p := ci.precision
		if p <= 0 || p > decimal.MaxPrecision {
			p = decimal.MaxPrecision
		}
		if ci.hasScale && ci.scale >= 0 && ci.scale <= p {
			return fmt.Sprintf("decimal(%d,%d)", p, ci.scale)
		}
		return "string"
	case ltVarDecimal:
		return "string"
	}
	switch ci.typ {
	case "int8", "int16", "int32", "int64":
		return "bigint"
	case "float32", "float64", "float", "double":
		return "double"
	case "boolean":
		return "boolean"
	case "string", "bytes":
		return "string"
	}
	switch t := v.(type) {
	case bool:
		return "boolean"
	case json.Number:
		if _, err := strconv.ParseInt(string(t), 10, 64); err == nil {
			return "bigint"
		}
		return "double"
	}
	return "string"
}
