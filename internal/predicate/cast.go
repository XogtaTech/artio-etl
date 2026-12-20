package predicate

// CAST in a filter, to Spark's type names and (as far as the engine can hold
// them) Spark's ANSI semantics: a value that cannot be read as the target type,
// or does not fit it, raises CAST_INVALID_INPUT / CAST_OVERFLOW /
// NUMERIC_VALUE_OUT_OF_RANGE rather than becoming NULL. The transform
// registry's cast is ANSI in the same way; only try_cast answers NULL on bad
// input.
//
// Accepted target names, each checked against Spark 4.2 through the oracle:
// STRING, BOOLEAN, INT/INTEGER, BIGINT/LONG, SMALLINT/SHORT, TINYINT/BYTE,
// FLOAT/REAL, DOUBLE, DECIMAL/DEC/NUMERIC [(p[,s])], DATE, TIMESTAMP. Spark
// rejects bare VARCHAR/CHAR, TEXT, BOOL, DATETIME and DOUBLE PRECISION, so the
// engine does too. VARCHAR(n), CHAR(n) and CHARACTER(n) are accepted and mean
// STRING exactly as Spark's CAST reads them (the oracle confirms it: a cast
// does not truncate to n and CHAR does not pad; the length is only checked to
// be a non-negative INT).

import (
	"fmt"
	"math"
	"math/big"
	"regexp"
	"strconv"
	"strings"

	"github.com/xogtatech/artio-etl/internal/decimal"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/transforms"
)

type castSpec struct {
	to   string // string boolean tinyint smallint int bigint float double decimal date timestamp
	p, s int32
}

var castTypeRe = regexp.MustCompile(`^([a-z]+(?: [a-z]+)*)\s*(?:\(\s*(\d+)\s*(?:,\s*(\d+)\s*)?\))?$`)

var castNames = map[string]string{
	"string": "string", "boolean": "boolean", "int": "int", "integer": "int",
	"bigint": "bigint", "long": "bigint", "smallint": "smallint", "short": "smallint",
	"tinyint": "tinyint", "byte": "tinyint", "float": "float", "real": "float",
	"double": "double", "decimal": "decimal", "dec": "decimal", "numeric": "decimal",
	"date": "date", "timestamp": "timestamp",
	"varchar": "string", "char": "string", "character": "string",
}

// castLengthTypes are the names that take a length in CAST and read as STRING.
var castLengthTypes = map[string]bool{"varchar": true, "char": true, "character": true}

const castAccepted = "STRING, BOOLEAN, INT/INTEGER, BIGINT/LONG, SMALLINT/SHORT, TINYINT/BYTE, FLOAT/REAL, DOUBLE, DECIMAL(p,s)/DEC/NUMERIC, DATE, TIMESTAMP"

func parseCastType(raw string) (castSpec, error) {
	t := strings.ToLower(strings.Join(strings.Fields(raw), " "))
	m := castTypeRe.FindStringSubmatch(t)
	if m == nil {
		return castSpec{}, fmt.Errorf("UNSUPPORTED_FILTER: CAST to %q is not a type name Spark accepts; Spark's names are %s", raw, castAccepted)
	}
	name, p1, p2 := m[1], m[2], m[3]
	to, ok := castNames[name]
	if !ok {
		hint := ""
		switch name {
		case "text", "character varying", "nvarchar":
			hint = "Spark spells it STRING"
		case "bool":
			hint = "Spark spells it BOOLEAN"
		case "datetime":
			hint = "Spark spells it TIMESTAMP"
		case "double precision":
			hint = "Spark spells it DOUBLE"
		}
		if hint != "" {
			return castSpec{}, fmt.Errorf("UNSUPPORTED_FILTER: CAST to %s: %s (accepted: %s)", strings.ToUpper(raw), hint, castAccepted)
		}
		return castSpec{}, fmt.Errorf("UNSUPPORTED_FILTER: CAST to %s is not a type Spark accepts (accepted: %s)", strings.ToUpper(raw), castAccepted)
	}
	c := castSpec{to: to}
	if castLengthTypes[name] {
		// Spark: VARCHAR(n) / CHAR(n) / CHARACTER(n) in a CAST are STRING; the
		// length is neither enforced nor padded to. Bare VARCHAR / CHAR fail there.
		if p1 == "" {
			return castSpec{}, fmt.Errorf("UNSUPPORTED_FILTER: CAST to %s needs a length, as in %s(10), where Spark reads it as STRING; or write STRING (accepted: %s)",
				strings.ToUpper(raw), strings.ToUpper(name), castAccepted)
		}
		if n, err := strconv.ParseInt(p1, 10, 32); err != nil || n < 0 || p2 != "" {
			return castSpec{}, fmt.Errorf("UNSUPPORTED_FILTER: CAST to %s: the length must be one non-negative INT", strings.ToUpper(raw))
		}
		return c, nil
	}
	if p1 != "" && to != "decimal" {
		return castSpec{}, fmt.Errorf("UNSUPPORTED_FILTER: CAST to %s: a length or precision on %s is not honoured by this engine; "+
			"write the bare type (Spark's string type is STRING)", strings.ToUpper(raw), strings.ToUpper(name))
	}
	if to == "decimal" {
		c.p, c.s = 10, 0 // Spark's bare DECIMAL is DECIMAL(10,0)
		if p1 != "" {
			// Parsed at 32 bits: Atoi then int32() wrapped DECIMAL(4294967306)
			// to DECIMAL(10). An unparseable or out-of-range value becomes -1,
			// which the bounds check below refuses.
			c.p, c.s = parseInt32(p1), 0
			if p2 != "" {
				c.s = parseInt32(p2)
			}
		}
		if c.p < 1 || c.p > decimal.MaxPrecision || c.s < 0 || c.s > c.p {
			return castSpec{}, fmt.Errorf("UNSUPPORTED_FILTER: CAST to %s: Spark needs 1 <= precision <= 38 and 0 <= scale <= precision", strings.ToUpper(raw))
		}
	}
	return c, nil
}

func (c castSpec) kind() frame.Kind {
	switch c.to {
	case "string":
		return frame.KindString
	case "boolean":
		return frame.KindBool
	case "tinyint", "smallint", "int", "bigint":
		return frame.KindInt
	case "float", "double":
		return frame.KindFloat
	case "decimal":
		return frame.KindDecimal
	case "date":
		return frame.KindDate
	}
	return frame.KindTimestamp
}

type castNode struct {
	inner valueNode
	spec  castSpec
}

func (n *castNode) cols(out *[]string) { n.inner.cols(out) }

func (n *castNode) value(row []frame.Value, index map[string]int) (frame.Value, error) {
	v, err := n.inner.value(row, index)
	if err != nil {
		return frame.Value{}, err
	}
	if v.Null {
		return frame.NullOf(n.spec.kind()), nil
	}
	return castValue(n.spec, v, row, index)
}

func badCast(v frame.Value, to string) error {
	return evalErr("CAST_INVALID_INPUT", "the value %s of the type %s cannot be cast to %s because it is malformed; Spark (ANSI) raises here too",
		quoteVal(v), strings.ToUpper(kindName(v.Kind)), strings.ToUpper(to))
}

func overflowCast(v frame.Value, to string) error {
	return evalErr("CAST_OVERFLOW", "the value %s of the type %s cannot be cast to %s due to an overflow; Spark (ANSI) raises here too",
		quoteVal(v), strings.ToUpper(kindName(v.Kind)), strings.ToUpper(to))
}

func quoteVal(v frame.Value) string {
	if v.Kind == frame.KindString {
		return "'" + v.S + "'"
	}
	return v.String()
}

func kindName(k frame.Kind) string {
	switch k {
	case frame.KindInt:
		return "bigint"
	case frame.KindFloat:
		return "double"
	case frame.KindDecimal:
		return "decimal"
	case frame.KindBool:
		return "boolean"
	case frame.KindDate:
		return "date"
	case frame.KindTimestamp:
		return "timestamp"
	}
	return "string"
}

func castValue(c castSpec, v frame.Value, row []frame.Value, index map[string]int) (frame.Value, error) {
	switch c.to {
	case "string":
		return frame.Str(v.String()), nil
	case "date", "timestamp":
		fn := "to_date"
		if c.to == "timestamp" {
			fn = "to_timestamp"
		}
		out, err := transforms.Apply(transforms.Call{Fn: fn}, v, row, index)
		if err != nil {
			// the registry may raise its own typed refusal ("CAST_INVALID_INPUT: ...")
			// as plain text; the filter path carries it as an EvalError
			return frame.Value{}, asEvalErr(err)
		}
		if out.Null {
			return frame.Value{}, badCast(v, c.to)
		}
		return out, nil
	case "boolean":
		switch v.Kind {
		case frame.KindBool:
			return v, nil
		case frame.KindString:
			if b, ok := parseBoolText(v.S); ok {
				return frame.Bool(b), nil
			}
			return frame.Value{}, badCast(v, c.to)
		case frame.KindInt:
			return frame.Bool(v.I != 0), nil
		case frame.KindDecimal:
			return frame.Bool(!v.Unscaled().IsZero()), nil
		case frame.KindFloat:
			return frame.Bool(v.F != 0), nil
		}
		return frame.Value{}, fmt.Errorf("ARGUMENT_TYPE: cannot cast a %v to boolean", v.Kind)
	case "tinyint", "smallint", "int", "bigint":
		return castIntegral(c, v)
	case "float", "double":
		var f float64
		switch v.Kind {
		case frame.KindInt, frame.KindDecimal, frame.KindFloat, frame.KindBool:
			f = floatOf(v)
		case frame.KindString:
			var err error
			if f, err = strconv.ParseFloat(strings.TrimSpace(v.S), 64); err != nil && !isRange(err) {
				return frame.Value{}, badCast(v, c.to)
			}
		default:
			return frame.Value{}, fmt.Errorf("ARGUMENT_TYPE: cannot cast a %v to %s", v.Kind, c.to)
		}
		if c.to == "float" {
			f = float64(float32(f))
		}
		return frame.Float(f), nil
	case "decimal":
		return castDecimal(c, v)
	}
	return frame.Value{}, fmt.Errorf("UNKNOWN_TYPE: %q", c.to)
}

func isRange(err error) bool {
	ne, ok := err.(*strconv.NumError)
	return ok && ne.Err == strconv.ErrRange
}

func castIntegral(c castSpec, v frame.Value) (frame.Value, error) {
	lo, hi := int64(math.MinInt64), int64(math.MaxInt64)
	switch c.to {
	case "tinyint":
		lo, hi = math.MinInt8, math.MaxInt8
	case "smallint":
		lo, hi = math.MinInt16, math.MaxInt16
	case "int":
		lo, hi = math.MinInt32, math.MaxInt32
	}
	var n int64
	switch v.Kind {
	case frame.KindInt:
		n = v.I
	case frame.KindBool:
		if v.B {
			n = 1
		}
	case frame.KindDecimal:
		// Toward zero, as Spark truncates.
		q, _ := decimal.QuoRem128(v.Unscaled(), decimal.Pow10(v.Scale))
		if !q.IsInt64() {
			return frame.Value{}, overflowCast(v, c.to)
		}
		n = q.Int64()
	case frame.KindFloat:
		if math.IsNaN(v.F) || v.F >= 9.223372036854775807e18 || v.F < -9.223372036854775808e18 {
			return frame.Value{}, overflowCast(v, c.to)
		}
		n = int64(v.F)
	case frame.KindString:
		x, err := strconv.ParseInt(strings.TrimSpace(v.S), 10, 64)
		if err != nil {
			return frame.Value{}, badCast(v, c.to)
		}
		n = x
	default:
		return frame.Value{}, fmt.Errorf("ARGUMENT_TYPE: cannot cast a %v to %s", v.Kind, c.to)
	}
	if n < lo || n > hi {
		return frame.Value{}, overflowCast(v, c.to)
	}
	return frame.Int(n), nil
}

var plainNumber = regexp.MustCompile(`^[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d{1,2})?$`)

func castDecimal(c castSpec, v frame.Value) (frame.Value, error) {
	outOfRange := func() error {
		return evalErr("NUMERIC_VALUE_OUT_OF_RANGE", "%s cannot be represented as Decimal(%d, %d); Spark (ANSI) raises here too",
			quoteVal(v), c.p, c.s)
	}
	if v.Kind == frame.KindDecimal {
		u, err := decimal.RoundWide(v.Unscaled(), v.Scale, c.s, decimal.HalfUp)
		if err != nil || !u.FitsPrecision(c.p) {
			return frame.Value{}, outOfRange()
		}
		return frame.DecimalOf(u, c.s, c.p), nil
	}
	var text string
	switch v.Kind {
	case frame.KindInt:
		text = strconv.FormatInt(v.I, 10)
	case frame.KindBool:
		text = "0"
		if v.B {
			text = "1"
		}
	case frame.KindFloat:
		if math.IsNaN(v.F) || math.IsInf(v.F, 0) {
			return frame.Value{}, outOfRange()
		}
		text = strconv.FormatFloat(v.F, 'f', -1, 64)
	case frame.KindString:
		text = strings.TrimSpace(v.S)
		if !plainNumber.MatchString(text) {
			return frame.Value{}, badCast(v, "decimal")
		}
	default:
		return frame.Value{}, fmt.Errorf("ARGUMENT_TYPE: cannot cast a %v to decimal", v.Kind)
	}
	r, ok := new(big.Rat).SetString(text)
	if !ok {
		return frame.Value{}, badCast(v, "decimal")
	}
	r.Mul(r, new(big.Rat).SetInt(pow10Big(c.s)))
	num, den := new(big.Int).Set(r.Num()), r.Denom()
	neg := num.Sign() < 0
	num.Abs(num)
	q, rem := new(big.Int).QuoRem(num, den, new(big.Int))
	if rem.Lsh(rem, 1).Cmp(den) >= 0 { // half away from zero, Spark's HALF_UP
		q.Add(q, big.NewInt(1))
	}
	if neg {
		q.Neg(q)
	}
	u, ok := decimal.FromBig(q)
	if !ok || !u.FitsPrecision(c.p) {
		return frame.Value{}, outOfRange()
	}
	return frame.DecimalOf(u, c.s, c.p), nil
}

// parseInt32 reads a DECIMAL precision or scale, or -1 when it is not a 32-bit
// integer.
func parseInt32(v string) int32 {
	n, err := strconv.ParseInt(v, 10, 32)
	if err != nil {
		return -1
	}
	return int32(n)
}
