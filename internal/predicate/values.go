package predicate

// Comparison and arithmetic over frame values.
//
// Every evaluator in this package compares through compareValues and computes
// through arith, so the row path, the column path and the source-pushdown
// decisions cannot drift apart. The coercions follow Spark, the engine's
// reference semantics:
//
//   - two numbers compare as numbers; a decimal against an integer or another
//     decimal compares exactly, on the unscaled integers; a double anywhere
//     makes the comparison a double comparison (a decimal is widened to one);
//   - a string against a number is read as a number (so '5' = 5), and a
//     string that is not one makes the comparison UNKNOWN, as Spark's null
//     cast does;
//   - a date or timestamp against a string reads the string as that type, so
//     the comparison is between instants and not between renderings;
//   - a boolean against a string reads true/false/t/f/yes/no/y/n/1/0;
//   - two strings compare bytewise, which is Spark's binary collation.
//
// Anything not comparable answers "unordered", which every caller turns into
// UNKNOWN rather than false: NOT over it must not resurrect the row.

import (
	"fmt"
	"math"
	"math/big"
	"math/bits"
	"strconv"
	"strings"
	"time"

	"github.com/xogtatech/artio-etl/internal/decimal"
	"github.com/xogtatech/artio-etl/internal/frame"
)

func isNumKind(k frame.Kind) bool {
	return k == frame.KindInt || k == frame.KindFloat || k == frame.KindDecimal
}

func isTemporalKind(k frame.Kind) bool {
	return k == frame.KindDate || k == frame.KindTimestamp
}

// strForms are the readings of one string literal, parsed once when the
// filter is compiled so a per-row comparison does not parse the same text a
// million times. Immutable after construction, so safe to share across readers.
type strForms struct {
	ts, date  time.Time
	tsOK, dOK bool
	f         float64
	fOK       bool
	i         int64
	iOK       bool
	b, bOK    bool
}

func formsOf(s string) *strForms {
	f := &strForms{}
	f.ts, f.tsOK = parseTimestamp(s)
	f.date, f.dOK = parseDate(s)
	f.f, f.fOK = parseFloatText(s)
	f.i, f.iOK = parseIntText(s)
	f.b, f.bOK = parseBoolText(s)
	return f
}

func parseFloatText(s string) (float64, bool) {
	f, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
	return f, err == nil
}

func parseIntText(s string) (int64, bool) {
	i, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
	return i, err == nil
}

func parseBoolText(s string) (val, ok bool) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "t", "true", "y", "yes", "1":
		return true, true
	case "f", "false", "n", "no", "0":
		return false, true
	}
	return false, false
}

var timestampLayouts = []string{
	"2006-01-02",
	"2006-01-02T15:04:05",
	"2006-01-02 15:04:05",
	"2006-01-02T15:04",
	"2006-01-02 15:04",
	"2006-01-02T15:04:05Z07:00",
	"2006-01-02 15:04:05Z07:00",
	"2006-01-02T15:04:05Z0700",
	"2006-01-02 15:04:05Z0700",
	"2006-01-02 15:04:05 Z07:00",
	"2006-01-02 15:04:05 MST",
}

// parseTimestamp reads an ISO-8601 date or date-time. A text with no zone is
// UTC, because sessions are pinned to UTC; a date alone is midnight.
func parseTimestamp(s string) (time.Time, bool) {
	s = strings.TrimSpace(s)
	for _, layout := range timestampLayouts {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UTC(), true
		}
	}
	return time.Time{}, false
}

// parseDate reads the date a string begins with, the way Spark casts a string
// to a date: a trailing time of day is accepted and dropped.
func parseDate(s string) (time.Time, bool) {
	s = strings.TrimSpace(s)
	if len(s) < 10 || (len(s) > 10 && s[10] != ' ' && s[10] != 'T') {
		return time.Time{}, false
	}
	t, err := time.Parse("2006-01-02", s[:10])
	if err != nil {
		return time.Time{}, false
	}
	return t.UTC(), true
}

func dayOf(t time.Time) time.Time {
	y, m, d := t.UTC().Date()
	return time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
}

func cmpInt(a, b int64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// cmpFloat orders doubles with NaN equal to itself and greater than every
// number, which is Spark's ordering (and DuckDB's).
func cmpFloat64(a, b float64) int {
	an, bn := math.IsNaN(a), math.IsNaN(b)
	switch {
	case an && bn:
		return 0
	case an:
		return 1
	case bn:
		return -1
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

func floatOf(v frame.Value) float64 {
	switch v.Kind {
	case frame.KindInt:
		return float64(v.I)
	case frame.KindDecimal:
		return decimal.Float(v.I, v.Scale)
	case frame.KindBool:
		if v.B {
			return 1
		}
		return 0
	}
	return v.F
}

func pow10Big(n int32) *big.Int {
	return new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(n)), nil)
}

func cmpBig(ua int64, sa int32, ub int64, sb int32) int {
	x, y := big.NewInt(ua), big.NewInt(ub)
	if sa < sb {
		x.Mul(x, pow10Big(sb-sa))
	} else if sb < sa {
		y.Mul(y, pow10Big(sa-sb))
	}
	return x.Cmp(y)
}

func compareNumbers(a, b frame.Value) (int, bool) {
	if a.Kind == frame.KindInt && b.Kind == frame.KindInt {
		return cmpInt(a.I, b.I), true
	}
	if a.Kind == frame.KindFloat || b.Kind == frame.KindFloat {
		return cmpFloat64(floatOf(a), floatOf(b)), true
	}
	// Integer and decimal, in any mix: exact, on the unscaled integers.
	sa, sb := int32(0), int32(0)
	if a.Kind == frame.KindDecimal {
		sa = a.Scale
	}
	if b.Kind == frame.KindDecimal {
		sb = b.Scale
	}
	c, err := decimal.Compare(a.I, sa, b.I, sb)
	if err != nil {
		c = cmpBig(a.I, sa, b.I, sb)
	}
	return c, true
}

// numberOfString reads a string operand as the number it is compared with.
func numberOfString(s string, f *strForms, other frame.Kind) (frame.Value, bool) {
	var i int64
	var iOK bool
	if f != nil {
		i, iOK = f.i, f.iOK
	} else {
		i, iOK = parseIntText(s)
	}
	if other == frame.KindInt && iOK {
		return frame.Int(i), true
	}
	var x float64
	var xOK bool
	if f != nil {
		x, xOK = f.f, f.fOK
	} else {
		x, xOK = parseFloatText(s)
	}
	if !xOK {
		return frame.Value{}, false
	}
	return frame.Float(x), true
}

func compareTemporal(a, b frame.Value, af, bf *strForms) (int, bool) {
	switch {
	case isTemporalKind(a.Kind) && isTemporalKind(b.Kind):
		if a.Kind == frame.KindDate && b.Kind == frame.KindDate {
			return dayOf(a.T).Compare(dayOf(b.T)), true
		}
		return instantOf(a).Compare(instantOf(b)), true
	case isTemporalKind(a.Kind) && b.Kind == frame.KindString:
		return compareTemporalString(a, b.S, bf)
	case a.Kind == frame.KindString && isTemporalKind(b.Kind):
		c, ok := compareTemporalString(b, a.S, af)
		return -c, ok
	}
	return 0, false
}

func instantOf(v frame.Value) time.Time {
	if v.Kind == frame.KindDate {
		return dayOf(v.T)
	}
	return v.T.UTC()
}

func compareTemporalString(t frame.Value, s string, f *strForms) (int, bool) {
	if t.Kind == frame.KindDate {
		var d time.Time
		var ok bool
		if f != nil {
			d, ok = f.date, f.dOK
		} else {
			d, ok = parseDate(s)
		}
		if !ok {
			return 0, false
		}
		return dayOf(t.T).Compare(d), true
	}
	var ts time.Time
	var ok bool
	if f != nil {
		ts, ok = f.ts, f.tsOK
	} else {
		ts, ok = parseTimestamp(s)
	}
	if !ok {
		return 0, false
	}
	return t.T.UTC().Compare(ts), true
}

func compareBools(a, b frame.Value, af, bf *strForms) (int, bool) {
	boolOf := func(v frame.Value, f *strForms) (bool, bool) {
		switch v.Kind {
		case frame.KindBool:
			return v.B, true
		case frame.KindString:
			if f != nil {
				return f.b, f.bOK
			}
			return parseBoolText(v.S)
		}
		return false, false
	}
	if isNumKind(a.Kind) || isNumKind(b.Kind) {
		// A boolean among numbers is 1 or 0.
		num := func(v frame.Value) frame.Value {
			if v.Kind == frame.KindBool {
				if v.B {
					return frame.Int(1)
				}
				return frame.Int(0)
			}
			return v
		}
		return compareNumbers(num(a), num(b))
	}
	x, ok1 := boolOf(a, af)
	y, ok2 := boolOf(b, bf)
	if !ok1 || !ok2 {
		return 0, false
	}
	switch {
	case x == y:
		return 0, true
	case !x:
		return -1, true
	}
	return 1, true
}

// compareValues orders two non-null values, or reports that they cannot be
// ordered (a string that is not a number against a number, a date against an
// integer). af and bf are the pre-parsed readings of a string literal, nil for
// a string that arrives per row.
func compareValues(a, b frame.Value, af, bf *strForms) (int, bool) {
	ka, kb := a.Kind, b.Kind
	switch {
	case isNumKind(ka) && isNumKind(kb):
		return compareNumbers(a, b)
	case ka == frame.KindString && kb == frame.KindString:
		return strings.Compare(a.S, b.S), true
	case isNumKind(ka) && kb == frame.KindString:
		x, ok := numberOfString(b.S, bf, ka)
		if !ok {
			return 0, false
		}
		return compareNumbers(a, x)
	case ka == frame.KindString && isNumKind(kb):
		x, ok := numberOfString(a.S, af, kb)
		if !ok {
			return 0, false
		}
		return compareNumbers(x, b)
	case isTemporalKind(ka) || isTemporalKind(kb):
		return compareTemporal(a, b, af, bf)
	case ka == frame.KindBool || kb == frame.KindBool:
		return compareBools(a, b, af, bf)
	}
	// Containers and the rest: their rendering is the only order they have.
	return strings.Compare(a.String(), b.String()), true
}

func opHolds(ord int, op string) bool {
	switch op {
	case "=":
		return ord == 0
	case "!=":
		return ord != 0
	case ">":
		return ord > 0
	case ">=":
		return ord >= 0
	case "<":
		return ord < 0
	case "<=":
		return ord <= 0
	}
	return false
}

// compareTruth is one SQL comparison of two values: UNKNOWN for a null on
// either side or for operands that cannot be ordered.
func compareTruth(a, b frame.Value, op string, af, bf *strForms) truth {
	if a.Null || b.Null {
		return tvUnknown
	}
	ord, ok := compareValues(a, b, af, bf)
	if !ok {
		return tvUnknown
	}
	return truthOf(opHolds(ord, op))
}

// ---- literals ---------------------------------------------------------------

// numberLiteral types a numeric literal the way Spark does: an integer that
// fits is a bigint, a number with a point and no exponent is an exact decimal,
// and anything else (an exponent, more than eighteen digits) is a double.
func numberLiteral(text string) frame.Value {
	text = strings.TrimSpace(text)
	if i, err := strconv.ParseInt(text, 10, 64); err == nil {
		return frame.Int(i)
	}
	if !strings.ContainsAny(text, "eE") {
		neg := strings.HasPrefix(text, "-")
		body := strings.TrimPrefix(strings.TrimPrefix(text, "-"), "+")
		intPart, frac, hasPoint := strings.Cut(body, ".")
		digits := intPart + frac
		if (hasPoint || len(digits) > 0) && len(strings.TrimLeft(digits, "0")) <= decimal.MaxPrecision && len(digits) > 0 {
			if u, err := strconv.ParseInt(digits, 10, 64); err == nil {
				if neg {
					u = -u
				}
				if hasPoint {
					return frame.Decimal(u, int32(len(frac)))
				}
				return frame.Decimal(u, 0)
			}
		}
	}
	if f, err := strconv.ParseFloat(text, 64); err == nil {
		return frame.Float(f)
	}
	return frame.Str(text)
}

// ---- arithmetic -------------------------------------------------------------

// exactOperand is an integer or decimal as (unscaled, scale).
func exactOperand(v frame.Value) (int64, int32, bool) {
	switch v.Kind {
	case frame.KindInt:
		return v.I, 0, true
	case frame.KindDecimal:
		return v.I, v.Scale, true
	}
	return 0, 0, false
}

// arith applies + - * / % to two non-null values. Integers stay integers
// (and a quotient is a double, as in Spark); integers and decimals in any mix
// stay exact; a double or a string (read as a double) anywhere makes the
// result a double. Division and remainder by zero, and integer overflow, are typed errors (Spark's ANSI mode raises on all three).
func arith(op string, a, b frame.Value) (frame.Value, error) {
	for _, v := range []frame.Value{a, b} {
		if !isNumKind(v.Kind) && v.Kind != frame.KindString {
			return frame.Value{}, fmt.Errorf(
				"ARGUMENT_TYPE: %q applies to numbers, not to a %v", op, v.Kind)
		}
	}
	if a.Kind == frame.KindString {
		f, ok := parseFloatText(a.S)
		if !ok {
			return frame.NullOf(frame.KindFloat), nil
		}
		a = frame.Float(f)
	}
	if b.Kind == frame.KindString {
		f, ok := parseFloatText(b.S)
		if !ok {
			return frame.NullOf(frame.KindFloat), nil
		}
		b = frame.Float(f)
	}
	if a.Kind == frame.KindFloat || b.Kind == frame.KindFloat {
		x, y := floatOf(a), floatOf(b)
		switch op {
		case "+":
			return frame.Float(x + y), nil
		case "-":
			return frame.Float(x - y), nil
		case "*":
			return frame.Float(x * y), nil
		case "/":
			if y == 0 {
				return frame.Value{}, divideByZero(op, a, b)
			}
			return frame.Float(x / y), nil
		case "%":
			if y == 0 {
				return frame.Value{}, divideByZero(op, a, b)
			}
			return frame.Float(math.Mod(x, y)), nil
		}
	}
	if a.Kind == frame.KindInt && b.Kind == frame.KindInt {
		switch op {
		case "+":
			r := a.I + b.I
			if (a.I >= 0) == (b.I >= 0) && (r >= 0) != (a.I >= 0) {
				return frame.Value{}, intOverflow(op, a, b)
			}
			return frame.Int(r), nil
		case "-":
			r := a.I - b.I
			if (a.I >= 0) != (b.I >= 0) && (r >= 0) != (a.I >= 0) {
				return frame.Value{}, intOverflow(op, a, b)
			}
			return frame.Int(r), nil
		case "*":
			hi, lo := bits.Mul64(uint64(absInt(a.I)), uint64(absInt(b.I)))
			neg := (a.I < 0) != (b.I < 0)
			if hi != 0 || (!neg && lo > math.MaxInt64) || (neg && lo > 1<<63) {
				return frame.Value{}, intOverflow(op, a, b)
			}
			return frame.Int(a.I * b.I), nil
		case "/":
			if b.I == 0 {
				return frame.Value{}, divideByZero(op, a, b)
			}
			return frame.Float(float64(a.I) / float64(b.I)), nil
		case "%":
			if b.I == 0 {
				return frame.Value{}, divideByZero(op, a, b)
			}
			if b.I == -1 {
				return frame.Int(0), nil
			}
			return frame.Int(a.I % b.I), nil
		}
	}
	ua, sa, _ := exactOperand(a)
	ub, sb, _ := exactOperand(b)
	switch op {
	case "+", "-":
		s := max(sa, sb)
		x, err1 := decimal.Rescale(ua, sa, s)
		y, err2 := decimal.Rescale(ub, sb, s)
		if err1 != nil || err2 != nil {
			return frame.Value{}, overflow(op, a, b)
		}
		var r int64
		var err error
		if op == "+" {
			r, err = decimal.Add(x, y)
		} else {
			r, err = decimal.Sub(x, y)
		}
		if err != nil {
			return frame.Value{}, overflow(op, a, b)
		}
		return frame.Decimal(r, s), nil
	case "*":
		r, err := decimal.Mul(ua, ub)
		if err != nil || sa+sb > decimal.MaxPrecision {
			return frame.Value{}, overflow(op, a, b)
		}
		return frame.Decimal(r, sa+sb), nil
	case "%":
		if ub == 0 {
			return frame.Value{}, divideByZero(op, a, b)
		}
		s := max(sa, sb)
		x, err1 := decimal.Rescale(ua, sa, s)
		y, err2 := decimal.Rescale(ub, sb, s)
		if err1 != nil || err2 != nil {
			return frame.Value{}, overflow(op, a, b)
		}
		if y == -1 {
			return frame.Decimal(0, s), nil
		}
		return frame.Decimal(x%y, s), nil
	case "/":
		return decimalQuotient(a, b, ua, sa, ub, sb)
	}
	return frame.Value{}, fmt.Errorf("UNSUPPORTED_FILTER: operator %q", op)
}

// absInt is |x| as the unsigned magnitude's int64 pattern; for MinInt64 the
// pattern is 1<<63, which uint64 conversion reads correctly.
func absInt(x int64) int64 {
	if x < 0 {
		return -x
	}
	return x
}

func divideByZero(op string, a, b frame.Value) error {
	what := "division"
	if op == "%" {
		what = "modulo"
	}
	return &EvalError{Code: "DIVIDE_BY_ZERO", Row: -1, Detail: fmt.Sprintf(
		"%s by zero in %s %s %s; Spark (ANSI) raises here too, use a CASE or NULLIF(divisor, 0) to guard it",
		what, a.String(), op, b.String())}
}

func intOverflow(op string, a, b frame.Value) error {
	return &EvalError{Code: "ARITHMETIC_OVERFLOW", Row: -1, Detail: fmt.Sprintf(
		"integer overflow in %s %s %s; Spark (ANSI) raises here too", a.String(), op, b.String())}
}

func overflow(op string, a, b frame.Value) error {
	return fmt.Errorf(
		"DECIMAL_OVERFLOW: %s %s %s needs more than %d significant digits; "+
			"this engine carries decimals exactly or not at all",
		a.String(), op, b.String(), decimal.MaxPrecision)
}

// decimalQuotient divides exactly-typed operands. Spark gives a quotient the
// scale max(6, s1 + p2 + 1); this follows it, then gives up scale, rounding
// half up, only as far as the engine's eighteen digits require — which is what
// Spark's own precision adjustment does at thirty-eight. A quotient that is
// exact at fewer places (a total divided by 100) is therefore still exact.
func decimalQuotient(a, b frame.Value, ua int64, sa int32, ub int64, sb int32) (frame.Value, error) {
	if ub == 0 {
		return frame.Value{}, divideByZero("/", a, b)
	}
	pb := int32(decimal.MaxPrecision)
	if b.Kind == frame.KindInt {
		pb = 20
		if b.I >= math.MinInt32 && b.I <= math.MaxInt32 {
			pb = 10
		}
	}
	target := min(max(6, sa+pb+1), decimal.MaxPrecision)
	for scale := target; scale >= 0; scale-- {
		shift := scale - sa + sb
		num, den := big.NewInt(ua), big.NewInt(ub)
		if shift >= 0 {
			num.Mul(num, pow10Big(shift))
		} else {
			den.Mul(den, pow10Big(-shift))
		}
		q, r := new(big.Int).QuoRem(num, den, new(big.Int))
		twice := new(big.Int).Abs(r)
		twice.Lsh(twice, 1)
		if twice.Cmp(new(big.Int).Abs(den)) >= 0 {
			if num.Sign()*den.Sign() < 0 {
				q.Sub(q, big.NewInt(1))
			} else {
				q.Add(q, big.NewInt(1))
			}
		}
		if q.IsInt64() {
			u := q.Int64()
			if u > -1_000_000_000_000_000_000 && u < 1_000_000_000_000_000_000 {
				return frame.Decimal(u, scale), nil
			}
		}
	}
	return frame.Value{}, overflow("/", a, b)
}

func negateValue(v frame.Value) (frame.Value, error) {
	switch v.Kind {
	case frame.KindInt:
		if v.I == math.MinInt64 {
			return frame.Value{}, &EvalError{Code: "ARITHMETIC_OVERFLOW", Row: -1,
				Detail: "integer overflow negating -9223372036854775808; Spark (ANSI) raises here too"}
		}
		return frame.Int(-v.I), nil
	case frame.KindFloat:
		return frame.Float(-v.F), nil
	case frame.KindDecimal:
		return frame.Decimal(-v.I, v.Scale), nil
	case frame.KindString:
		f, ok := parseFloatText(v.S)
		if !ok {
			return frame.NullOf(frame.KindFloat), nil
		}
		return frame.Float(-f), nil
	}
	return frame.Value{}, fmt.Errorf("ARGUMENT_TYPE: unary minus applies to numbers, not to a %v", v.Kind)
}
