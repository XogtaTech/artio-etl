package transforms

// CAST, with Spark's ANSI behaviour.
//
// Spark 4 runs in ANSI mode by default: cast('abc' AS INT) is an error, not a
// null, and so is a cast that overflows its target. try_cast is the form that
// answers null. This engine used to answer null for every unreadable input and
// call try_cast an alias of cast, which turned a malformed row into a quiet
// null that Spark would have stopped the run for.
//
// cast, try_cast, the named conversions (int, bigint, double, string, boolean,
// date, timestamp ...) and to_date / to_timestamp without a format all come
// through castValue, so they cannot drift apart.
//
// Widths. Spark has tinyint, smallint, int and bigint and range-checks each;
// this engine has one 64-bit integer kind, so a cast to INT answers the right
// number (and errors when it does not fit 32 bits) in a bigint-typed value.
// That is the integer-width class in known-divergences.json and it is a
// difference of type name, never of value.

import (
	"fmt"
	"math"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/xogtatech/artio-etl/internal/decimal"
	"github.com/xogtatech/artio-etl/internal/frame"
)

type castTarget struct {
	name        string
	kind        frame.Kind
	bits        int // integer width
	prec, scale int32
}

var decimalTypeRE = regexp.MustCompile(`^(?:decimal|dec|numeric)\s*(?:\(\s*(\d+)\s*(?:,\s*(\d+)\s*)?\))?$`)

// parseCastTarget reads a type name as Spark spells it.
func parseCastTarget(name string) (castTarget, bool) {
	t, err := castTargetOf(name)
	return t, err == nil
}

// castTargetOf is parseCastTarget with the reason a name is refused: an unknown
// type, or a DECIMAL whose precision or scale Spark would not accept.
func castTargetOf(name string) (castTarget, error) {
	n := strings.ToLower(strings.TrimSpace(name))
	switch n {
	case "string", "varchar", "char":
		return castTarget{name: "string", kind: frame.KindString}, nil
	case "boolean", "bool":
		return castTarget{name: "boolean", kind: frame.KindBool}, nil
	case "binary":
		// Carried as a string of bytes: the frame has no binary kind.
		return castTarget{name: "binary", kind: frame.KindString}, nil
	case "tinyint", "byte":
		return castTarget{name: "tinyint", kind: frame.KindInt, bits: 8}, nil
	case "smallint", "short":
		return castTarget{name: "smallint", kind: frame.KindInt, bits: 16}, nil
	case "int", "integer":
		return castTarget{name: "int", kind: frame.KindInt, bits: 32}, nil
	case "bigint", "long":
		return castTarget{name: "bigint", kind: frame.KindInt, bits: 64}, nil
	case "double", "float", "real":
		return castTarget{name: "double", kind: frame.KindFloat}, nil
	case "date":
		return castTarget{name: "date", kind: frame.KindDate}, nil
	case "timestamp", "timestamp_ltz", "timestamp_ntz":
		return castTarget{name: "timestamp", kind: frame.KindTimestamp}, nil
	}
	if m := decimalTypeRE.FindStringSubmatch(n); m != nil {
		p, s, err := decimalParams(m[1], m[2])
		if err != nil {
			return castTarget{}, fmt.Errorf("%w in %q", err, strings.TrimSpace(name))
		}
		return castTarget{name: "decimal", kind: frame.KindDecimal, prec: p, scale: s}, nil
	}
	return castTarget{}, fmt.Errorf("UNKNOWN_TYPE: %q is not a type this engine casts to", strings.TrimSpace(name))
}

// decimalParams range-checks the digits of DECIMAL(p) or DECIMAL(p,s) as
// written, before anything is narrowed to int32: an int32() of the parsed
// number first would turn DECIMAL(4294967306,2) into DECIMAL(10,2) and a scale
// of 4294967295 into -1. A bare DECIMAL is Spark's DECIMAL(10,0).
func decimalParams(pText, sText string) (int32, int32, error) {
	if pText == "" {
		return 10, 0, nil
	}
	p, perr := strconv.ParseInt(pText, 10, 64) // nosemgrep: trailofbits.go.string-to-int-signedness-cast.string-to-int-signedness-cast -- range-checked as int64 against [1, 38] and [0, p] before the int32 conversion below
	s := int64(0)
	var serr error
	if sText != "" {
		s, serr = strconv.ParseInt(sText, 10, 64)
	}
	if perr != nil || p < 1 || p > decimal.MaxPrecision {
		return 0, 0, fmt.Errorf("INVALID_TYPE: DECIMAL precision %s is out of range; it must be between 1 and %d", pText, decimal.MaxPrecision)
	}
	if serr != nil || s < 0 || s > p {
		return 0, 0, fmt.Errorf("INVALID_TYPE: DECIMAL scale %s is out of range; it must be between 0 and the precision %d", sText, p)
	}
	return int32(p), int32(s), nil // #nosec G115 -- p is in [1, 38] and s in [0, p], both checked on the lines above
}

func intRange(bits int) (int64, int64) {
	if bits >= 64 {
		return math.MinInt64, math.MaxInt64
	}
	return -(1 << (bits - 1)), 1<<(bits-1) - 1
}

func castInvalid(o frame.Value, t castTarget) error {
	return fmt.Errorf("CAST_INVALID_INPUT: the value %q cannot be cast to %s because it is malformed",
		o.String(), strings.ToUpper(t.name))
}

func castOverflow(o frame.Value, t castTarget) error {
	return fmt.Errorf("CAST_OVERFLOW: the value %s cannot be cast to %s due to an overflow",
		o.String(), strings.ToUpper(t.name))
}

// isJavaSpace is Character.isWhitespace or an ISO control character: what
// Spark's string trimming for casts removes.
func isJavaSpace(r rune) bool {
	switch {
	case r <= ' ':
		return true
	case r >= 0x7f && r <= 0x9f:
		return true
	case r == 0x1680 || r >= 0x2000 && r <= 0x2006 || r >= 0x2008 && r <= 0x200a,
		r == 0x2028 || r == 0x2029 || r == 0x205f || r == 0x3000:
		return true
	}
	return false
}

func trimAll(s string) string { return strings.TrimFunc(s, isJavaSpace) }

var (
	intLiteralRE = regexp.MustCompile(`^[+-]?[0-9]+$`)
	decLiteralRE = regexp.MustCompile(`^[+-]?([0-9]+\.?[0-9]*|\.[0-9]+)([eE][+-]?[0-9]+)?$`)
)

func parseSparkDouble(s string) (float64, bool) {
	s = trimAll(s)
	if s == "" {
		return 0, false
	}
	switch strings.ToLower(s) {
	case "inf", "+inf", "infinity", "+infinity":
		return math.Inf(1), true
	case "-inf", "-infinity":
		return math.Inf(-1), true
	case "nan", "+nan", "-nan":
		return math.NaN(), true
	}
	body := s
	if n := len(body); n > 1 && strings.ContainsRune("dDfF", rune(body[n-1])) && !strings.HasPrefix(strings.ToLower(body), "0x") {
		body = body[:n-1]
	}
	f, err := strconv.ParseFloat(body, 64)
	if err != nil {
		if ne, ok := err.(*strconv.NumError); ok && ne.Err == strconv.ErrRange {
			return f, true // Java answers the infinity or zero it rounds to
		}
		return 0, false
	}
	return f, true
}

// ratToDecimal rounds an exact rational to the target decimal, half up, and
// refuses what does not fit its precision.
func ratToDecimal(r *big.Rat, t castTarget) (frame.Value, bool) {
	scale := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(t.scale)), nil)
	num := new(big.Int).Mul(r.Num(), scale)
	den := r.Denom()
	q, rem := new(big.Int).QuoRem(num, den, new(big.Int))
	twice := new(big.Int).Mul(new(big.Int).Abs(rem), big.NewInt(2))
	if twice.Cmp(den) >= 0 {
		if num.Sign() < 0 {
			q.Sub(q, big.NewInt(1))
		} else {
			q.Add(q, big.NewInt(1))
		}
	}
	u, ok := decimal.FromBig(q)
	if !ok || !u.FitsPrecision(t.prec) {
		return frame.Value{}, false
	}
	return frame.DecimalOf(u, t.scale, t.prec), true
}

func ratOf(o frame.Value) (*big.Rat, bool) {
	switch o.Kind {
	case frame.KindInt:
		return new(big.Rat).SetInt64(o.I), true
	case frame.KindDecimal:
		den := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(o.Scale)), nil)
		return new(big.Rat).SetFrac(o.Unscaled().Big(), den), true
	case frame.KindFloat:
		if math.IsNaN(o.F) || math.IsInf(o.F, 0) {
			return nil, false
		}
		r, ok := new(big.Rat).SetString(strconv.FormatFloat(o.F, 'f', -1, 64))
		return r, ok
	}
	return nil, false
}

// javaDoubleString is Double.toString: the shortest digits that round-trip,
// plain for magnitudes in [1e-3, 1e7) and scientific outside it, always with
// at least one digit after the point.
func javaDoubleString(f float64) string {
	switch {
	case math.IsNaN(f):
		return "NaN"
	case math.IsInf(f, 1):
		return "Infinity"
	case math.IsInf(f, -1):
		return "-Infinity"
	case f == 0:
		if math.Signbit(f) {
			return "-0.0"
		}
		return "0.0"
	}
	sign := ""
	if f < 0 {
		sign, f = "-", -f
	}
	e := strconv.FormatFloat(f, 'e', -1, 64) // d.ddde+XX
	mant, expStr, _ := strings.Cut(e, "e")
	exp, _ := strconv.Atoi(expStr)
	digits := strings.Replace(mant, ".", "", 1)
	if f >= 1e-3 && f < 1e7 {
		switch {
		case exp >= 0:
			for len(digits) <= exp {
				digits += "0"
			}
			ip, fp := digits[:exp+1], digits[exp+1:]
			if fp == "" {
				fp = "0"
			}
			return sign + ip + "." + fp
		default:
			return sign + "0." + strings.Repeat("0", -exp-1) + digits
		}
	}
	fp := digits[1:]
	if fp == "" {
		fp = "0"
	}
	return sign + digits[:1] + "." + fp + "E" + strconv.Itoa(exp)
}

func timestampString(t time.Time) string {
	t = t.UTC()
	s := t.Format("2006-01-02 15:04:05")
	if us := t.Nanosecond() / 1000; us != 0 {
		s += strings.TrimRight(fmt.Sprintf(".%06d", us), "0")
	}
	return s
}

// ---- strings to dates and timestamps -----------------------------------------

func isValidDigits(segment, digits int) bool {
	if segment == 0 {
		return digits >= 4 && digits <= 7
	}
	return digits > 0 && digits <= 2
}

// scanDate reads [+-]yyyy[-[m]m[-[d]d]] from the front of s, stopping at the
// first space or T. It returns the date, the bytes consumed and whether the
// date part was well formed.
func scanDate(s string) (year, month, day, n int, ok bool) {
	segs := [3]int{1, 1, 1}
	sign, i, cur, digits, j := 1, 0, 0, 0, 0
	if j < len(s) && (s[j] == '-' || s[j] == '+') {
		if s[j] == '-' {
			sign = -1
		}
		j++
	}
	for j < len(s) && i < 3 && s[j] != ' ' && s[j] != 'T' {
		c := s[j]
		if i < 2 && c == '-' {
			if !isValidDigits(i, digits) {
				return 0, 0, 0, 0, false
			}
			segs[i] = cur
			cur, digits = 0, 0
			i++
		} else {
			if c < '0' || c > '9' {
				return 0, 0, 0, 0, false
			}
			cur = cur*10 + int(c-'0')
			digits++
		}
		j++
	}
	if !isValidDigits(i, digits) {
		return 0, 0, 0, 0, false
	}
	if i < 2 && j < len(s) {
		return 0, 0, 0, 0, false
	}
	segs[i] = cur
	y := sign * segs[0]
	if segs[1] < 1 || segs[1] > 12 || segs[2] < 1 || segs[2] > 31 {
		return 0, 0, 0, 0, false
	}
	d := time.Date(y, time.Month(segs[1]), segs[2], 0, 0, 0, 0, time.UTC)
	if d.Day() != segs[2] || int(d.Month()) != segs[1] {
		return 0, 0, 0, 0, false
	}
	return y, segs[1], segs[2], j, true
}

// parseSparkDate is the cast from string to date: the time after a space or T
// is ignored.
func parseSparkDate(s string) (time.Time, bool) {
	s = trimAll(s)
	if s == "" {
		return time.Time{}, false
	}
	y, m, d, _, ok := scanDate(s)
	if !ok {
		return time.Time{}, false
	}
	return time.Date(y, time.Month(m), d, 0, 0, 0, 0, time.UTC), true
}

// parseSparkTimestamp is the cast from string to timestamp: a date, then
// optionally a space or T and [h]h:[m]m[:[s]s[.fraction]] and a zone.
func parseSparkTimestamp(s string) (time.Time, bool) {
	s = trimAll(s)
	if s == "" {
		return time.Time{}, false
	}
	y, mo, d, n, ok := scanDate(s)
	if !ok {
		return time.Time{}, false
	}
	rest := s[n:]
	if rest == "" {
		return time.Date(y, time.Month(mo), d, 0, 0, 0, 0, time.UTC), true
	}
	if rest[0] != ' ' && rest[0] != 'T' {
		return time.Time{}, false
	}
	rest = rest[1:]
	if rest == "" { // "2026-08-31 " is the date
		return time.Date(y, time.Month(mo), d, 0, 0, 0, 0, time.UTC), true
	}
	num := func(maxDigits int) (int, int, bool) {
		v, k := 0, 0
		for k < len(rest) && k < maxDigits && rest[k] >= '0' && rest[k] <= '9' {
			v = v*10 + int(rest[k]-'0')
			k++
		}
		return v, k, k > 0
	}
	h, k, ok := num(2)
	if !ok || k >= len(rest) || rest[k] != ':' {
		return time.Time{}, false
	}
	rest = rest[k+1:]
	mi, k, ok := num(2)
	if !ok {
		return time.Time{}, false
	}
	rest = rest[k:]
	sec, nano := 0, 0
	if strings.HasPrefix(rest, ":") {
		rest = rest[1:]
		var ok bool
		sec, k, ok = num(2)
		if !ok {
			return time.Time{}, false
		}
		rest = rest[k:]
		if strings.HasPrefix(rest, ".") {
			rest = rest[1:]
			fracDigits := 0
			for fracDigits < len(rest) && rest[fracDigits] >= '0' && rest[fracDigits] <= '9' {
				fracDigits++
			}
			if fracDigits == 0 {
				return time.Time{}, false
			}
			frac := rest[:fracDigits]
			rest = rest[fracDigits:]
			if len(frac) > 6 {
				frac = frac[:6]
			}
			for len(frac) < 6 {
				frac += "0"
			}
			us, _ := strconv.Atoi(frac)
			nano = us * 1000
		}
	}
	if h > 23 || mi > 59 || sec > 59 {
		return time.Time{}, false
	}
	loc := time.UTC
	offset := 0
	if zone := strings.TrimSpace(rest); zone != "" {
		off, l, zn, ok := parseZone(zone, ptok{letter: 'X', count: 3})
		if !ok || zn != len(zone) {
			return time.Time{}, false
		}
		if l != nil {
			loc = l
		}
		offset = off
	}
	t := time.Date(y, time.Month(mo), d, h, mi, sec, nano, loc)
	return t.Add(-time.Duration(offset) * time.Second).UTC(), true
}

// ---- the cast itself -------------------------------------------------------------

// castValue converts o to the target, raising where Spark's ANSI cast raises.
func castValue(o frame.Value, t castTarget) (frame.Value, error) {
	if o.Null {
		return frame.NullOf(t.kind), nil
	}
	if t.name == "binary" {
		return castToBinary(o)
	}
	switch t.kind {
	case frame.KindString:
		return castToString(o), nil
	case frame.KindBool:
		return castToBool(o, t)
	case frame.KindInt:
		return castToInt(o, t)
	case frame.KindFloat:
		return castToFloat(o, t)
	case frame.KindDecimal:
		return castToDecimal(o, t)
	case frame.KindDate:
		return castToDate(o, t)
	case frame.KindTimestamp:
		return castToTimestamp(o, t)
	}
	return frame.Value{}, fmt.Errorf("UNKNOWN_TYPE: cannot cast to %s", t.name)
}

func castToString(o frame.Value) frame.Value {
	switch o.Kind {
	case frame.KindFloat:
		return frame.Str(javaDoubleString(o.F))
	case frame.KindTimestamp:
		return frame.Str(timestampString(o.T))
	case frame.KindBool:
		return frame.Str(strconv.FormatBool(o.B))
	}
	return frame.Str(o.String())
}

func castToBool(o frame.Value, t castTarget) (frame.Value, error) {
	switch o.Kind {
	case frame.KindBool:
		return o, nil
	case frame.KindInt:
		return frame.Bool(o.I != 0), nil
	case frame.KindDecimal:
		return frame.Bool(!o.Unscaled().IsZero()), nil
	case frame.KindFloat:
		return frame.Bool(o.F != 0), nil
	case frame.KindString:
		switch strings.ToLower(trimAll(o.S)) {
		case "t", "true", "y", "yes", "1":
			return frame.Bool(true), nil
		case "f", "false", "n", "no", "0":
			return frame.Bool(false), nil
		}
		return frame.Value{}, castInvalid(o, t)
	}
	return frame.Value{}, fmt.Errorf("DATATYPE_MISMATCH: cannot cast %s to BOOLEAN", o.Kind)
}

func castToInt(o frame.Value, t castTarget) (frame.Value, error) {
	lo, hi := intRange(t.bits)
	check := func(v int64) (frame.Value, error) {
		if v < lo || v > hi {
			return frame.Value{}, castOverflow(o, t)
		}
		return frame.Int(v), nil
	}
	switch o.Kind {
	case frame.KindInt:
		return check(o.I)
	case frame.KindBool:
		if o.B {
			return frame.Int(1), nil
		}
		return frame.Int(0), nil
	case frame.KindDecimal:
		// Toward zero, as Spark truncates.
		q, _ := decimal.QuoRem128(o.Unscaled(), decimal.Pow10(o.Scale))
		if !q.IsInt64() {
			return frame.Value{}, castOverflow(o, t)
		}
		return check(q.Int64())
	case frame.KindFloat:
		if math.IsNaN(o.F) || math.IsInf(o.F, 0) {
			return frame.Value{}, castInvalid(o, t)
		}
		tr := math.Trunc(o.F)
		if tr < float64(lo) || tr >= float64(hi)+1 {
			return frame.Value{}, castOverflow(o, t)
		}
		return check(int64(tr))
	case frame.KindString:
		s := trimAll(o.S)
		if !intLiteralRE.MatchString(s) {
			return frame.Value{}, castInvalid(o, t)
		}
		v, err := strconv.ParseInt(strings.TrimPrefix(s, "+"), 10, 64)
		if err != nil {
			return frame.Value{}, castOverflow(o, t)
		}
		return check(v)
	case frame.KindTimestamp:
		return check(o.T.Unix())
	}
	return frame.Value{}, fmt.Errorf("DATATYPE_MISMATCH: cannot cast %s to %s", o.Kind, strings.ToUpper(t.name))
}

func castToFloat(o frame.Value, t castTarget) (frame.Value, error) {
	switch o.Kind {
	case frame.KindFloat:
		return o, nil
	case frame.KindInt:
		return frame.Float(float64(o.I)), nil
	case frame.KindDecimal:
		if o.Hi == 0 {
			return frame.Float(decimal.Float(o.I, o.Scale)), nil
		}
		return frame.Float(decimal.FloatWide(o.Unscaled(), o.Scale)), nil
	case frame.KindBool:
		if o.B {
			return frame.Float(1), nil
		}
		return frame.Float(0), nil
	case frame.KindString:
		f, ok := parseSparkDouble(o.S)
		if !ok {
			return frame.Value{}, castInvalid(o, t)
		}
		return frame.Float(f), nil
	case frame.KindTimestamp:
		return frame.Float(float64(o.T.UnixMicro()) / 1e6), nil
	}
	return frame.Value{}, fmt.Errorf("DATATYPE_MISMATCH: cannot cast %s to DOUBLE", o.Kind)
}

func castToDecimal(o frame.Value, t castTarget) (frame.Value, error) {
	// Exact operands move between scales without a rational: a decimal is
	// rounded half up to the target scale, an integer widened, and either is
	// then held to the target's precision.
	switch o.Kind {
	case frame.KindDecimal, frame.KindInt:
		n := o.DecimalNumber()
		u, err := decimal.RoundWide(n.U, n.Scale, t.scale, decimal.HalfUp)
		if err != nil || !u.FitsPrecision(t.prec) {
			return frame.Value{}, castOverflow(o, t)
		}
		return frame.DecimalOf(u, t.scale, t.prec), nil
	}
	var r *big.Rat
	switch o.Kind {
	case frame.KindString:
		s := trimAll(o.S)
		if !decLiteralRE.MatchString(s) {
			return frame.Value{}, castInvalid(o, t)
		}
		var ok bool
		if r, ok = new(big.Rat).SetString(s); !ok {
			return frame.Value{}, castInvalid(o, t)
		}
	case frame.KindBool:
		r = new(big.Rat).SetInt64(map[bool]int64{false: 0, true: 1}[o.B])
	default:
		var ok bool
		if r, ok = ratOf(o); !ok {
			if o.Kind == frame.KindFloat {
				return frame.Value{}, castInvalid(o, t)
			}
			return frame.Value{}, fmt.Errorf("DATATYPE_MISMATCH: cannot cast %s to DECIMAL", o.Kind)
		}
	}
	v, ok := ratToDecimal(r, t)
	if !ok {
		return frame.Value{}, castOverflow(o, t)
	}
	return v, nil
}

func dateOnly(t time.Time) time.Time {
	t = t.UTC()
	return time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
}

func castToDate(o frame.Value, t castTarget) (frame.Value, error) {
	switch o.Kind {
	case frame.KindDate:
		return frame.Date(dateOnly(o.T)), nil
	case frame.KindTimestamp:
		return frame.Date(dateOnly(o.T)), nil
	case frame.KindString:
		d, ok := parseSparkDate(o.S)
		if !ok {
			return frame.Value{}, castInvalid(o, t)
		}
		return frame.Date(d), nil
	}
	return frame.Value{}, fmt.Errorf("DATATYPE_MISMATCH: cannot cast %s to DATE", o.Kind)
}

func castToTimestamp(o frame.Value, t castTarget) (frame.Value, error) {
	switch o.Kind {
	case frame.KindTimestamp:
		return o, nil
	case frame.KindDate:
		return frame.Time(dateOnly(o.T)), nil
	case frame.KindString:
		ts, ok := parseSparkTimestamp(o.S)
		if !ok {
			return frame.Value{}, castInvalid(o, t)
		}
		return frame.Time(ts), nil
	case frame.KindInt:
		return frame.Time(time.Unix(o.I, 0).UTC()), nil
	case frame.KindFloat:
		if math.IsNaN(o.F) || math.IsInf(o.F, 0) {
			return frame.Value{}, castInvalid(o, t)
		}
		micros := int64(math.Floor(o.F * 1e6))
		return frame.Time(time.UnixMicro(micros).UTC()), nil
	case frame.KindDecimal:
		r, _ := ratOf(o)
		r.Mul(r, big.NewRat(1_000_000, 1))
		micros := new(big.Int).Div(r.Num(), r.Denom())
		return frame.Time(time.UnixMicro(micros.Int64()).UTC()), nil
	}
	return frame.Value{}, fmt.Errorf("DATATYPE_MISMATCH: cannot cast %s to TIMESTAMP", o.Kind)
}

// needDate and needTimestamp are the implicit casts a datetime function makes
// of a string argument. They raise on a string Spark would refuse.
func needTimestamp(v frame.Value) (time.Time, error) {
	if v.Kind == frame.KindDate || v.Kind == frame.KindTimestamp {
		return v.T.UTC(), nil
	}
	got, err := castToTimestamp(v, castTarget{name: "timestamp", kind: frame.KindTimestamp})
	if err != nil {
		return time.Time{}, err
	}
	return got.T, nil
}

func needDate(v frame.Value) (time.Time, error) {
	got, err := castToDate(v, castTarget{name: "date", kind: frame.KindDate})
	if err != nil {
		return time.Time{}, err
	}
	return got.T, nil
}

func init() {
	register("cast", "conversion", frame.KindString, true, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 1 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: cast needs a type name")
		}
		t, err := castTargetOf(args[0].asString())
		if err != nil {
			return frame.Value{}, err
		}
		return castValue(o, t)
	})
	register("try_cast", "conversion", frame.KindString, true, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 1 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: try_cast needs a type name")
		}
		t, err := castTargetOf(args[0].asString())
		if err != nil {
			return frame.Value{}, err
		}
		v, err := castValue(o, t)
		if err != nil {
			null := frame.NullOf(t.kind)
			null.Scale, null.Prec = t.scale, t.prec
			return null, nil
		}
		return v, nil
	})

	// The named conversions: int(x) is CAST(x AS INT).
	named := func(name, target string, kind frame.Kind) {
		t, _ := parseCastTarget(target)
		register(name, "conversion", kind, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
			return castValue(o, t)
		})
	}
	for _, n := range []string{"bigint", "int", "smallint", "tinyint"} {
		named(n, n, frame.KindInt)
	}
	named("double", "double", frame.KindFloat)
	named("float", "double", frame.KindFloat)
	// decimal(x, p, s) is cast(x as decimal(p,s)): the declared output field
	// (FieldFor) carries p and s, and so must the conversion.
	register("decimal", "conversion", frame.KindDecimal, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		t, _ := parseCastTarget("decimal")
		if len(args) == 2 {
			p, pok := args[0].asInt()
			s, sok := args[1].asInt()
			if pok && sok {
				if tt, ok := parseCastTarget(fmt.Sprintf("decimal(%d,%d)", p, s)); ok {
					t = tt
				}
			}
		}
		return castValue(o, t)
	})
	named("string", "string", frame.KindString)
	named("binary", "binary", frame.KindString)
	named("boolean", "boolean", frame.KindBool)
	named("date", "date", frame.KindDate)
	named("timestamp", "timestamp", frame.KindTimestamp)
}
