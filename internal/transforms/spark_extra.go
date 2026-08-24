package transforms

// The remaining scalar functions Spark SQL documents that this engine's value
// model can carry: conditionals, regex extraction, URL parsing, bitwise shifts
// and the nondeterministic generators.
//
// The boundary is deliberate: functions that return an array or a map — split,
// regexp_extract_all, collect_list, every higher-order function — need kinds
// this columnar frame does not have, and pretending with delimited strings
// would make their results ambiguous to read back. They stay unregistered,
// which means declaring one is a typed refusal rather than a wrong answer.

import (
	"crypto/rand"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"
	mathrand "math/rand"
	"net/url"
	"strings"
	"time"

	"github.com/xogtatech/etl-engine-go/internal/frame"
)

func init() {
	// ---- conditional -------------------------------------------------------
	register("if", "conditional", frame.KindString, true, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 2 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: if needs a then and an else")
		}
		// The condition is truthy only for boolean true or non-zero; null is
		// not true, so it takes the else branch as Spark's if(null, a, b) does.
		truthy := false
		switch {
		case o.Null:
		case o.Kind == frame.KindBool:
			truthy = o.B
		default:
			f, ok := o.AsFloat()
			truthy = ok && f != 0
		}
		if truthy {
			return args[0].asValue(), nil
		}
		return args[1].asValue(), nil
	})

	register("typeof", "conditional", frame.KindString, true, func(o frame.Value, _ []resolved) (frame.Value, error) {
		if o.Null {
			return frame.Str("void"), nil
		}
		switch o.Kind {
		case frame.KindInt:
			return frame.Str("int"), nil
		case frame.KindFloat:
			return frame.Str("double"), nil
		case frame.KindBool:
			return frame.Str("boolean"), nil
		case frame.KindDate:
			return frame.Str("date"), nil
		case frame.KindTimestamp:
			return frame.Str("timestamp"), nil
		default:
			return frame.Str("string"), nil
		}
	})

	// ---- regular expressions ----------------------------------------------
	register("regexp_extract", "string", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 1 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: regexp_extract needs a pattern")
		}
		re, err := compilePattern(args[0].asString())
		if err != nil {
			return frame.Value{}, err
		}
		idx := 1 // Spark defaults to the first capture group, not the whole match
		if len(args) > 1 {
			idx, _ = args[1].asInt()
		}
		groups := re.FindStringSubmatch(o.String())
		if groups == nil || idx < 0 || idx >= len(groups) {
			return frame.Str(""), nil
		}
		return frame.Str(groups[idx]), nil
	})

	register("regexp_substr", "string", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 1 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: regexp_substr needs a pattern")
		}
		re, err := compilePattern(args[0].asString())
		if err != nil {
			return frame.Value{}, err
		}
		idx := 1
		if len(args) > 1 {
			idx, _ = args[1].asInt()
		}
		groups := re.FindStringSubmatch(o.String())
		if groups == nil || idx < 0 || idx >= len(groups) {
			return frame.NullOf(frame.KindString), nil
		}
		return frame.Str(groups[idx]), nil
	})

	register("regexp_count", "string", frame.KindInt, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 1 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: regexp_count needs a pattern")
		}
		re, err := compilePattern(args[0].asString())
		if err != nil {
			return frame.Value{}, err
		}
		return frame.Int(int64(len(re.FindAllStringIndex(o.String(), -1)))), nil
	})

	register("regexp_instr", "string", frame.KindInt, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 1 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: regexp_instr needs a pattern")
		}
		re, err := compilePattern(args[0].asString())
		if err != nil {
			return frame.Value{}, err
		}
		loc := re.FindStringIndex(o.String())
		if loc == nil {
			return frame.Int(0), nil
		}
		return frame.Int(int64(len([]rune(o.String()[:loc[0]])) + 1)), nil
	})

	// ---- URLs ---------------------------------------------------------------
	register("parse_url", "string", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 1 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: parse_url needs a part to extract")
		}
		u, err := url.Parse(strings.TrimSpace(o.String()))
		if err != nil {
			return frame.NullOf(frame.KindString), nil
		}
		part := strings.ToLower(args[0].asString())
		switch part {
		case "host":
			return frame.Str(u.Hostname()), nil
		case "port":
			return frame.Str(u.Port()), nil
		case "path":
			return frame.Str(u.EscapedPath()), nil
		case "query":
			return frame.Str(u.RawQuery), nil
		case "ref":
			return frame.Str(u.Fragment), nil
		case "protocol", "scheme":
			return frame.Str(u.Scheme), nil
		case "userinfo":
			if u.User == nil {
				return frame.Str(""), nil
			}
			return frame.Str(u.User.String()), nil
		case "authority":
			return frame.Str(u.Host), nil
		case "file":
			p := u.EscapedPath()
			if u.RawQuery != "" {
				p += "?" + u.RawQuery
			}
			return frame.Str(p), nil
		case "searchquery": // Hive spelling of query
			return frame.Str(u.RawQuery), nil
		default:
			if strings.HasPrefix(part, "query:") {
				key := strings.TrimPrefix(part, "query:")
				for _, kv := range strings.Split(u.RawQuery, "&") {
					if k, v, found := strings.Cut(kv, "="); found && k == key {
						return frame.Str(v), nil
					}
				}
				return frame.NullOf(frame.KindString), nil
			}
			return frame.Value{}, fmt.Errorf(
				"UNSUPPORTED_PART: %q is not a part parse_url extracts", part)
		}
	})

	// format_string's owning column is the format; the declared arguments are
	// what it renders. Literals keep their native kind so %d/%f behave.
	register("format_string", "string", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		native := make([]any, len(args))
		for i, a := range args {
			v := a.asValue()
			switch v.Kind {
			case frame.KindInt:
				native[i] = v.I
			case frame.KindFloat:
				native[i] = v.F
			case frame.KindBool:
				native[i] = v.B
			case frame.KindDate, frame.KindTimestamp:
				native[i] = v.T.UTC().Format(time.RFC3339Nano)
			default:
				native[i] = v.String()
			}
		}
		return frame.Str(fmt.Sprintf(o.String(), native...)), nil
	})

	// mask hides a value's shape: upper-case letters become X, lower-case x,
	// digits n — and anything else stays as it is unless a fifth argument
	// names a replacement, which is how Spark's defaults behave.
	register("mask", "string", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		get := func(i int, def rune) rune {
			if len(args) > i {
				r := []rune(args[i].asString())
				if len(r) > 0 {
					return r[0]
				}
			}
			return def
		}
		upper, lower, digit := get(0, 'X'), get(1, 'x'), get(2, 'n')
		var b strings.Builder
		for _, r := range o.String() {
			switch {
			case r >= 'A' && r <= 'Z':
				b.WriteRune(upper)
			case r >= 'a' && r <= 'z':
				b.WriteRune(lower)
			case r >= '0' && r <= '9':
				b.WriteRune(digit)
			default:
				b.WriteRune(get(3, r))
			}
		}
		return frame.Str(b.String()), nil
	})

	register("encode", "conversion", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		charset := "UTF-8"
		if len(args) > 0 {
			charset = strings.ToUpper(strings.TrimSpace(args[0].asString()))
		}
		switch charset {
		case "UTF-8", "UTF8", "US-ASCII", "ASCII", "ISO-8859-1", "LATIN1":
			// This engine's strings already carry UTF-8 bytes; the encodings we
			// can honour are identity at the byte level.
			return frame.Str(o.String()), nil
		}
		// Spark raises for an unknown charset rather than answering; so do we.
		return frame.Value{}, fmt.Errorf(
			"INVALID_CHARSET: %q is not a charset this engine can encode to", args[0].asString())
	})
	register("decode", "conversion", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		charset := "UTF-8"
		if len(args) > 0 {
			charset = strings.ToUpper(strings.TrimSpace(args[0].asString()))
		}
		switch charset {
		case "UTF-8", "UTF8", "US-ASCII", "ASCII", "ISO-8859-1", "LATIN1":
			return frame.Str(o.String()), nil
		}
		return frame.Value{}, fmt.Errorf(
			"INVALID_CHARSET: %q is not a charset this engine can decode from", args[0].asString())
	})

	// ---- hash ---------------------------------------------------------------
	// Spark spells the SHA-1 digest both sha(expr) and sha1(expr).
	sha1Hex := func(o frame.Value, _ []resolved) (frame.Value, error) {
		sum := sha1.Sum([]byte(o.String()))
		return frame.Str(hex.EncodeToString(sum[:])), nil
	}
	register("sha", "hash", frame.KindString, false, sha1Hex)
	register("sha1", "hash", frame.KindString, false, sha1Hex)
	register("sha256", "hash", frame.KindString, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		sum := sha256.Sum256([]byte(o.String()))
		return frame.Str(hex.EncodeToString(sum[:])), nil
	})

	// ---- math: integer operations ------------------------------------------
	binaryInt := func(name string, f func(a, b int64) int64) {
		register(name, "math", frame.KindInt, false, func(o frame.Value, args []resolved) (frame.Value, error) {
			a, ok := o.AsFloat()
			if !ok || len(args) == 0 {
				return frame.NullOf(frame.KindInt), nil
			}
			b, ok := args[0].asFloat()
			if !ok {
				return frame.NullOf(frame.KindInt), nil
			}
			return frame.Int(f(int64(a), int64(b))), nil
		})
	}
	// mod follows the dividend's sign, as Go's % does and as Spark's mod
	// does; pmod is the floored variant registered alongside pow above. A
	// zero divisor answers null — what Spark's own suggestion (try_mod)
	// would return — rather than a fabricated remainder.
	register("mod", "math", frame.KindInt, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		a, ok := o.AsFloat()
		if !ok || len(args) == 0 {
			return frame.NullOf(frame.KindInt), nil
		}
		b, ok := args[0].asFloat()
		if !ok || int64(b) == 0 {
			return frame.NullOf(frame.KindInt), nil
		}
		return frame.Int(int64(a) % int64(b)), nil
	})
	binaryInt("shiftleft", func(a, b int64) int64 { return a << uint(b&63) })
	binaryInt("shiftright", func(a, b int64) int64 { return a >> uint(b&63) })
	// shiftrightunsigned is logical: the sign bit shifts like any other.
	binaryInt("shiftrightunsigned", func(a, b int64) int64 {
		return int64(uint64(a) >> uint(b&63))
	})

	// ---- generators ---------------------------------------------------------
	// These are nondeterministic by nature: two runs of one pipeline produce
	// different values where they are used, which is their purpose. A document
	// chasing byte-identical output must not call them.
	register("uuid", "generator", frame.KindString, true, func(_ frame.Value, _ []resolved) (frame.Value, error) {
		var b [16]byte
		if _, err := rand.Read(b[:]); err != nil {
			return frame.NullOf(frame.KindString), nil
		}
		b[6] = (b[6] & 0x0f) | 0x40 // version 4
		b[8] = (b[8] & 0x3f) | 0x80 // RFC 4122 variant
		return frame.Str(fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])), nil
	})
	register("rand", "generator", frame.KindFloat, true, func(_ frame.Value, _ []resolved) (frame.Value, error) {
		return frame.Float(mathrand.Float64()), nil
	})
	register("randn", "generator", frame.KindFloat, true, func(_ frame.Value, _ []resolved) (frame.Value, error) {
		return frame.Float(mathrand.NormFloat64()), nil
	})
}

// The try_ family answers null where the plain form would raise — Spark added
// them so an edge case becomes a filterable null instead of a failed run.
func init() {
	binaryTry := func(name string, f func(a, b float64) float64) {
		register(name, "math", frame.KindFloat, false, func(o frame.Value, args []resolved) (frame.Value, error) {
			a, ok := o.AsFloat()
			if !ok || len(args) == 0 {
				return frame.NullOf(frame.KindFloat), nil
			}
			b, ok := args[0].asFloat()
			if !ok {
				return frame.NullOf(frame.KindFloat), nil
			}
			r := f(a, b)
			if math.IsNaN(r) || math.IsInf(r, 0) {
				return frame.NullOf(frame.KindFloat), nil
			}
			return frame.Float(r), nil
		})
	}
	binaryTry("try_add", func(a, b float64) float64 { return a + b })
	binaryTry("try_subtract", func(a, b float64) float64 { return a - b })
	binaryTry("try_multiply", func(a, b float64) float64 { return a * b })
	binaryTry("try_divide", func(a, b float64) float64 { return a / b })

	register("try_to_timestamp", "datetime", frame.KindTimestamp, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		t, err := parseTime(o.String())
		if err != nil {
			return frame.NullOf(frame.KindTimestamp), nil
		}
		return frame.Time(t), nil
	})

	register("timestamp_seconds", "datetime", frame.KindTimestamp, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		n, ok := o.AsFloat()
		if !ok {
			return frame.NullOf(frame.KindTimestamp), nil
		}
		return frame.Time(time.Unix(int64(n), 0).UTC()), nil
	})

	// now is Spark's alias for current_timestamp.
	register("now", "datetime", frame.KindTimestamp, true, func(_ frame.Value, _ []resolved) (frame.Value, error) {
		return frame.Time(time.Now().UTC()), nil
	})
	// The session zone is pinned by design, so this is constant here — but it
	// answers honestly about *this* engine rather than inheriting the host's.
	register("current_timezone", "datetime", frame.KindString, true, func(_ frame.Value, _ []resolved) (frame.Value, error) {
		return frame.Str("UTC"), nil
	})

	// date_part(field, expr): the owning column is expr, the declared argument
	// names the field. The field set matches Spark's documented spellings.
	register("date_part", "datetime", frame.KindInt, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) == 0 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: date_part needs a field name")
		}
		t, ok := asTime(o)
		if !ok {
			return frame.NullOf(frame.KindInt), nil
		}
		u := t.UTC()
		switch strings.ToLower(strings.TrimSpace(args[0].asString())) {
		case "year", "years", "yyyy", "yy":
			return frame.Int(int64(u.Year())), nil
		case "quarter", "quarters":
			return frame.Int(int64((int(u.Month())-1)/3 + 1)), nil
		case "month", "months":
			return frame.Int(int64(u.Month())), nil
		case "week", "weeks":
			_, w := u.ISOWeek()
			return frame.Int(int64(w)), nil
		case "day", "days":
			return frame.Int(int64(u.Day())), nil
		case "dayofweek":
			return frame.Int(int64(u.Weekday()) + 1), nil
		case "doy":
			return frame.Int(int64(u.YearDay())), nil
		case "dow":
			return frame.Int((int64(u.Weekday()) + 6) % 7), nil
		case "hour":
			return frame.Int(int64(u.Hour())), nil
		case "minute":
			return frame.Int(int64(u.Minute())), nil
		case "second":
			return frame.Int(int64(u.Second())), nil
		}
		return frame.Value{}, fmt.Errorf(
			"UNSUPPORTED_FIELD: %q is not a field date_part extracts", args[0].asString())
	})
	register("datepart", "datetime", frame.KindInt, false, registry["date_part"].fn)
}
