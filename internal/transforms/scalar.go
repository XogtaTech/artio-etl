package transforms

// The mechanical tier of the Spark function registry.
//
// These are the functions whose behaviour is a Go standard-library call away.
// "Mechanical" describes the *implementation*, not the semantics — those had to
// be measured against Spark 4.2 rather than assumed, because they are not
// consistent even within one group:
//
//	sqrt(-1)  -> NaN        acos(2) -> NaN
//	ln(0)     -> NULL       ln(-1)  -> NULL      log(10, 0) -> NULL
//	cot(0)    -> Infinity
//
// A domain error is NaN in one family, null in another, and infinity in a third.
// Guessing produces a function that looks right and is wrong on the edge, which
// is the failure mode a row count never catches. Every convention encoded below
// is one that was run against Spark; where a group shares a convention it is
// stated once on the helper.

import (
	"fmt"
	"hash/crc32"
	"math"
	"math/bits"
	"net/url"
	"strings"

	"github.com/xogtatech/artio-etl/internal/decimal"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// nanUnary registers a float function whose domain errors produce NaN or
// Infinity, and which is therefore just the Go call. Verified: acos, asin and
// sqrt all return NaN outside their domain; cot(0) returns +Inf.
func nanUnary(name string, f func(float64) float64) {
	register(name, "math", frame.KindFloat, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		x, ok := o.AsApproximate()
		if !ok {
			return frame.NullOf(frame.KindFloat), nil
		}
		return frame.Float(f(x)), nil
	})
}

// nullUnary registers a float function whose domain errors produce NULL. The
// log family behaves this way: ln(0) and ln(-1) are both null, where Go would
// hand back -Inf and NaN.
func nullUnary(name string, f func(float64) float64) {
	register(name, "math", frame.KindFloat, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		x, ok := o.AsApproximate()
		if !ok {
			return frame.NullOf(frame.KindFloat), nil
		}
		r := f(x)
		if math.IsNaN(r) || math.IsInf(r, 0) {
			return frame.NullOf(frame.KindFloat), nil
		}
		return frame.Float(r), nil
	})
}

// strUnary registers a string function. Null propagation is handled by Apply.
func strUnary(name string, f func(string) string) {
	register(name, "string", frame.KindString, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		return frame.Str(f(o.String())), nil
	})
}

func intUnary(name, group string, f func(frame.Value) int64) {
	register(name, group, frame.KindInt, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		return frame.Int(f(o)), nil
	})
}

func init() {
	// ---- trigonometry and friends: NaN/Inf on domain errors ---------------
	for name, f := range map[string]func(float64) float64{
		"acos": math.Acos, "acosh": math.Acosh, "asin": math.Asin,
		"asinh": math.Asinh, "atan": math.Atan, "atanh": math.Atanh,
		"cbrt": math.Cbrt, "cos": math.Cos, "cosh": math.Cosh,
		"sin": math.Sin, "sinh": math.Sinh, "tan": math.Tan, "tanh": math.Tanh,
		"exp": math.Exp, "expm1": math.Expm1, "rint": math.RoundToEven,
		"degrees": func(x float64) float64 { return x * 180 / math.Pi },
		"radians": func(x float64) float64 { return x * math.Pi / 180 },
		"cot":     func(x float64) float64 { return 1 / math.Tan(x) },
		"sec":     func(x float64) float64 { return 1 / math.Cos(x) },
		"csc":     func(x float64) float64 { return 1 / math.Sin(x) },
	} {
		nanUnary(name, f)
	}

	// ---- the log family: NULL on domain errors ----------------------------
	for name, f := range map[string]func(float64) float64{
		"ln": math.Log, "log10": math.Log10, "log2": math.Log2,
		"log1p": math.Log1p,
	} {
		nullUnary(name, f)
	}

	exactUnary("negative", "math", func(i int64) int64 { return -i }, func(f float64) float64 { return -f })
	exactUnary("positive", "math", func(i int64) int64 { return i }, func(f float64) float64 { return f })
	// factorial is null outside 0..20 — negative has no value, and 21! exceeds
	// a signed 64-bit integer, which Spark reports as null rather than wrapping.
	register("factorial", "math", frame.KindInt, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		x, ok := o.AsFloat()
		if !ok {
			return frame.NullOf(frame.KindInt), nil
		}
		n := int64(x)
		if n < 0 || n > 20 {
			return frame.NullOf(frame.KindInt), nil
		}
		r := int64(1)
		for i := int64(2); i <= n; i++ {
			r *= i
		}
		return frame.Int(r), nil
	})
	// bround is banker's rounding — half to even — where round is half away
	// from zero. bround(2.5) is 2 and bround(3.5) is 4.
	roundTo("bround", decimal.HalfEven)
	register("isnan", "math", frame.KindBool, true, func(o frame.Value, _ []resolved) (frame.Value, error) {
		if o.Null {
			return frame.Bool(false), nil
		}
		x, ok := o.AsFloat()
		return frame.Bool(ok && math.IsNaN(x)), nil
	})
	register("nanvl", "math", frame.KindFloat, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		x, ok := o.AsFloat()
		if ok && !math.IsNaN(x) {
			return frame.Float(x), nil
		}
		if len(args) > 0 {
			if y, ok := args[0].asFloat(); ok {
				return frame.Float(y), nil
			}
		}
		return frame.NullOf(frame.KindFloat), nil
	})
	register("e", "math", frame.KindFloat, true, func(frame.Value, []resolved) (frame.Value, error) {
		return frame.Float(math.E), nil
	})
	register("pi", "math", frame.KindFloat, true, func(frame.Value, []resolved) (frame.Value, error) {
		return frame.Float(math.Pi), nil
	})

	// ---- null and conditional ---------------------------------------------
	// These inspect nulls, so every one is registered null-safe.
	register("isnull", "conditional", frame.KindBool, true, func(o frame.Value, _ []resolved) (frame.Value, error) {
		return frame.Bool(o.Null), nil
	})
	register("isnotnull", "conditional", frame.KindBool, true, func(o frame.Value, _ []resolved) (frame.Value, error) {
		return frame.Bool(!o.Null), nil
	})
	nvl := func(o frame.Value, args []resolved) (frame.Value, error) {
		if !o.Null {
			return o, nil
		}
		if len(args) > 0 {
			if args[0].isNull() {
				return frame.NullOf(o.Kind), nil
			}
			// The literal keeps its own kind: nvl(int_col, 0) is an integer
			// 0, not a string that looks like one.
			return args[0].asValue(), nil
		}
		return o, nil
	}
	register("nvl", "conditional", frame.KindString, true, nvl)
	register("ifnull", "conditional", frame.KindString, true, nvl)
	// nvl2(expr, ifNotNull, ifNull) — the owning column is `expr`.
	register("nvl2", "conditional", frame.KindString, true, func(o frame.Value, args []resolved) (frame.Value, error) {
		pick := 1
		if !o.Null {
			pick = 0
		}
		if len(args) > pick {
			if args[pick].isNull() {
				return frame.NullOf(o.Kind), nil
			}
			return args[pick].asValue(), nil
		}
		return frame.NullOf(frame.KindString), nil
	})
	register("nullifzero", "conditional", frame.KindFloat, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		x, ok := o.AsApproximate()
		if ok && x == 0 {
			return frame.NullOf(o.Kind), nil
		}
		return o, nil
	})
	register("zeroifnull", "conditional", frame.KindFloat, true, func(o frame.Value, _ []resolved) (frame.Value, error) {
		if !o.Null {
			return o, nil
		}
		// The zero of the column's own kind. A null carries the kind it would
		// have held, so an integer column's null becomes an integer zero and
		// not a double one — which is the whole of this function's effect on
		// a table's type.
		switch o.Kind {
		case frame.KindInt:
			return frame.Int(0), nil
		case frame.KindDecimal:
			return frame.Decimal(0, o.Scale), nil
		}

		return frame.Float(0), nil
	})
	// equal_null is the null-safe equality: two nulls are equal to each other,
	// which is exactly what `=` does not do.
	register("equal_null", "conditional", frame.KindBool, true, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) == 0 {
			return frame.NullOf(frame.KindBool), nil
		}
		other := args[0]
		if o.Null || other.isNull() {
			return frame.Bool(o.Null && other.isNull()), nil
		}
		if eq, ok := exactEqual(o, other.asValue()); ok {
			return frame.Bool(eq), nil
		}
		return frame.Bool(o.String() == other.asString()), nil
	})

	strUnary("quote", func(s string) string {
		return "'" + strings.ReplaceAll(s, "'", "\\'") + "'"
	})
	strUnary("url_encode", url.QueryEscape)

	intUnary("char_length", "string", func(v frame.Value) int64 { return int64(len([]rune(v.String()))) })
	intUnary("character_length", "string", func(v frame.Value) int64 { return int64(len([]rune(v.String()))) })
	intUnary("len", "string", func(v frame.Value) int64 { return int64(len([]rune(v.String()))) })
	intUnary("octet_length", "string", func(v frame.Value) int64 { return int64(len(v.String())) })
	intUnary("bit_length", "string", func(v frame.Value) int64 { return int64(len(v.String()) * 8) })

	// space(n) — the owning column is the count.
	register("space", "string", frame.KindString, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		n, ok := o.AsFloat()
		if !ok || n < 0 {
			return frame.Str(""), nil
		}
		if n >= float64(MaxValueBytes())+1 {
			return frame.Value{}, checkGrowth("space", MaxValueBytes()+1, 1)
		}
		return frame.Str(strings.Repeat(" ", int(n))), nil
	})
	// A negative count yields the empty string rather than an error.
	register("repeat", "string", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		n := 0
		if len(args) > 0 {
			if v, ok := args[0].asInt(); ok {
				n = v
			}
		}
		if n <= 0 {
			return frame.Str(""), nil
		}
		s := o.String()
		if err := checkGrowth("repeat", int64(n), int64(len(s))); err != nil && s != "" {
			return frame.Value{}, err
		}
		return frame.Str(strings.Repeat(s, n)), nil
	})
	register("left", "string", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		return sideCut(o, args, true)
	})
	register("right", "string", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		return sideCut(o, args, false)
	})
	register("concat_ws", "string", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		// The owning column is the separator, matching concat_ws(sep, ...).
		sep := o.String()
		parts := make([]string, 0, len(args))
		for _, a := range args {
			if a.isNull() {
				continue // concat_ws skips nulls rather than nulling the result
			}
			parts = append(parts, a.asString())
		}
		return frame.Str(strings.Join(parts, sep)), nil
	})
	boolFn := func(name string, f func(hay, needle string) bool) {
		register(name, "string", frame.KindBool, false, func(o frame.Value, args []resolved) (frame.Value, error) {
			if len(args) == 0 {
				return frame.NullOf(frame.KindBool), nil
			}
			if args[0].isNull() {
				return frame.NullOf(frame.KindBool), nil
			}
			return frame.Bool(f(o.String(), args[0].asString())), nil
		})
	}
	boolFn("contains", strings.Contains)
	boolFn("startswith", strings.HasPrefix)
	boolFn("endswith", strings.HasSuffix)

	register("translate", "string", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 2 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: translate needs a from and a to set")
		}
		from, to := []rune(args[0].asString()), []rune(args[1].asString())
		var b strings.Builder
		for _, r := range o.String() {
			idx := -1
			for i, f := range from {
				if f == r {
					idx = i
					break
				}
			}
			switch {
			case idx < 0:
				b.WriteRune(r)
			case idx < len(to):
				b.WriteRune(to[idx])
				// a character with no counterpart is deleted
			}
		}
		return frame.Str(b.String()), nil
	})
	register("find_in_set", "string", frame.KindInt, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) == 0 {
			return frame.NullOf(frame.KindInt), nil
		}
		for i, part := range strings.Split(args[0].asString(), ",") {
			if part == o.String() {
				return frame.Int(int64(i + 1)), nil
			}
		}
		return frame.Int(0), nil
	})
	register("luhn_check", "string", frame.KindBool, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		return frame.Bool(luhn(o.String())), nil
	})

	// ---- bitwise and base conversion ---------------------------------------
	intUnary("bit_count", "math", func(v frame.Value) int64 {
		x, _ := v.AsFloat()
		return int64(bits.OnesCount64(uint64(int64(x)))) // #nosec G115 -- bit_count counts the set bits of the long's two's-complement pattern, as Spark does
	})
	getBit := func(o frame.Value, args []resolved) (frame.Value, error) {
		x, ok := o.AsFloat()
		if !ok || len(args) == 0 {
			return frame.NullOf(frame.KindInt), nil
		}
		pos, _ := args[0].asInt()
		if pos < 0 || pos > 63 {
			return frame.Value{}, fmt.Errorf("INVALID_PARAMETER_VALUE.BIT_POSITION_RANGE: the value of parameter `pos` in `bit_get` is invalid: expects an integer value in [0, 64), but got %d", pos)
		}
		return frame.Int(int64((uint64(int64(x)) >> uint(pos)) & 1)), nil // #nosec G115 -- uint64(int64(x)) is x's two's-complement bit pattern, which bit_get reads; pos is in [0, 63], checked above
	}
	register("bit_get", "math", frame.KindInt, false, getBit)
	register("getbit", "math", frame.KindInt, false, getBit)
	register("crc32", "hash", frame.KindInt, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		return frame.Int(int64(crc32.ChecksumIEEE([]byte(o.String())))), nil
	})
}

// sideCut implements left/right. A negative or zero count yields the empty
// string rather than an error.
func sideCut(o frame.Value, args []resolved, fromLeft bool) (frame.Value, error) {
	if len(args) == 0 {
		return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: needs a length")
	}
	n, _ := args[0].asInt()
	r := []rune(o.String())
	if n <= 0 {
		return frame.Str(""), nil
	}
	if n > len(r) {
		n = len(r)
	}
	if fromLeft {
		return frame.Str(string(r[:n])), nil
	}
	return frame.Str(string(r[len(r)-n:])), nil
}

func levenshtein(a, b string) int {
	ra, rb := []rune(a), []rune(b)
	prev := make([]int, len(rb)+1)
	cur := make([]int, len(rb)+1)
	for j := range prev {
		prev[j] = j
	}
	for i := 1; i <= len(ra); i++ {
		cur[0] = i
		for j := 1; j <= len(rb); j++ {
			cost := 1
			if ra[i-1] == rb[j-1] {
				cost = 0
			}
			cur[j] = min3(cur[j-1]+1, prev[j]+1, prev[j-1]+cost)
		}
		prev, cur = cur, prev
	}
	return prev[len(rb)]
}

func min3(a, b, c int) int {
	if b < a {
		a = b
	}
	if c < a {
		a = c
	}
	return a
}

// soundex is the classic Russell algorithm Spark implements.
func soundex(s string) string {
	codes := map[rune]byte{
		'b': '1', 'f': '1', 'p': '1', 'v': '1',
		'c': '2', 'g': '2', 'j': '2', 'k': '2', 'q': '2', 's': '2', 'x': '2', 'z': '2',
		'd': '3', 't': '3', 'l': '4', 'm': '5', 'n': '5', 'r': '6',
	}
	up := strings.ToLower(strings.TrimSpace(s))
	if up == "" {
		return ""
	}
	r := []rune(up)
	out := []byte{byte(strings.ToUpper(string(r[0]))[0])}
	last := codes[r[0]]
	for _, c := range r[1:] {
		code, ok := codes[c]
		if !ok {
			// Vowels and h/w reset the previous code so a repeat is kept.
			if c != 'h' && c != 'w' {
				last = 0
			}
			continue
		}
		if code != last {
			out = append(out, code)
			if len(out) == 4 {
				break
			}
		}
		last = code
	}
	for len(out) < 4 {
		out = append(out, '0')
	}
	return string(out)
}

func withThousands(s string) string {
	neg := strings.HasPrefix(s, "-")
	s = strings.TrimPrefix(s, "-")
	intPart, frac := s, ""
	if i := strings.IndexByte(s, '.'); i >= 0 {
		intPart, frac = s[:i], s[i:]
	}
	var b strings.Builder
	for i, c := range intPart {
		if i > 0 && (len(intPart)-i)%3 == 0 {
			b.WriteByte(',')
		}
		b.WriteRune(c)
	}
	out := b.String() + frac
	if neg {
		out = "-" + out
	}
	return out
}

func luhn(s string) bool {
	sum, alt := 0, false
	for i := len(s) - 1; i >= 0; i-- {
		c := s[i]
		if c < '0' || c > '9' {
			return false
		}
		d := int(c - '0')
		if alt {
			d *= 2
			if d > 9 {
				d -= 9
			}
		}
		sum += d
		alt = !alt
	}
	return len(s) > 0 && sum%10 == 0
}
