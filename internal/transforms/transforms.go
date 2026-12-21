// Package transforms implements the curated function set a column may declare.
//
// Three rules hold for every function here, and they are the ones a plausible
// implementation gets wrong:
//
//  1. Null propagates. `upper` of a null email is null, not the string "NONE"
//     and not the empty string. Only the functions whose entire purpose is to
//     observe a null — coalesce, and the conditionals — look inside one.
//  2. The owning column is the implicit first argument. `substring` declared on
//     `email` with args 1, 3 means substring(email, 1, 3). Declared arguments
//     follow it, they do not replace it.
//  3. Arguments are tagged, never raw SQL. A literal carries a value; a column
//     argument names another column, which is resolved against the frame and
//     validated even when it is not itself projected.
package transforms

import (
	"crypto/md5" // #nosec G501 -- implements Spark SQL's md5() function, not used for security
	"crypto/sha256"
	"crypto/sha512"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/xogtatech/artio-etl/internal/decimal"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// patternCache holds compiled regexes keyed by the literal pattern. The
// transform runs per row, and recompiling a pattern a million times costs more
// than the replacements do. Patterns from documents are few, but a pattern
// read from a column is one key per distinct value, so the cache is bounded.
const patternCacheMax = 1024

var patternCache = newBoundedCache[*regexp.Regexp](patternCacheMax)

// compilePattern compiles once, then reuses.
func compilePattern(p string) (*regexp.Regexp, error) {
	if re, ok := patternCache.get(p); ok {
		return re, nil
	}
	re, err := regexp.Compile(p)
	if err != nil {
		// A bad pattern is a document error, not a row error.
		return nil, fmt.Errorf("INVALID_PATTERN: %q: %v", p, err)
	}
	patternCache.put(p, re)
	return re, nil
}

// ArgKind distinguishes a literal from a reference to another column.
type ArgKind string

const (
	ArgLiteral ArgKind = "literal"
	ArgColumn  ArgKind = "column"
)

// Arg is one declared argument.
type Arg struct {
	Kind  ArgKind
	Value any
}

// Call is a transform applied to an owning column.
type Call struct {
	Fn   string
	Args []Arg
	// OwnerName is the name of the column the call is declared on. Optional:
	// only struct and arrays_zip read it, because Spark names their fields
	// after a bare column reference. Empty means the owner is not known to be
	// a column, and those fields get Spark's positional names.
	OwnerName string
}

// resolved is an argument after the owning row has been supplied.
type resolved struct {
	val frame.Value
	raw any // the literal, for functions that want a Go-native argument
	lit bool
	// name is the column an argument was read from, for the functions that
	// name a field after it. Empty for a literal.
	name string
	// The conversions of a literal are the same for every row, so a column
	// evaluation computes them once (see literalResolved) instead of running
	// fmt.Sprint and Sscanf per cell.
	prepared bool
	s        string
	f        float64
	fOK      bool
	v        frame.Value
}

// literalResolved is a literal argument with its conversions done.
func literalResolved(raw any) resolved {
	r := resolved{raw: raw, lit: true}
	r.s = r.asString()
	r.f, r.fOK = r.asFloat()
	r.v = r.asValue()
	r.prepared = true
	return r
}

// value is the argument as a typed frame value, so a function that returns one
// of its arguments can return it whole rather than as a float. A literal that
// arrived as a Go native is converted; anything else already is one.
func (r resolved) value() frame.Value {
	if !r.lit {
		return r.val
	}
	switch t := r.raw.(type) {
	case frame.Value:
		return t
	case int64:
		return frame.Int(t)
	case int:
		return frame.Int(int64(t))
	case float64:
		return frame.Float(t)
	case string:
		return frame.Str(t)
	case bool:
		return frame.Bool(t)
	}

	return r.val
}

func (r resolved) asString() string {
	if r.prepared {
		return r.s
	}
	if r.lit {
		if v, ok := r.raw.(frame.Value); ok {
			return v.String()
		}
		return fmt.Sprint(r.raw)
	}
	return r.val.String()
}

func (r resolved) asFloat() (float64, bool) {
	if r.prepared {
		return r.f, r.fOK
	}
	if r.lit {
		switch v := r.raw.(type) {
		case frame.Value:
			return v.AsApproximate()
		case float64:
			return v, true
		case int:
			return float64(v), true
		case int64:
			return float64(v), true
		case string:
			var f float64
			if _, err := fmt.Sscanf(v, "%g", &f); err == nil {
				return f, true
			}
		}
		return 0, false
	}
	return r.val.AsFloat()
}

// asInt reads an integer argument. An integer, an integral decimal or a
// string of digits converts exactly; going through float64 rounded anything
// above 2^53 (9007199254740993 read as ...992). A float, or a string that is
// not plain digits, keeps the old reading: parsed as a double and truncated
// toward zero. A value outside the int range, NaN or a non-number is not an
// integer.
func (r resolved) asInt() (int, bool) {
	if r.lit {
		switch v := r.raw.(type) {
		case int:
			return v, true
		case int64:
			return int(v), true
		case int32:
			return int(v), true
		case int16:
			return int(v), true
		case int8:
			return int(v), true
		case uint:
			return uintToInt(uint64(v))
		case uint64:
			return uintToInt(v)
		case uint32:
			return int(v), true
		case uint16:
			return int(v), true
		case uint8:
			return int(v), true
		case json.Number:
			if n, err := strconv.ParseInt(string(v), 10, 64); err == nil {
				return int(n), true
			}
		case string:
			if n, err := strconv.ParseInt(v, 10, 64); err == nil {
				return int(n), true
			}
		case frame.Value:
			if n, ok, done := valueAsInt(v); done {
				return n, ok
			}
		}
	} else if n, ok, done := valueAsInt(r.val); done {
		return n, ok
	}
	f, ok := r.asFloat()
	return floatToInt(f, ok)
}

// valueAsInt is the exact integer reading of a frame value; done is false when
// the value has none and the caller should fall back to the float reading.
func valueAsInt(v frame.Value) (n int, ok, done bool) {
	if v.Null {
		return 0, false, true
	}
	switch v.Kind {
	case frame.KindInt:
		return int(v.I), true, true
	case frame.KindDecimal:
		// Truncated toward zero, as a double was: 2.50 reads as 2.
		if v.Wide() {
			q, _ := decimal.QuoRem128(v.Unscaled(), decimal.Pow10(max(v.Scale, 0)))
			if !q.IsInt64() || v.Scale < 0 {
				return 0, false, true
			}
			return int(q.Int64()), true, true
		}
		i := v.I
		if v.Scale >= 0 {
			for s := int32(0); s < v.Scale && i != 0; s++ {
				i /= 10
			}
			return int(i), true, true
		}
		for s := v.Scale; s < 0; s++ {
			if i > math.MaxInt64/10 || i < math.MinInt64/10 {
				return 0, false, true
			}
			i *= 10
		}
		return int(i), true, true
	case frame.KindString:
		if n, err := strconv.ParseInt(v.S, 10, 64); err == nil {
			return int(n), true, true
		}
	}
	return 0, false, false
}

func uintToInt(u uint64) (int, bool) {
	if u > math.MaxInt64 {
		return 0, false
	}
	return int(u), true
}

// floatToInt truncates toward zero, refusing what int cannot hold.
func floatToInt(f float64, ok bool) (int, bool) {
	if !ok || math.IsNaN(f) || f >= 0x1p63 || f < -0x1p63 {
		return 0, false
	}
	return int(f), true
}

// isNull covers both shapes a null can arrive in: an unset column value, and a
// literal NULL written into the document. Missing the literal case made
// equal_null(NULL, NULL) answer false where Spark answers true.
func (r resolved) isNull() bool {
	if r.lit {
		if v, ok := r.raw.(frame.Value); ok {
			return v.Null
		}
		return r.raw == nil
	}
	return r.val.Null
}

// asValue renders an argument as a frame value carrying its own kind.
//
// Wrapping literals as strings made nvl(int_col, 0) produce the *string* "0"
// under whatever field declared it — right-looking output that every downstream
// comparison then reads wrong. A literal is what the document said it is.
// Callers handle a literal NULL themselves, since only they know the kind to
// make the null carry.
func (r resolved) asValue() frame.Value {
	if !r.lit {
		return r.val
	}
	if r.prepared {
		return r.v
	}
	switch v := r.raw.(type) {
	case nil:
		return frame.NullOf(frame.KindString)
	case frame.Value:
		return v
	case bool:
		return frame.Bool(v)
	case int:
		return frame.Int(int64(v))
	case int64:
		return frame.Int(v)
	case float64:
		return frame.Float(v)
	default:
		return frame.Str(r.asString())
	}
}

// LiteralValue is a declared literal argument as the value a function sees:
// asValue for a literal, for the window package, which builds its calls
// outside this one.
func LiteralValue(raw any) frame.Value {
	return resolved{raw: raw, lit: true}.asValue()
}

// Fn is the signature every curated function implements. `owner` is the value of
// the column the transform is declared on.
type Fn func(owner frame.Value, args []resolved) (frame.Value, error)

// Registry maps a function name to its implementation and result type.
type entry struct {
	fn   Fn
	kind frame.Kind
	// nullSafe marks the functions that look inside a null rather than
	// propagating it.
	nullSafe bool
	group    string
	// named, when set, is called instead of fn with the column names of the
	// owner and of each argument ("" where an operand is not a bare column).
	named func(owner frame.Value, args []resolved, names []string) (frame.Value, error)
}

var registry = map[string]entry{}

// registerNamed registers a function that names fields after the columns its
// operands came from.
func registerNamed(name, group string, kind frame.Kind, nullSafe bool,
	fn func(owner frame.Value, args []resolved, names []string) (frame.Value, error)) {
	claim(name)
	registry[name] = entry{kind: kind, nullSafe: nullSafe, group: group, named: fn,
		fn: func(o frame.Value, a []resolved) (frame.Value, error) { return fn(o, a, make([]string, 1+len(a))) }}
}

// register adds a function under a name that must not already be taken. A
// second registration used to replace the first silently, so the winner was
// whichever file's init ran last; a name meant to share an implementation is
// declared with alias() in zz_aliases.go, and resolved there.
func register(name, group string, kind frame.Kind, nullSafe bool, fn Fn) {
	claim(name)
	registry[name] = entry{fn: fn, kind: kind, nullSafe: nullSafe, group: group}
}

func claim(name string) {
	if _, dup := registry[name]; dup {
		panic("transforms: function " + name + " registered twice")
	}
}

// Names lists the registered functions.
func Names() []string {
	out := make([]string, 0, len(registry))
	for k := range registry {
		out = append(out, k)
	}
	return out
}

// ResultKind is the type a function produces.
func ResultKind(name string) (frame.Kind, bool) {
	e, ok := registry[name]
	if !ok {
		return frame.KindString, false
	}
	return e.kind, true
}

// KindFor resolves a declared column's output kind, covering both registries:
// scalar functions by their own result kind, window functions relative to the
// column they run on (the navigational three carry the input's kind through).
//
// args are the call's declared arguments, and matter for exactly one function:
// a cast's result type is its argument rather than its name, so cast and
// try_cast are resolved through the target table. Variadic so every other
// caller reads unchanged.
func KindFor(fn string, input frame.Kind, args ...Arg) (frame.Kind, bool) {
	// array_aggregate answers whatever its named function answers, the same
	// way a cast answers its named type: the result kind is in the argument.
	if fn == "array_aggregate" && len(args) > 0 && args[0].Kind == ArgLiteral {
		if name, ok := args[0].Value.(string); ok {
			if k, ok := ResultKind(name); ok {
				return k, true
			}
		}
	}
	if fn == "cast" || fn == "try_cast" {
		if len(args) > 0 && args[0].Kind == ArgLiteral {
			if name, ok := args[0].Value.(string); ok {
				if k, ok := CastTargetKind(strings.ToLower(strings.TrimSpace(name))); ok {
					return k, true
				}
			}
		}
	}
	if WindowKnown(fn) {
		return WindowResultKind(fn, input), true
	}
	// dateadd(unit, quantity, ts) and date_add(unit, quantity, ts) are Spark's
	// TimestampAdd and answer a timestamp; with two arguments they answer a date.
	if (fn == "dateadd" || fn == "date_add") && len(args) == 2 {
		return frame.KindTimestamp, true
	}
	// A function that answers in the kind it was given cannot be described by
	// the one static kind the registry holds. The registry says "double" for
	// all of these, which is right for a double input and wrong for the two
	// that matter: an integer column through abs() would be planned as
	// approximate, and a target declaring exact-numbers would refuse a
	// pipeline that is in fact exact — or, worse, accept the double the old
	// implementation actually produced.
	if PreservesInputKind(fn) {
		switch input {
		case frame.KindInt, frame.KindDecimal:
			return input, true
		}
	}

	return ResultKind(fn)
}

// refused are Spark functions this engine does not register, with the reason,
// so a document naming one is told why rather than only that the name is
// unknown.
var refused = map[string]string{}

// Refused reports why fn is refused when it is a Spark function this engine
// deliberately does not implement.
func Refused(name string) (string, bool) {
	why, ok := refused[name]
	return why, ok
}

// notFound is the error for a call to a function that is not registered.
func notFound(fn string) error {
	if why, ok := refused[fn]; ok {
		return fmt.Errorf("TRANSFORM_NOT_FOUND: %s is not supported: %s", fn, why)
	}
	return fmt.Errorf("TRANSFORM_NOT_FOUND: %q is not a curated function", fn)
}

// Known reports whether fn is runnable at all: a registered scalar function
// or a window function. The per-row Apply rejects window functions — they
// need window.Compute and a whole partition — so callers that evaluate row by
// row must consult WindowKnown before choosing how to run.
func Known(name string) bool {
	_, ok := registry[name]
	return ok || WindowKnown(name)
}

// nullIntolerantGroups are the families whose functions answer null when any
// argument is null. The array, map and struct families are left to decide for
// themselves, since a null element is often data there.
var nullIntolerantGroups = map[string]bool{
	"string": true, "math": true, "datetime": true, "conversion": true,
}

// nullTolerantFns are the functions inside those families that read a null
// argument as information instead of poisoning the answer: concat_ws skips
// it, format_string prints it, and the date and number formatters accept a
// null pattern only to refuse it later.
var nullTolerantFns = map[string]bool{
	"concat_ws": true, "format_string": true, "printf": true,
	"array_join": true,
	// sentences ignores its locale arguments, and Spark answers for a null
	// language or country exactly as for none.
	"sentences": true,
}

// Apply evaluates a call against one row.
func Apply(call Call, owner frame.Value, row []frame.Value, index map[string]int) (frame.Value, error) {
	e, ok := registry[call.Fn]
	if !ok {
		return frame.Value{}, notFound(call.Fn)
	}

	args := make([]resolved, len(call.Args))
	for i, a := range call.Args {
		switch a.Kind {
		case ArgColumn:
			name := fmt.Sprint(a.Value)
			j, ok := index[name]
			if !ok {
				// Validated even though it is not projected.
				return frame.Value{}, fmt.Errorf(
					"COLUMN_NOT_FOUND: argument %d of %s references unknown column %q",
					i, call.Fn, name)
			}
			args[i] = resolved{val: row[j], name: name}
		default:
			args[i] = resolved{raw: a.Value, lit: true}
		}
	}

	// Rule 1: null in, null out — except for the functions built to inspect it.
	if owner.Null && !e.nullSafe {
		return frame.NullOf(callKind(call, e)), nil
	}
	// Spark's default, which this engine follows for the scalar families: an
	// expression is null when any of its inputs is, unless it was written to
	// look at nulls. Without this every function had to remember to check its
	// own arguments, and most did not: replace('abc', NULL, 'y') answered
	// 'abc' here and NULL in Spark, and lpad, locate and the datetime
	// functions had the same hole.
	if !e.nullSafe && nullIntolerantGroups[e.group] && !nullTolerantFns[call.Fn] {
		for _, a := range args {
			if a.isNull() {
				return frame.NullOf(callKind(call, e)), nil
			}
		}
	}
	if e.named != nil {
		names := make([]string, 1+len(args))
		names[0] = call.OwnerName
		for i, a := range args {
			names[i+1] = a.name
		}
		return e.named(owner, args, names)
	}
	return e.fn(owner, args)
}

// callKind is the kind a call answers, which for dateadd and date_add depends
// on the argument count: a timestamp for the three-argument form.
func callKind(call Call, e entry) frame.Kind {
	if (call.Fn == "dateadd" || call.Fn == "date_add") && len(call.Args) == 2 {
		return frame.KindTimestamp
	}
	return e.kind
}

func init() {
	register("length", "string", frame.KindInt, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		// Character length, not bytes: `Éve Ådams` is 9 characters.
		return frame.Int(int64(utf8.RuneCountInString(o.String()))), nil
	})
	register("concat", "string", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		var b strings.Builder
		b.WriteString(o.String())
		for _, a := range args {
			if a.isNull() {
				// SQL concat with a null yields null.
				return frame.NullOf(frame.KindString), nil
			}
			b.WriteString(a.asString())
		}
		return frame.Str(b.String()), nil
	})

	// ---- conditional -----------------------------------------------------
	// coalesce and nullif exist to observe nulls, so they are null-safe.
	register("coalesce", "conditional", frame.KindString, true, func(o frame.Value, args []resolved) (frame.Value, error) {
		if !o.Null {
			return o, nil
		}
		for _, a := range args {
			if a.isNull() {
				continue
			}
			return a.asValue(), nil
		}
		return frame.NullOf(o.Kind), nil
	})
	register("nullif", "conditional", frame.KindString, true, func(o frame.Value, args []resolved) (frame.Value, error) {
		if o.Null || len(args) == 0 {
			return o, nil
		}
		equal := o.String() == args[0].asString()
		if eq, ok := exactEqual(o, args[0].asValue()); ok {
			equal = eq
		}
		if equal {
			null := frame.NullOf(o.Kind)
			null.Scale, null.Prec = o.Scale, o.Prec
			return null, nil
		}
		return o, nil
	})

	// ---- math ------------------------------------------------------------
	exactUnary("abs", "math", func(i int64) int64 {
		if i < 0 {
			return -i
		}
		return i
	}, math.Abs)
	roundTo("round", decimal.HalfUp)
	register("sqrt", "math", frame.KindFloat, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		f, ok := o.AsApproximate()
		if !ok {
			return frame.NullOf(frame.KindFloat), nil
		}
		// Spark returns NaN for the square root of a negative, not null —
		// verified against Spark 4.2, and worth stating because the log family
		// three lines away returns null for the same kind of domain error.
		// math.Sqrt already yields NaN here, so nothing special is needed.
		return frame.Float(math.Sqrt(f)), nil
	})

	// ---- hash ------------------------------------------------------------
	register("md5", "hash", frame.KindString, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		sum := md5.Sum([]byte(o.String())) // #nosec G401 -- implements Spark SQL's md5()/sha1() functions, not used for security // nosemgrep: go.lang.security.audit.crypto.use_of_weak_crypto.use-of-md5 -- implements Spark SQL's md5() function, not used for security
		return frame.Str(hex.EncodeToString(sum[:])), nil
	})
	// Spark's sha2(expr, numBits) requires the bit length; 0 and 256 both mean
	// SHA-256. Accepting one argument here would take a document Spark rejects.
	register("sha2", "hash", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		bits := 256
		if len(args) > 0 {
			if b, ok := args[0].asInt(); ok && b != 0 {
				bits = b
			}
		}
		switch bits {
		case 224:
			sum := sha256.Sum224([]byte(o.String())) // nosemgrep: go.lang.security.audit.crypto.sha224-hash.sha224-hash -- implements Spark SQL's sha2(x, 224) function, not used for security
			return frame.Str(hex.EncodeToString(sum[:])), nil
		case 256:
			sum := sha256.Sum256([]byte(o.String()))
			return frame.Str(hex.EncodeToString(sum[:])), nil
		case 384:
			sum := sha512.Sum384([]byte(o.String()))
			return frame.Str(hex.EncodeToString(sum[:])), nil
		case 512:
			sum := sha512.Sum512([]byte(o.String()))
			return frame.Str(hex.EncodeToString(sum[:])), nil
		}
		return frame.NullOf(frame.KindString), nil
	})

	// ---- datetime --------------------------------------------------------
	// Every datetime function works in UTC. The engine pins the session so a
	// run gives the same instants anywhere; doing otherwise here would make a
	// result depend on the machine's zone.
	register("year", "datetime", frame.KindInt, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		t, err := timeArg(o)
		if err != nil {
			return frame.Value{}, err
		}
		return frame.Int(int64(t.UTC().Year())), nil
	})
	register("month", "datetime", frame.KindInt, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		t, err := timeArg(o)
		if err != nil {
			return frame.Value{}, err
		}
		return frame.Int(int64(t.UTC().Month())), nil
	})
	register("dayofmonth", "datetime", frame.KindInt, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		t, err := timeArg(o)
		if err != nil {
			return frame.Value{}, err
		}
		return frame.Int(int64(t.UTC().Day())), nil
	})
}

// pad implements lpad/rpad: pad to a width with a fill string, truncating when
// the value is already longer than the target width, as SQL does.
func pad(o frame.Value, args []resolved, left bool) (frame.Value, error) {
	if len(args) < 1 {
		return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: pad needs a width")
	}
	width, ok := args[0].asInt()
	if !ok {
		return frame.Value{}, fmt.Errorf("ARGUMENT_TYPE: pad needs an integer width")
	}
	fill := " "
	if len(args) > 1 {
		fill = args[1].asString()
	}
	r := []rune(o.String())
	if fill == "" && width > len(r) {
		// Nothing to pad with: Spark answers the string as it is.
		return o, nil
	}
	if width <= 0 {
		// SQL pads to a non-negative width; a zero or negative one truncates
		// to nothing rather than slicing with a negative bound.
		return frame.Str(""), nil
	}
	if len(r) >= width {
		return frame.Str(string(r[:width])), nil
	}
	fn := "rpad"
	if left {
		fn = "lpad"
	}
	if err := checkGrowth(fn, int64(width), padUnit(fill)); err != nil {
		return frame.Value{}, err
	}
	padding := []rune(strings.Repeat(fill, (width-len(r))/len([]rune(fill))+1))[:width-len(r)]
	if left {
		return frame.Str(string(padding) + string(r)), nil
	}
	return frame.Str(string(r) + string(padding)), nil
}
