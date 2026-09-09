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
	"crypto/md5"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/hex"
	"fmt"
	"math"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/xogtatech/snook-etl/internal/decimal"
	"github.com/xogtatech/snook-etl/internal/frame"
)

// patternCache holds compiled regexes keyed by the literal pattern. The
// transform runs per row, and recompiling a pattern a million times costs more
// than the replacements do; patterns come from documents, so the set is small.
var (
	patternCacheMu sync.RWMutex
	patternCache   = map[string]*regexp.Regexp{}
)

// compilePattern compiles once, then reuses.
func compilePattern(p string) (*regexp.Regexp, error) {
	patternCacheMu.RLock()
	re, ok := patternCache[p]
	patternCacheMu.RUnlock()
	if ok {
		return re, nil
	}
	re, err := regexp.Compile(p)
	if err != nil {
		// A bad pattern is a document error, not a row error.
		return nil, fmt.Errorf("INVALID_PATTERN: %q: %v", p, err)
	}
	patternCacheMu.Lock()
	patternCache[p] = re
	patternCacheMu.Unlock()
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
}

// resolved is an argument after the owning row has been supplied.
type resolved struct {
	val frame.Value
	raw any // the literal, for functions that want a Go-native argument
	lit bool
}

// value is the argument as a typed frame value, so a function that returns one
// of its arguments can return it whole rather than as a float. A literal that
// arrived as a Go native is converted; anything else already is one.
func (r resolved) value() frame.Value {
	if !r.lit {
		return r.val
	}
	switch t := r.raw.(type) {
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
	if r.lit {
		return fmt.Sprint(r.raw)
	}
	return r.val.String()
}

func (r resolved) asFloat() (float64, bool) {
	if r.lit {
		switch v := r.raw.(type) {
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

func (r resolved) asInt() (int, bool) {
	f, ok := r.asFloat()
	return int(f), ok
}

// isNull covers both shapes a null can arrive in: an unset column value, and a
// literal NULL written into the document. Missing the literal case made
// equal_null(NULL, NULL) answer false where Spark answers true.
func (r resolved) isNull() bool {
	if r.lit {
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
	switch v := r.raw.(type) {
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
}

var registry = map[string]entry{}

func register(name, group string, kind frame.Kind, nullSafe bool, fn Fn) {
	registry[name] = entry{fn: fn, kind: kind, nullSafe: nullSafe, group: group}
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

// Known reports whether fn is runnable at all: a registered scalar function
// or a window function. The per-row Apply rejects window functions — they
// need ComputeWindow and a whole partition — so callers that evaluate row by
// row must consult WindowKnown before choosing how to run.
func Known(name string) bool {
	_, ok := registry[name]
	return ok || WindowKnown(name)
}

// Apply evaluates a call against one row.
func Apply(call Call, owner frame.Value, row []frame.Value, index map[string]int) (frame.Value, error) {
	e, ok := registry[call.Fn]
	if !ok {
		return frame.Value{}, fmt.Errorf("TRANSFORM_NOT_FOUND: %q is not a curated function", call.Fn)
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
			args[i] = resolved{val: row[j]}
		default:
			args[i] = resolved{raw: a.Value, lit: true}
		}
	}

	// Rule 1: null in, null out — except for the functions built to inspect it.
	if owner.Null && !e.nullSafe {
		return frame.NullOf(e.kind), nil
	}
	return e.fn(owner, args)
}

func init() {
	// ---- string ----------------------------------------------------------
	register("upper", "string", frame.KindString, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		return frame.Str(strings.ToUpper(o.String())), nil
	})
	register("lower", "string", frame.KindString, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		return frame.Str(strings.ToLower(o.String())), nil
	})
	register("trim", "string", frame.KindString, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		return frame.Str(strings.TrimSpace(o.String())), nil
	})
	register("length", "string", frame.KindInt, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		// Character length, not bytes: `Éve Ådams` is 9 characters.
		return frame.Int(int64(len([]rune(o.String())))), nil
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
	register("substring", "string", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 2 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: substring needs a start and a length")
		}
		start, ok1 := args[0].asInt()
		length, ok2 := args[1].asInt()
		if !ok1 || !ok2 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_TYPE: substring needs integer arguments")
		}
		r := []rune(o.String())
		// SQL substring is 1-based, and a negative start counts from the end
		// of the string the way SQL and Spark do: substring('abcdef', -2, 2)
		// is "ef", not a clamped "ab".
		if start < 0 {
			start = len(r) + start + 1
		}
		if start < 1 {
			start = 1
		}
		if start > len(r) {
			return frame.Str(""), nil
		}
		end := start - 1 + length
		if end > len(r) {
			end = len(r)
		}
		return frame.Str(string(r[start-1 : end])), nil
	})
	register("replace", "string", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 1 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: replace needs a search string")
		}
		// The replacement is optional: `replace(email, '@example.com')` removes
		// the match, matching SQL's two-argument form where the replacement
		// defaults to the empty string.
		replacement := ""
		if len(args) > 1 {
			replacement = args[1].asString()
		}
		return frame.Str(strings.ReplaceAll(o.String(), args[0].asString(), replacement)), nil
	})
	register("initcap", "string", frame.KindString, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		// Title-case each whitespace-separated word, lowercasing the remainder,
		// which is what SQL initcap does — "ADA lovelace" becomes "Ada Lovelace".
		words := strings.Fields(strings.ToLower(o.String()))
		for i, w := range words {
			r := []rune(w)
			r[0] = []rune(strings.ToUpper(string(r[0])))[0]
			words[i] = string(r)
		}
		return frame.Str(strings.Join(words, " ")), nil
	})
	register("ltrim", "string", frame.KindString, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		return frame.Str(strings.TrimLeft(o.String(), " \t\n\r")), nil
	})
	register("rtrim", "string", frame.KindString, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		return frame.Str(strings.TrimRight(o.String(), " \t\n\r")), nil
	})
	register("lpad", "string", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		return pad(o, args, true)
	})
	register("rpad", "string", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		return pad(o, args, false)
	})
	register("regexp_replace", "string", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 2 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: regexp_replace needs a pattern and a replacement")
		}
		re, err := compilePattern(args[0].asString())
		if err != nil {
			return frame.Value{}, err
		}
		// Go spells a capture reference $1 where SQL engines accept $1 too, so
		// the common patterns port unchanged.
		return frame.Str(re.ReplaceAllString(o.String(), args[1].asString())), nil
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
		if o.String() == args[0].asString() {
			return frame.NullOf(o.Kind), nil
		}
		return o, nil
	})
	register("greatest", "conditional", frame.KindFloat, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		// Spark returns NULL if any argument is null; skipping the null and
		// answering with a number would quietly disagree about whether the
		// comparison happened at all.
		if o.Null {
			return frame.NullOf(o.Kind), nil
		}
		// The answer is one of the inputs, so it keeps that input's kind
		// rather than becoming a double. Comparison still goes through a
		// float: ordering two exact numbers by their approximate images is
		// safe where choosing between them is not, because the comparison is
		// discarded and the value is returned whole.
		best, ok := o.AsApproximate()
		if !ok {
			return frame.NullOf(frame.KindFloat), nil
		}
		chosen := o
		kinds := []frame.Value{o}
		for _, a := range args {
			if a.isNull() {
				return frame.NullOf(o.Kind), nil
			}
			f, ok := a.asFloat()
			if !ok {
				return frame.NullOf(frame.KindFloat), nil
			}
			kinds = append(kinds, a.value())
			if f > best {
				best, chosen = f, a.value()
			}
		}
		// One approximate input makes the whole answer approximate, which is
		// the ordinary numeric tower and worth surfacing rather than hiding.
		if widestExact(kinds...) == frame.KindFloat {
			return frame.Float(best), nil
		}

		return chosen, nil
	})
	register("least", "conditional", frame.KindFloat, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		// Spark returns NULL if any argument is null; skipping the null and
		// answering with a number would quietly disagree about whether the
		// comparison happened at all.
		if o.Null {
			return frame.NullOf(o.Kind), nil
		}
		// The answer is one of the inputs, so it keeps that input's kind
		// rather than becoming a double. Comparison still goes through a
		// float: ordering two exact numbers by their approximate images is
		// safe where choosing between them is not, because the comparison is
		// discarded and the value is returned whole.
		best, ok := o.AsApproximate()
		if !ok {
			return frame.NullOf(frame.KindFloat), nil
		}
		chosen := o
		kinds := []frame.Value{o}
		for _, a := range args {
			if a.isNull() {
				return frame.NullOf(o.Kind), nil
			}
			f, ok := a.asFloat()
			if !ok {
				return frame.NullOf(frame.KindFloat), nil
			}
			kinds = append(kinds, a.value())
			if f < best {
				best, chosen = f, a.value()
			}
		}
		// One approximate input makes the whole answer approximate, which is
		// the ordinary numeric tower and worth surfacing rather than hiding.
		if widestExact(kinds...) == frame.KindFloat {
			return frame.Float(best), nil
		}

		return chosen, nil
	})

	// ---- math ------------------------------------------------------------
	exactUnary("abs", "math", func(i int64) int64 {
		if i < 0 {
			return -i
		}
		return i
	}, math.Abs)
	roundTo("round", decimal.HalfUp)
	register("ceil", "math", frame.KindInt, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		f, ok := o.AsApproximate()
		if !ok {
			return frame.NullOf(frame.KindInt), nil
		}
		return frame.Int(int64(math.Ceil(f))), nil
	})
	register("floor", "math", frame.KindInt, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		f, ok := o.AsApproximate()
		if !ok {
			return frame.NullOf(frame.KindInt), nil
		}
		return frame.Int(int64(math.Floor(f))), nil
	})
	register("sqrt", "math", frame.KindFloat, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		f, ok := o.AsFloat()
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
		sum := md5.Sum([]byte(o.String()))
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
			sum := sha256.Sum224([]byte(o.String()))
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
		t, ok := asTime(o)
		if !ok {
			return frame.NullOf(frame.KindInt), nil
		}
		return frame.Int(int64(t.UTC().Year())), nil
	})
	register("month", "datetime", frame.KindInt, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		t, ok := asTime(o)
		if !ok {
			return frame.NullOf(frame.KindInt), nil
		}
		return frame.Int(int64(t.UTC().Month())), nil
	})
	register("dayofmonth", "datetime", frame.KindInt, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		t, ok := asTime(o)
		if !ok {
			return frame.NullOf(frame.KindInt), nil
		}
		return frame.Int(int64(t.UTC().Day())), nil
	})
	register("last_day", "datetime", frame.KindDate, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		t, ok := asTime(o)
		if !ok {
			return frame.NullOf(frame.KindDate), nil
		}
		u := t.UTC()
		first := time.Date(u.Year(), u.Month(), 1, 0, 0, 0, 0, time.UTC)
		return frame.Date(first.AddDate(0, 1, -1)), nil
	})
	register("date_add", "datetime", frame.KindDate, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		return shiftDays(o, args, 1)
	})
	register("date_sub", "datetime", frame.KindDate, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		return shiftDays(o, args, -1)
	})
	register("datediff", "datetime", frame.KindInt, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) == 0 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: datediff needs a second date")
		}
		a, ok := asTime(o)
		if !ok {
			return frame.NullOf(frame.KindInt), nil
		}
		if args[0].isNull() {
			return frame.NullOf(frame.KindInt), nil
		}
		var b time.Time
		if args[0].lit {
			p, err := parseTime(args[0].asString())
			if err != nil {
				return frame.Value{}, err
			}
			b = p
		} else {
			t, ok := asTime(args[0].val)
			if !ok {
				return frame.NullOf(frame.KindInt), nil
			}
			b = t
		}
		days := int64(a.UTC().Truncate(24*time.Hour).Sub(b.UTC().Truncate(24*time.Hour)).Hours() / 24)
		return frame.Int(days), nil
	})
	register("date_format", "datetime", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		t, ok := asTime(o)
		if !ok {
			return frame.NullOf(frame.KindString), nil
		}
		layout := "2006-01-02"
		if len(args) > 0 {
			layout = sqlLayout(args[0].asString())
		}
		return frame.Str(t.UTC().Format(layout)), nil
	})
	register("trunc", "datetime", frame.KindDate, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		t, ok := asTime(o)
		if !ok {
			return frame.NullOf(frame.KindDate), nil
		}
		unit := "month"
		if len(args) > 0 {
			unit = strings.ToLower(args[0].asString())
		}
		u := t.UTC()
		switch unit {
		case "year", "yyyy", "yy":
			return frame.Date(time.Date(u.Year(), 1, 1, 0, 0, 0, 0, time.UTC)), nil
		default:
			return frame.Date(time.Date(u.Year(), u.Month(), 1, 0, 0, 0, 0, time.UTC)), nil
		}
	})
	register("to_date", "datetime", frame.KindDate, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		t, err := parseTime(o.String())
		if err != nil {
			return frame.NullOf(frame.KindDate), nil
		}
		u := t.UTC()
		return frame.Date(time.Date(u.Year(), u.Month(), u.Day(), 0, 0, 0, 0, time.UTC)), nil
	})
	register("to_timestamp", "datetime", frame.KindTimestamp, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		t, err := parseTime(o.String())
		if err != nil {
			return frame.NullOf(frame.KindTimestamp), nil
		}
		return frame.Time(t.UTC()), nil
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
	if len(args) > 1 && args[1].asString() != "" {
		fill = args[1].asString()
	}
	r := []rune(o.String())
	if width <= 0 {
		// SQL pads to a non-negative width; a zero or negative one truncates
		// to nothing rather than slicing with a negative bound.
		return frame.Str(""), nil
	}
	if len(r) >= width {
		return frame.Str(string(r[:width])), nil
	}
	padding := []rune(strings.Repeat(fill, (width-len(r))/len([]rune(fill))+1))[:width-len(r)]
	if left {
		return frame.Str(string(padding) + string(r)), nil
	}
	return frame.Str(string(r) + string(padding)), nil
}

func shiftDays(o frame.Value, args []resolved, sign int) (frame.Value, error) {
	t, ok := asTime(o)
	if !ok {
		return frame.NullOf(frame.KindDate), nil
	}
	if len(args) == 0 {
		return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: needs a number of days")
	}
	n, ok := args[0].asInt()
	if !ok {
		return frame.Value{}, fmt.Errorf("ARGUMENT_TYPE: needs an integer number of days")
	}
	return frame.Date(t.UTC().AddDate(0, 0, sign*n)), nil
}

func asTime(v frame.Value) (time.Time, bool) {
	if v.Null {
		return time.Time{}, false
	}
	switch v.Kind {
	case frame.KindDate, frame.KindTimestamp:
		return v.T, true
	case frame.KindString:
		t, err := parseTime(v.S)
		return t, err == nil
	}
	return time.Time{}, false
}

func parseTime(s string) (time.Time, error) {
	s = strings.TrimSpace(s)
	for _, layout := range []string{
		time.RFC3339Nano, time.RFC3339,
		"2006-01-02 15:04:05-07", "2006-01-02 15:04:05",
		"2006-01-02T15:04:05", "2006-01-02",
	} {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UTC(), nil
		}
	}
	return time.Time{}, fmt.Errorf("UNPARSEABLE_DATE: %q", s)
}

// sqlLayout converts the common SQL date-format tokens to a Go layout. Only the
// tokens the curated set advertises are supported; anything else passes through.
func sqlLayout(pattern string) string {
	r := strings.NewReplacer(
		"yyyy", "2006", "yy", "06",
		"MM", "01", "dd", "02",
		"HH", "15", "mm", "04", "ss", "05",
	)
	return r.Replace(pattern)
}
