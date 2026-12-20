// Command conformance evaluates a list of transform cases and prints the
// result of each, so the same cases can be run through Spark and diffed.
//
// This exists because the function semantics are not guessable. Spark returns
// NaN for sqrt(-1) and null for ln(0); locate and instr take their arguments in
// opposite orders; a negative length is an empty string in one function and an
// error in another. The only way to port 400 functions safely is to make
// "does it match Spark?" a command rather than a code review.
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/xogtatech/artio-etl/internal/conform"
	"github.com/xogtatech/artio-etl/internal/decimal"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/transforms"
)

// Case is one function applied to one set of literal arguments. The owning
// column is `owner`, matching the contract's rule that a transform's first
// argument is the column it is declared on.
type Case struct {
	Fn    string `json:"fn"`
	Owner any    `json:"owner"`
	Args  []any  `json:"args,omitempty"`
	// SQL overrides how the Spark side spells the call, with {0} standing for
	// the owner and {1}, {2} for the declared arguments. It exists for the
	// functions whose Spark spelling is not f(owner, args...): date_trunc takes
	// its format first, timestampadd takes a bare unit keyword, extract and
	// CAST are syntax. The engine side still runs Fn on Owner and Args, so the
	// case compares this engine's call against Spark's own spelling of the
	// same question.
	SQL string `json:"sql,omitempty"`
	// OwnerName and ArgNames say that the owner, or an argument, is a bare
	// column reference with that name rather than a literal ("" in ArgNames is
	// a literal). Only struct and arrays_zip look at it; the Spark side is
	// spelled through SQL as a subquery that aliases the operand to the name.
	OwnerName string   `json:"ownerName,omitempty"`
	ArgNames  []string `json:"argNames,omitempty"`
}

// Outcome is what the engine produced, in a form a diff can compare.
type Outcome struct {
	Fn   string `json:"fn"`
	Expr string `json:"expr"`
	// Type is the result type, compared alongside the value.
	//
	// Comparing values alone passes a whole class of divergence: round() on a
	// decimal returns 123.5 in both engines, and in Spark that is a decimal
	// while here it was a double. The rendered answers match, so a value-only
	// diff is clean, and a money column has quietly become approximate — which
	// is the one thing the exact-numbers guarantee exists to prevent. A type
	// is part of an answer.
	Type   string `json:"type"`
	Value  string `json:"value"`
	IsNull bool   `json:"isNull"`
	Error  string `json:"error,omitempty"`
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: conformance <cases.json>")
		os.Exit(2)
	}
	raw, err := os.ReadFile(os.Args[1]) // #nosec G703 -- developer tool: the cases file named on its command line; only read
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	// UseNumber, so a case can carry an exact value. Decoded the ordinary way
	// every JSON number becomes a float64, and the cases that matter most to a
	// money engine are exactly the ones that cannot survive that: an int64
	// beyond 2^53 arrives already rounded, and 0.1 is not 0.1. A harness whose
	// inputs are approximate cannot demonstrate exact agreement about them.
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var cases []Case
	if err := dec.Decode(&cases); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	out := make([]Outcome, 0, len(cases))
	for _, c := range cases {
		o := Outcome{Fn: c.Fn, Expr: expr(c)}

		if !transforms.Known(c.Fn) {
			o.Error = "NOT_IMPLEMENTED"
			out = append(out, o)
			continue
		}

		call := transforms.Call{Fn: c.Fn, OwnerName: c.OwnerName}
		var row []frame.Value
		index := map[string]int{}
		for i, a := range c.Args {
			if i < len(c.ArgNames) && c.ArgNames[i] != "" {
				index[c.ArgNames[i]] = len(row)
				row = append(row, literalValue(a))
				call.Args = append(call.Args, transforms.Arg{Kind: transforms.ArgColumn, Value: c.ArgNames[i]})
				continue
			}
			call.Args = append(call.Args, transforms.Arg{Kind: transforms.ArgLiteral, Value: argLiteral(a)})
		}

		got, err := applySafely(call, literalValue(c.Owner), row, index)
		if err != nil {
			o.Error = err.Error()
		} else {
			o.IsNull = got.Null
			o.Type = conform.TypeName(got)
			o.Value = conform.Canonical(got)
		}
		out = append(out, o)
	}

	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", " ")
	_ = enc.Encode(out)
}

// literalValue turns a JSON literal into a typed frame value.
//
// A number with no fractional part is an integer, exactly, however many digits
// it has. A number with one is an exact decimal at the scale it was written
// with — 1.50 is decimal(_,2), which is what Spark's SQL parser also makes of
// that literal, so the two engines start from the same value rather than from
// two roundings of it. Only a number in exponent form is taken as approximate,
// because that is how a case says it means a double.
func literalValue(v any) frame.Value {
	switch t := v.(type) {
	case map[string]any:
		return operandValue(t)
	case nil:
		return frame.NullOf(frame.KindString)
	case bool:
		return frame.Bool(t)
	case json.Number:
		return numberValue(t)
	default:
		return frame.Str(fmt.Sprint(t))
	}
}

// argLiteral turns a decoded case argument back into the native Go value the
// transform layer expects. UseNumber gives every number as a json.Number, and
// a function handed that in place of an integer sees a string: `conv(x, 3, 2)`
// reached strconv.FormatInt with base zero and panicked.
//
// An integral argument stays exact as an int64. A fractional one becomes a
// float64, which is the one place this harness is still approximate on the way
// in — a decimal case puts its decimal in the owner column, which is the path
// that matters and the path that stays exact.
func argLiteral(v any) any {
	if m, ok := v.(map[string]any); ok {
		return operandValue(m)
	}
	n, ok := v.(json.Number)
	if !ok {
		return v
	}
	if !strings.ContainsAny(n.String(), ".eE") {
		if i, err := strconv.ParseInt(n.String(), 10, 64); err == nil {
			return i
		}
	}
	// A fractional literal reaches the function as the exact decimal Spark's
	// parser makes of it, not as a double: 0.5 is decimal(1,1) there, and a
	// case that handed this side 0.5 as an approximate would be comparing a
	// decimal answer against a double one for no reason but the harness.
	if scale, ok := decimalScale(n.String()); ok {
		if unscaled, err := decimal.ParseWide(n.String(), scale); err == nil {
			return frame.DecimalOf(unscaled, scale, decimal.PrecisionOf(unscaled, scale))
		}
	}
	f, err := n.Float64()
	if err != nil {
		return n.String()
	}

	return f
}

// numberValue reads a JSON number without going through a float unless the
// case asked for one.
func numberValue(n json.Number) frame.Value {
	text := n.String()
	if !strings.ContainsAny(text, ".eE") {
		if i, err := strconv.ParseInt(text, 10, 64); err == nil {
			return frame.Int(i)
		}
	}
	if scale, ok := decimalScale(text); ok {
		if unscaled, err := decimal.ParseWide(text, scale); err == nil {
			return frame.DecimalOf(unscaled, scale, decimal.PrecisionOf(unscaled, scale))
		}
	}
	f, err := n.Float64()
	if err != nil {
		return frame.Str(text)
	}

	return frame.Float(f)
}

// decimalScale is the number of digits after the point, for a plain decimal
// literal. Exponent form is not one: a case written as 1e3 means a double.
func decimalScale(text string) (int32, bool) {
	if strings.ContainsAny(text, "eE") {
		return 0, false
	}
	dot := strings.Index(text, ".")
	if dot < 0 {
		return 0, false
	}
	scale := len(text) - dot - 1
	if scale < 0 || scale > decimal.MaxPrecision {
		// More fractional digits than any decimal holds: not a decimal literal.
		return 0, false
	}
	return int32(scale), true
}

// expr renders the equivalent SQL, which the Spark side runs verbatim. Keeping
// the rendering here means both sides are driven by one case list.
func expr(c Case) string {
	if c.SQL != "" {
		pairs := []string{"{0}", sqlLiteral(c.Owner)}
		for i, a := range c.Args {
			n := strconv.Itoa(i + 1)
			// {uN} is the argument unquoted, for a keyword Spark does not
			// take as a string: timestampadd(DAY, ...).
			pairs = append(pairs, "{"+n+"}", sqlLiteral(a), "{u"+n+"}", fmt.Sprint(a))
		}
		return strings.NewReplacer(pairs...).Replace(c.SQL)
	}
	args := make([]string, 0, len(c.Args)+1)
	args = append(args, sqlLiteral(c.Owner))
	for _, a := range c.Args {
		args = append(args, sqlLiteral(a))
	}
	s := c.Fn + "("
	for i, a := range args {
		if i > 0 {
			s += ", "
		}
		s += a
	}
	return s + ")"
}

func sqlLiteral(v any) string {
	switch t := v.(type) {
	case nil:
		return "NULL"
	case bool:
		if t {
			return "true"
		}
		return "false"
	case map[string]any:
		return operandSQL(t)
	case json.Number:
		// Verbatim: the text a case was written with is the text Spark's
		// parser sees, so neither side re-renders the value on the way in.
		return t.String()
	default:
		// A single quote inside a literal has to be doubled, or the generated
		// SQL is malformed and the case reports a parse error as a divergence.
		// Spark's parser also reads a backslash in a string literal as an
		// escape (\d is "d", \\ is one backslash), so a value that carries a
		// backslash — a regex, a LIKE escape — has to double it to reach the
		// function as written. The Go side is handed the raw value.
		text := strings.ReplaceAll(fmt.Sprint(t), `\`, `\\`)
		return "'" + strings.ReplaceAll(text, "'", "''") + "'"
	}
}

// typedValue reads a case operand written as {"cast": "date", "value": "..."}.
//
// Spark is strictly typed where this engine reads text: unix_date('1970-01-02')
// is a type error in Spark, because the function wants a date, and the same
// literal is a perfectly good date here. A case that must be about the typed
// path says so, and the Spark side renders CAST(value AS type) while this side
// hands the function a value of that kind, which is what a typed column would
// have arrived as.
func typedValue(m map[string]any) frame.Value {
	if m["value"] == nil {
		return transforms.NullOfType(fmt.Sprint(m["cast"]))
	}
	text := fmt.Sprint(m["value"])
	if strings.HasPrefix(strings.ToLower(fmt.Sprint(m["cast"])), "decimal") {
		// An exact decimal at the declared scale, by the engine's own cast.
		got, err := transforms.Apply(transforms.Call{Fn: "cast", Args: []transforms.Arg{
			{Kind: transforms.ArgLiteral, Value: fmt.Sprint(m["cast"])}}}, frame.Str(text), nil, map[string]int{})
		if err == nil {
			return got
		}
	}
	switch strings.ToLower(fmt.Sprint(m["cast"])) {
	case "date":
		if t, err := time.Parse("2006-01-02", text); err == nil {
			return frame.Date(t)
		}
	case "timestamp":
		for _, layout := range []string{"2006-01-02 15:04:05", "2006-01-02"} {
			if t, err := time.Parse(layout, text); err == nil {
				return frame.Time(t)
			}
		}
	}
	switch strings.ToLower(fmt.Sprint(m["cast"])) {
	case "double", "float":
		if f, err := strconv.ParseFloat(text, 64); err == nil {
			return frame.Float(f)
		}
	case "tinyint", "smallint", "int", "bigint":
		if i, err := strconv.ParseInt(text, 10, 64); err == nil {
			return frame.Int(i)
		}
	}
	return literalValue(m["value"])
}

// applySafely turns a panic inside a function into an error carrying PANIC.
//
// One case that crashes the engine must not stop the other four hundred being
// compared, and a crash is a finding in its own right: the gate treats an
// answer from Spark against a PANIC here as the divergence it is, and the
// word is greppable in the output.
func applySafely(call transforms.Call, owner frame.Value, row []frame.Value, index map[string]int) (got frame.Value, err error) {
	// Every case is its own query in Spark, so a seeded generator starts its
	// sequence again for each one.
	transforms.ResetRandom()
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("PANIC: %v", r)
		}
	}()
	return transforms.Apply(call, owner, row, index)
}

// operandValue builds the engine value for an operand written as an object:
//
//	{"cast": "date", "value": "2026-01-02"}    a typed scalar (see typedValue)
//	{"array": [e1, e2, ...]}                   a list
//	{"map": [[k1, v1], [k2, v2]]}              a map, entries in order
//	{"struct": [["name", v], ...]}             a struct, fields in order
//	{"null": "array<int>"}                     a typed null
//
// Elements are themselves operands, so nesting composes. operandSQL renders
// the same object as the Spark expression that builds the same value.
func operandValue(m map[string]any) frame.Value {
	switch {
	case m["array"] != nil:
		items, _ := m["array"].([]any)
		vals := make([]frame.Value, len(items))
		for i, e := range items {
			vals[i] = literalValue(e)
		}
		return transforms.ListOf(vals)
	case m["map"] != nil:
		items, _ := m["map"].([]any)
		keys, vals := make([]frame.Value, len(items)), make([]frame.Value, len(items))
		for i, e := range items {
			pair, _ := e.([]any)
			keys[i], vals[i] = literalValue(pair[0]), literalValue(pair[1])
		}
		return transforms.MapOf(keys, vals)
	case m["struct"] != nil:
		items, _ := m["struct"].([]any)
		names, vals := make([]string, len(items)), make([]frame.Value, len(items))
		for i, e := range items {
			pair, _ := e.([]any)
			names[i], vals[i] = fmt.Sprint(pair[0]), literalValue(pair[1])
		}
		sv, err := transforms.StructOf(names, vals)
		if err != nil {
			panic(err)
		}
		return sv
	case m["null"] != nil:
		return transforms.NullOfType(fmt.Sprint(m["null"]))
	}
	return typedValue(m)
}

func operandSQL(m map[string]any) string {
	join := func(parts []string) string { return strings.Join(parts, ", ") }
	switch {
	case m["array"] != nil:
		items, _ := m["array"].([]any)
		parts := make([]string, len(items))
		for i, e := range items {
			parts[i] = sqlLiteral(e)
		}
		return "array(" + join(parts) + ")"
	case m["map"] != nil:
		items, _ := m["map"].([]any)
		var parts []string
		for _, e := range items {
			pair, _ := e.([]any)
			parts = append(parts, sqlLiteral(pair[0]), sqlLiteral(pair[1]))
		}
		return "map(" + join(parts) + ")"
	case m["struct"] != nil:
		items, _ := m["struct"].([]any)
		var parts []string
		for _, e := range items {
			pair, _ := e.([]any)
			parts = append(parts, sqlLiteral(fmt.Sprint(pair[0])), sqlLiteral(pair[1]))
		}
		return "named_struct(" + join(parts) + ")"
	case m["null"] != nil:
		return "CAST(NULL AS " + fmt.Sprint(m["null"]) + ")"
	}
	return "CAST(" + sqlLiteral(m["value"]) + " AS " + fmt.Sprint(m["cast"]) + ")"
}
