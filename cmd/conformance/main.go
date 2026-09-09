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

	"github.com/xogtatech/snook-etl/internal/conform"
	"github.com/xogtatech/snook-etl/internal/decimal"
	"github.com/xogtatech/snook-etl/internal/frame"
	"github.com/xogtatech/snook-etl/internal/transforms"
)

// Case is one function applied to one set of literal arguments. The owning
// column is `owner`, matching the contract's rule that a transform's first
// argument is the column it is declared on.
type Case struct {
	Fn    string `json:"fn"`
	Owner any    `json:"owner"`
	Args  []any  `json:"args,omitempty"`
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
	raw, err := os.ReadFile(os.Args[1])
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

		call := transforms.Call{Fn: c.Fn}
		for _, a := range c.Args {
			call.Args = append(call.Args, transforms.Arg{Kind: transforms.ArgLiteral, Value: argLiteral(a)})
		}

		got, err := transforms.Apply(call, literalValue(c.Owner), nil, map[string]int{})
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
	n, ok := v.(json.Number)
	if !ok {
		return v
	}
	if !strings.ContainsAny(n.String(), ".eE") {
		if i, err := strconv.ParseInt(n.String(), 10, 64); err == nil {
			return i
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
		if unscaled, err := decimal.Parse(text, scale); err == nil {
			return frame.Decimal(unscaled, scale)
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

	return int32(len(text) - dot - 1), true
}

// expr renders the equivalent SQL, which the Spark side runs verbatim. Keeping
// the rendering here means both sides are driven by one case list.
func expr(c Case) string {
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
	case json.Number:
		// Verbatim: the text a case was written with is the text Spark's
		// parser sees, so neither side re-renders the value on the way in.
		return t.String()
	default:
		// A single quote inside a literal has to be doubled, or the generated
		// SQL is malformed and the case reports a parse error as a divergence.
		return "'" + strings.ReplaceAll(fmt.Sprint(t), "'", "''") + "'"
	}
}
