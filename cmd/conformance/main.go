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
	"encoding/json"
	"fmt"
	"math"
	"os"
	"strings"

	"github.com/xogtatech/etl-engine-go/internal/frame"
	"github.com/xogtatech/etl-engine-go/internal/transforms"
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
	Fn     string `json:"fn"`
	Expr   string `json:"expr"`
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
	var cases []Case
	if err := json.Unmarshal(raw, &cases); err != nil {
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
			call.Args = append(call.Args, transforms.Arg{Kind: transforms.ArgLiteral, Value: a})
		}

		got, err := transforms.Apply(call, literalValue(c.Owner), nil, map[string]int{})
		if err != nil {
			o.Error = err.Error()
		} else {
			o.IsNull = got.Null
			o.Value = canonical(got)
		}
		out = append(out, o)
	}

	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", " ")
	_ = enc.Encode(out)
}

// literalValue turns a JSON literal into a typed frame value.
func literalValue(v any) frame.Value {
	switch t := v.(type) {
	case nil:
		return frame.NullOf(frame.KindString)
	case bool:
		return frame.Bool(t)
	case float64:
		if t == math.Trunc(t) && math.Abs(t) < 1e15 {
			return frame.Int(int64(t))
		}
		return frame.Float(t)
	default:
		return frame.Str(fmt.Sprint(t))
	}
}

// canonical renders a value so Go and Spark are compared on meaning rather than
// formatting: numbers are normalised, and NaN and Infinity get stable names.
func canonical(v frame.Value) string {
	if v.Null {
		return ""
	}
	switch v.Kind {
	case frame.KindFloat:
		switch {
		case math.IsNaN(v.F):
			return "NaN"
		case math.IsInf(v.F, 1):
			return "Infinity"
		case math.IsInf(v.F, -1):
			return "-Infinity"
		}
		// Round to 9 significant decimals: Spark prints a double with its own
		// rules, and a difference in the 15th digit is not a semantic one.
		return fmt.Sprintf("%.9g", v.F)
	case frame.KindInt:
		return fmt.Sprintf("%.9g", float64(v.I))
	case frame.KindBool:
		if v.B {
			return "true"
		}
		return "false"
	case frame.KindDate:
		// Rendered the way Spark prints a date, so the two engines are
		// compared on meaning rather than on RFC3339 versus SQL formatting.
		return v.T.UTC().Format("2006-01-02")
	case frame.KindTimestamp:
		return v.T.UTC().Format("2006-01-02 15:04:05")
	default:
		return v.String()
	}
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
	case float64:
		if t == math.Trunc(t) && math.Abs(t) < 1e15 {
			return fmt.Sprintf("%d", int64(t))
		}
		return fmt.Sprintf("%v", t)
	default:
		// A single quote inside a literal has to be doubled, or the generated
		// SQL is malformed and the case reports a parse error as a divergence.
		return "'" + strings.ReplaceAll(fmt.Sprint(t), "'", "''") + "'"
	}
}
