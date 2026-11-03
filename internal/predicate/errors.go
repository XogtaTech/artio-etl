package predicate

import (
	"errors"
	"fmt"
	"regexp"
)

// EvalError is a typed failure raised while a filter runs over data, the
// counterpart of the compile-time refusals. Spark's ANSI mode raises on the
// same inputs (division by zero, integer overflow, a malformed cast), and the
// filter language is a strict subset of Spark SQL, so a document that runs here
// must run there: these are errors, never NULLs.
//
// Code is the stable prefix (DIVIDE_BY_ZERO, ARITHMETIC_OVERFLOW,
// CAST_INVALID_INPUT, CAST_OVERFLOW, NUMERIC_VALUE_OUT_OF_RANGE,
// INVALID_PARAMETER_VALUE). Expr is the filter text, filled in by Eval; Row is
// the position of the offending row within the frame handed to KeepRows (or to
// the quality rule), or -1 when the evaluator did not know it.
type EvalError struct {
	Code   string
	Detail string
	Expr   string
	Row    int
}

func (e *EvalError) Error() string {
	s := e.Code + ": " + e.Detail
	if e.Expr != "" {
		s += " in filter `" + e.Expr + "`"
	}
	if e.Row >= 0 {
		s += fmt.Sprintf(" (row %d)", e.Row)
	}
	return s
}

// AtRow stamps the row position onto an EvalError (leaving any other error
// untouched) so callers that loop over rows can say which one failed.
func AtRow(err error, row int) error {
	var ee *EvalError
	if errors.As(err, &ee) && ee.Row < 0 {
		c := *ee
		c.Row = row
		return &c
	}
	return err
}

func (e *Expr) annotate(err error) error {
	var ee *EvalError
	if errors.As(err, &ee) && ee.Expr == "" {
		c := *ee
		c.Expr = e.text
		return &c
	}
	return err
}

func evalErr(code, format string, args ...any) error {
	return &EvalError{Code: code, Row: -1, Detail: fmt.Sprintf(format, args...)}
}

var typedPrefix = regexp.MustCompile(`^([A-Z][A-Z_.]*): (?s:(.*))$`)

// asEvalErr turns a compile-time style refusal ("CODE: detail") raised while a
// row is being evaluated, such as a per-row pattern that does not compile, into
// the typed EvalError the run-time path uses. An EvalError passes through.
func asEvalErr(err error) error {
	var ee *EvalError
	if errors.As(err, &ee) {
		return err
	}
	if m := typedPrefix.FindStringSubmatch(err.Error()); m != nil {
		return &EvalError{Code: m[1], Detail: m[2], Row: -1}
	}
	return &EvalError{Code: "INVALID_PARAMETER_VALUE", Detail: err.Error(), Row: -1}
}
