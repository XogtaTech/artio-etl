// Package guards evaluates the `when` condition a node may carry (ADR 0006).
//
// A guard is discriminated on `kind`, and the discriminator is not decoration —
// *when* a guard can be resolved is part of its meaning. A `parameter` guard is
// answerable before any data is read, from the run's parameters. A `rowCount`
// guard is a fact about data and can only be answered once the dataframe it
// names has been produced.
//
// A guard that evaluates false means the node is **skipped**, not emptied. The
// distinction matters most at a target: a skipped target must be absent from the
// run's lineage entirely, because an edge into a table nothing was written to
// would be worse than no edge at all.
package guards

import (
	"fmt"
	"strconv"
	"strings"
)

// Guard is a parsed `when` condition.
type Guard struct {
	Kind      string `json:"kind"`
	Parameter string `json:"parameter,omitempty"`
	Dataframe string `json:"dataframe,omitempty"`
	Operator  string `json:"operator"`
	Value     any    `json:"value"`
}

// Params are the run parameters supplied at launch.
type Params map[string]string

// RowCounts are the row counts of the nodes produced so far.
type RowCounts map[string]int

// Evaluate answers a guard. It returns an error rather than a default when the
// guard cannot be resolved — a guard silently treated as true would run work the
// author asked to skip, and one silently treated as false would skip work they
// asked to run.
func Evaluate(g *Guard, params Params, counts RowCounts) (bool, error) {
	if g == nil {
		return true, nil
	}
	switch g.Kind {
	case "parameter":
		raw, ok := params[g.Parameter]
		if !ok {
			return false, fmt.Errorf(
				"MISSING_PARAMETER: the guard needs parameter %q; supply it with --param %s=<value>",
				g.Parameter, g.Parameter)
		}
		return compare(raw, g.Operator, g.Value)
	case "rowCount":
		n, ok := counts[g.Dataframe]
		if !ok {
			// A rowCount guard naming a node that has not been produced is a
			// contract error, not a runtime accident: the planner orders nodes,
			// so the counted frame must come first.
			return false, fmt.Errorf(
				"UNKNOWN_INPUT: the guard counts %q, which has not been produced", g.Dataframe)
		}
		return compare(strconv.Itoa(n), g.Operator, g.Value)
	default:
		return false, fmt.Errorf("UNSUPPORTED_GUARD: %q is not a guard kind", g.Kind)
	}
}

// compare applies an operator to a value that arrived as text and a literal from
// the document. Numbers compare numerically when both sides parse as numbers,
// and as text otherwise, so `min_balance greaterThan 100` behaves arithmetically
// while `load_mode equals full` does not.
func compare(left, op string, right any) (bool, error) {
	switch op {
	case "in", "notIn":
		list, ok := right.([]any)
		if !ok {
			return false, fmt.Errorf("GUARD_VALUE: %q needs a list", op)
		}
		var found bool
		for _, item := range list {
			if left == literal(item) {
				found = true
				break
			}
		}
		return found == (op == "in"), nil
	}

	rs := literal(right)
	lf, lok := parseNum(left)
	rf, rok := parseNum(rs)
	numeric := lok && rok

	switch op {
	case "equals":
		if numeric {
			return lf == rf, nil
		}
		return left == rs, nil
	case "notEquals":
		if numeric {
			return lf != rf, nil
		}
		return left != rs, nil
	case "greaterThan", "greaterOrEqual", "lessThan", "lessOrEqual":
		if !numeric {
			return false, fmt.Errorf(
				"GUARD_TYPE: %q compares %q with %q, which are not both numbers", op, left, rs)
		}
		switch op {
		case "greaterThan":
			return lf > rf, nil
		case "greaterOrEqual":
			return lf >= rf, nil
		case "lessThan":
			return lf < rf, nil
		default:
			return lf <= rf, nil
		}
	}
	return false, fmt.Errorf("UNSUPPORTED_OPERATOR: %q", op)
}

func literal(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case bool:
		return strconv.FormatBool(t)
	case float64:
		// JSON numbers arrive as float64; render an integral one without a
		// trailing ".0" so it compares equal to a row count.
		if t == float64(int64(t)) {
			return strconv.FormatInt(int64(t), 10)
		}
		return strconv.FormatFloat(t, 'f', -1, 64)
	default:
		return fmt.Sprint(t)
	}
}

func parseNum(s string) (float64, bool) {
	f, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
	return f, err == nil
}
