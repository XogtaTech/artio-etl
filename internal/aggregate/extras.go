package aggregate

import (
	"fmt"
	"math"
	"strings"

	"github.com/xogtatech/snook-etl/internal/frame"
)

// This file holds what the newer aggregates add to the row path: Spark's
// aliases, the argument shapes and their refusals, DISTINCT, the aggregates
// that read a second column, and the overflow rule for sum.

// aliasOf maps Spark's alternative names onto the aggregate that implements
// them. The default output name still uses the name the author wrote.
var aliasOf = map[string]string{
	"approx_percentile": "percentile_approx",
	"array_agg":         "collect_list",
	"string_agg":        "listagg",
}

// canonicalSpecs returns specs with aliases resolved to their implementation.
// The output name is fixed first, since it is derived from the written name.
func canonicalSpecs(specs []Spec) []Spec {
	out := make([]Spec, len(specs))
	copy(out, specs)
	for i := range out {
		if c, ok := aliasOf[out[i].Fn]; ok {
			out[i].Alias = out[i].OutputName()
			out[i].Fn = c
		}
	}
	return out
}

// distinctRefused are the aggregates that refuse DISTINCT. Spark rejects mode
// outright (INVALID_WITHIN_GROUP_EXPRESSION.DISTINCT_UNSUPPORTED). It accepts
// the rest, but for min and max the flag changes nothing, and for first, last,
// any_value, max_by and min_by the answer depends on which of several equal
// inputs is kept, which Spark leaves to its shuffle; a deterministic engine
// has nothing faithful to say, so these are refused too.
var distinctRefused = map[string]bool{
	"mode": true, "min": true, "max": true, "first": true, "last": true,
	"any_value": true, "max_by": true, "min_by": true,
}

// columnArgs reads the arguments that name a column.
func columnArg(s Spec, i int) (string, bool) {
	if i >= len(s.Args) || s.Args[i].Kind != ArgColumn {
		return "", false
	}
	name, ok := s.Args[i].Value.(string)
	return name, ok && name != ""
}

func fieldIndex(in []frame.Field, name string) int {
	for i, fl := range in {
		if fl.Name == name {
			return i
		}
	}
	return -1
}

// checkSpec refuses a malformed aggregate before any row is read. col is the
// index of the spec's own column in in.
func checkSpec(s Spec, in []frame.Field, col int) error {
	if len(s.WithinGroup) > 0 {
		return fmt.Errorf("WITHIN_GROUP_UNSUPPORTED: %s(... ) WITHIN GROUP (ORDER BY %s) "+
			"needs ordered input, which this engine cannot express yet; "+
			"drop the ordering to get input order",
			s.Fn, strings.Join(s.WithinGroup, ", "))
	}
	if s.Distinct && distinctRefused[s.Fn] {
		return fmt.Errorf("DISTINCT_UNSUPPORTED: %s does not take DISTINCT", s.Fn)
	}
	field := in[col]
	numeric := field.Kind == frame.KindInt || field.Kind == frame.KindFloat
	switch s.Fn {
	case "percentile_approx":
		if _, _, err := percentileArgs(s); err != nil {
			return err
		}
		for _, a := range s.Args {
			if a.Kind == ArgColumn {
				return fmt.Errorf("NON_FOLDABLE_INPUT: %s takes literal arguments", s.Fn)
			}
		}
	case "count":
		for i := range s.Args {
			name, ok := columnArg(s, i)
			if !ok {
				return fmt.Errorf("INVALID_ARGUMENT: count takes only column names after its first column")
			}
			if fieldIndex(in, name) < 0 {
				return fmt.Errorf("COLUMN_NOT_FOUND: aggregate column %q is not on this node", name)
			}
		}
	case "first", "last", "any_value":
		if len(s.Args) > 1 {
			return fmt.Errorf("WRONG_NUM_ARGS: %s takes a column and an optional ignoreNulls", s.Fn)
		}
		if len(s.Args) == 1 {
			if _, ok := s.Args[0].Value.(bool); !ok || s.Args[0].Kind == ArgColumn {
				return fmt.Errorf("INVALID_ARGUMENT: the second argument of %s must be a boolean literal", s.Fn)
			}
		}
	case "max_by", "min_by":
		if len(s.Args) != 1 {
			return fmt.Errorf("WRONG_NUM_ARGS: %s takes the value column and one ordering column, "+
				"and nothing else (the array form is not supported)", s.Fn)
		}
		name, ok := columnArg(s, 0)
		if !ok {
			return fmt.Errorf("INVALID_ARGUMENT: the ordering argument of %s must name a column", s.Fn)
		}
		j := fieldIndex(in, name)
		if j < 0 {
			return fmt.Errorf("COLUMN_NOT_FOUND: aggregate column %q is not on this node", name)
		}
		switch in[j].Kind {
		case frame.KindList, frame.KindStruct, frame.KindMap:
			return fmt.Errorf("DATATYPE_MISMATCH: %s cannot order by %q, a %s", s.Fn, name, in[j].Kind)
		}
	case "corr", "covar_pop", "covar_samp":
		if len(s.Args) != 1 {
			return fmt.Errorf("WRONG_NUM_ARGS: %s takes two columns", s.Fn)
		}
		name, ok := columnArg(s, 0)
		if !ok {
			return fmt.Errorf("INVALID_ARGUMENT: the second argument of %s must name a column", s.Fn)
		}
		j := fieldIndex(in, name)
		if j < 0 {
			return fmt.Errorf("COLUMN_NOT_FOUND: aggregate column %q is not on this node", name)
		}
		if !numeric || (in[j].Kind != frame.KindInt && in[j].Kind != frame.KindFloat) {
			return fmt.Errorf("DATATYPE_MISMATCH: %s needs two integer or floating-point columns", s.Fn)
		}
	case "listagg":
		if len(s.Args) > 1 {
			return fmt.Errorf("WRONG_NUM_ARGS: listagg takes a column and an optional delimiter")
		}
		if len(s.Args) == 1 {
			if s.Args[0].Kind == ArgColumn {
				return fmt.Errorf("NON_FOLDABLE_INPUT: the delimiter of listagg must be a literal")
			}
			if _, ok := s.Args[0].Value.(string); !ok && s.Args[0].Value != nil {
				return fmt.Errorf("DATATYPE_MISMATCH: the delimiter of listagg must be a string literal")
			}
		}
		switch field.Kind {
		case frame.KindString, frame.KindInt, frame.KindBool:
		default:
			return fmt.Errorf("DATATYPE_MISMATCH: listagg reads strings, integers or booleans, not %s", field.Kind)
		}
	default:
		if len(s.Args) > 0 {
			return fmt.Errorf("WRONG_NUM_ARGS: %s takes no arguments", s.Fn)
		}
	}
	switch s.Fn {
	case "sum", "avg", "try_sum", "try_avg":
		if !numeric && field.Kind != frame.KindDecimal {
			return fmt.Errorf("DATATYPE_MISMATCH: %s needs a numeric column, %q is a %s", s.Fn, s.Column, field.Kind)
		}
	case "count_if":
		if field.Kind != frame.KindBool {
			return fmt.Errorf("DATATYPE_MISMATCH: count_if needs a boolean column, %q is a %s", s.Column, field.Kind)
		}
	}
	return nil
}

// extraIndexes maps each spec's column-valued arguments to input positions.
// checkSpec has already settled that they exist.
func extraIndexes(in []frame.Field, specs []Spec) [][]int {
	out := make([][]int, len(specs))
	for i, s := range specs {
		for k := range s.Args {
			if name, ok := columnArg(s, k); ok {
				out[i] = append(out[i], fieldIndex(in, name))
			}
		}
	}
	return out
}

// addRow feeds one input row to the accumulator: the spec's own column at si
// and any further columns at ex. It owns the three things that sit above add's
// "skip nulls" rule: DISTINCT, rows read through a second column, and the
// aggregates that keep nulls.
func (a *accumulator) addRow(row []frame.Value, si int, ex []int) {
	v := row[si]
	if a.seenArgs != nil {
		// Every aggregate that accepts DISTINCT ignores a null input, and a
		// multi-column count ignores a row with a null in any column.
		if v.Null {
			return
		}
		var b strings.Builder
		k, _ := v.Key()
		frame.WriteKeyPart(&b, k)
		for _, e := range ex {
			ev := row[e]
			if ev.Null {
				return
			}
			k, _ := ev.Key()
			b.WriteByte(0x1f)
			frame.WriteKeyPart(&b, k)
		}
		if _, dup := a.seenArgs[b.String()]; dup {
			return
		}
		a.seenArgs[b.String()] = struct{}{}
	}
	switch a.fn {
	case "count":
		for _, e := range ex {
			if row[e].Null {
				return
			}
		}
	case "max_by", "min_by":
		a.addBy(v, row[ex[0]])
		return
	case "first", "any_value":
		if !a.seenFirst && !(v.Null && a.ignoreNulls) {
			a.firstV, a.seenFirst = v, true
		}
		return
	case "last":
		if !(v.Null && a.ignoreNulls) {
			a.lastV, a.seenLast = v, true
		}
		return
	case "corr", "covar_pop", "covar_samp":
		y := row[ex[0]]
		if v.Null || y.Null {
			return
		}
		x, _ := v.AsFloat()
		yf, _ := y.AsFloat()
		a.addCov(x, yf)
		return
	}
	a.add(v)
}

// compareValues orders two non-null values, with NaN above everything and
// equal to itself, as Spark orders doubles.
func compareValues(x, y frame.Value) int {
	if x.Kind == frame.KindFloat && y.Kind == frame.KindFloat {
		xn, yn := math.IsNaN(x.F), math.IsNaN(y.F)
		switch {
		case xn && yn:
			return 0
		case xn:
			return 1
		case yn:
			return -1
		}
	}
	switch {
	case less(x, y):
		return -1
	case less(y, x):
		return 1
	}
	return 0
}

// addBy is max_by / min_by. A null ordering value is ignored; a null value
// with a real ordering is a candidate like any other. On a tie the later row
// wins, which is what Spark 4.2 does when the rows reach it in input order
// (measured by the aggregate sweep); the first-wins reading of its source is
// not what it returns.
func (a *accumulator) addBy(v, o frame.Value) {
	if o.Null {
		return
	}
	if !a.byHave {
		a.byV, a.byO, a.byHave = v, o, true
		return
	}
	c := compareValues(o, a.byO)
	if (a.fn == "max_by" && c >= 0) || (a.fn == "min_by" && c <= 0) {
		a.byV, a.byO = v, o
	}
}

// addCov is Spark's streaming co-moment update for corr and covariance:
// ck += dx*(y - newYAvg), xMk += dx*(x - newXAvg), yMk += dy*(y - newYAvg).
// A plain aggregate evaluates exactly this (a rewrite that merges row by row,
// which Spark's planner uses when DISTINCT and plain aggregates share a query,
// associates the products differently and lands elsewhere in the ninth digit on
// columns around 1e9). Each product is rounded before it is added so that a
// fused multiply-add, which Go may emit on arm64, cannot change the result.
func (a *accumulator) addCov(x, y float64) {
	n1 := a.cn + 1.0
	dx := x - a.cxAvg
	dxN := dx / n1
	dy := y - a.cyAvg
	dyN := dy / n1
	newX := a.cxAvg + dxN
	newY := a.cyAvg + dyN
	a.cck += float64(dx * (y - newY))
	a.cxm += float64(dx * (x - newX))
	a.cym += float64(dy * (y - newY))
	a.cxAvg, a.cyAvg, a.cn = newX, newY, n1
}

func (a *accumulator) covResult(fn string) frame.Value {
	null := frame.NullOf(frame.KindFloat)
	switch fn {
	case "covar_pop":
		if a.cn == 0 {
			return null
		}
		return frame.Float(a.cck / a.cn)
	case "covar_samp":
		if a.cn < 2 {
			return null
		}
		return frame.Float(a.cck / (a.cn - 1))
	}
	if a.cn < 2 {
		return null
	}
	return frame.Float(a.cck / math.Sqrt(a.cxm*a.cym))
}

// failure is the error this accumulator's answer to fn is, if it has none to
// give. Spark in ANSI mode raises ARITHMETIC_OVERFLOW when a plain sum or avg
// has no value (try_sum and try_avg answer NULL instead, which result already
// does), and DIVIDE_BY_ZERO when corr meets a column with no spread.
func (a *accumulator) failure(s Spec) error {
	switch s.Fn {
	case "sum":
		if a.iover || (a.dec && a.decLost) {
			return overflowError(s.Fn, s.Column)
		}
	case "avg":
		if a.dec && a.decLost {
			return overflowError(s.Fn, s.Column)
		}
	case "corr":
		if a.cn >= 2 && a.cxm*a.cym == 0 {
			return fmt.Errorf("DIVIDE_BY_ZERO: corr(%s, ...) over a column with no spread; "+
				"Spark in ANSI mode raises here rather than answering NULL", s.Column)
		}
	}
	return nil
}

func overflowError(fn, column string) error {
	return fmt.Errorf("ARITHMETIC_OVERFLOW: %s of %q overflowed; use try_%s to get NULL instead",
		fn, column, fn)
}
