// Command aggconform evaluates aggregate queries over small inline datasets
// and prints the results, so the same queries can be run through Spark and
// diffed — the aggregate counterpart of the scalar conformance harness.
//
// The input JSON is a list of cases; each case carries its own dataset, the
// grouping keys, and the aggregates to compute:
//
//	[{
//	  "name": "stddev_samp",
//	  "columns": [{"name": "region", "type": "string"},
//	              {"name": "balance", "type": "double"}],
//	  "rows": [["US", 1250], ["EU", -17.25]],
//	  "groupBy": ["region"],
//	  "aggs": [{"column": "balance", "fn": "stddev_samp"}]
//	}]
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"github.com/xogtatech/artio-etl/internal/decimal"
	"math"
	"os"
	"sort"

	"github.com/xogtatech/artio-etl/internal/aggregate"
	"github.com/xogtatech/artio-etl/internal/conform"
	"github.com/xogtatech/artio-etl/internal/frame"
)

type column struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

type aggSpec struct {
	Column string `json:"column"`
	Fn     string `json:"fn"`
	// Args are literals, or {"column": name} for an argument that names a
	// column (the ordering of max_by, the second side of corr, a further
	// column of count(DISTINCT a, b)).
	Args        []any    `json:"args,omitempty"`
	Alias       string   `json:"alias,omitempty"`
	Distinct    bool     `json:"distinct,omitempty"`
	WithinGroup []string `json:"withinGroup,omitempty"`
	// Unordered marks a result whose element order Spark leaves unspecified;
	// only the harness reads it.
	Unordered bool `json:"unordered,omitempty"`
}

type aggCase struct {
	Name string `json:"name"`
	// Expect and GoRefuses are for the Spark side's reading of the case:
	// "error" means Spark rejects the query, so this engine must too, and
	// goRefuses names the typed error this engine gives where Spark accepts.
	Expect    string `json:"expect,omitempty"`
	GoRefuses string `json:"goRefuses,omitempty"`
	// NotNull drops the rows whose named column is null before grouping, the
	// harness's WHERE x IS NOT NULL, so an input can be emptied by a filter.
	NotNull  string    `json:"notNull,omitempty"`
	Columns  []column  `json:"columns"`
	Rows     [][]any   `json:"rows"`
	GroupBy  []string  `json:"groupBy"`
	Aggs     []aggSpec `json:"aggs"`
	OrderAsc []bool    `json:"-"`
}

// caseArgs turns a case's declared arguments into the aggregate's own, so a
// percentile's percentage and accuracy reach the spec the same way the runner
// delivers them from a document.
func caseArgs(args []any) []aggregate.Arg {
	if len(args) == 0 {
		return nil
	}
	out := make([]aggregate.Arg, len(args))
	for i, v := range args {
		if m, ok := v.(map[string]any); ok {
			out[i] = aggregate.Arg{Kind: aggregate.ArgColumn, Value: m["column"]}
			continue
		}
		out[i] = aggregate.Arg{Kind: aggregate.ArgLiteral, Value: v}
	}
	return out
}

type outcome struct {
	Name string     `json:"name"`
	Rows [][]string `json:"rows"`
	Err  string     `json:"error,omitempty"`
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: aggconform <cases.json>")
		os.Exit(2)
	}
	raw, err := os.ReadFile(os.Args[1]) // #nosec G703 -- the path comes from the operator's flags or environment; the run id is generated internally
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	var cases []aggCase
	// Numbers stay json.Number: a bigint at the top of int64 does not survive a
	// round trip through float64, and the overflow cases live exactly there.
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&cases); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	out := make([]outcome, 0, len(cases))
	for _, c := range cases {
		o := outcome{Name: c.Name}
		rows, err := runCase(c)
		if err != nil {
			o.Err = err.Error()
		} else {
			o.Rows = rows
		}
		out = append(out, o)
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", " ")
	_ = enc.Encode(out)
}

func runCase(c aggCase) ([][]string, error) {
	var fields []frame.Field
	for _, col := range c.Columns {
		fields = append(fields, frame.FieldFromContract(col.Name, col.Type))
	}
	f := frame.New(fields)
	notNull := -1
	for ci, col := range c.Columns {
		if col.Name == c.NotNull && c.NotNull != "" {
			notNull = ci
		}
	}
	for ri, row := range c.Rows {
		if notNull >= 0 && row[notNull] == nil {
			continue
		}
		vals := make([]frame.Value, len(row))
		for ci, raw := range row {
			v, err := coerceCell(raw, fields[ci], c.Name, ri, ci)
			if err != nil {
				return nil, err
			}
			vals[ci] = v
		}
		if err := f.Append(vals); err != nil {
			return nil, err
		}
	}

	specs := make([]aggregate.Spec, len(c.Aggs))
	for i, a := range c.Aggs {
		specs[i] = aggregate.Spec{
			Column: a.Column, Fn: a.Fn, Alias: a.Alias, Args: caseArgs(a.Args),
			Distinct: a.Distinct, WithinGroup: a.WithinGroup,
		}
	}
	out, err := aggregate.Apply(f, c.GroupBy, specs)
	if err != nil {
		return nil, err
	}

	// Deterministic order: sort by the group keys' rendered values, then
	// emit keys first followed by aggregates — the same shape the SQL
	// SELECT that names them before the aggregates produces.
	type keyed struct {
		sortKey string
		row     []string
	}
	nKeys := len(c.GroupBy)
	var rowsOut []keyed
	for r := 0; r < out.NumRows(); r++ {
		keyCells := make([]string, nKeys)
		sortKey := ""
		for k := 0; k < nKeys; k++ {
			keyCells[k] = cell(out.At(r, k))
			sortKey += keyCells[k] + "\x00"
		}
		cells := make([]string, 0, len(c.Aggs))
		for i := range c.Aggs {
			cells = append(cells, cell(out.At(r, nKeys+i)))
		}
		rowsOut = append(rowsOut, keyed{sortKey, append(keyCells, cells...)})
	}
	sort.Slice(rowsOut, func(i, j int) bool { return rowsOut[i].sortKey < rowsOut[j].sortKey })

	res := make([][]string, 0, len(rowsOut))
	for _, kr := range rowsOut {
		res = append(res, kr.row)
	}
	return res, nil
}

// nullMark renders a null apart from an empty string, which both render as
// nothing under the scalar canonicaliser; spark_agg_eval.py uses the same mark.
const nullMark = "<NULL>"

func cell(v frame.Value) string {
	if v.Null {
		return nullMark
	}
	return conform.Canonical(v)
}

func coerceCell(raw any, f frame.Field, caseName string, r, c int) (frame.Value, error) {
	k := f.Kind
	if raw == nil {
		return frame.NullOf(k), nil
	}
	switch k {
	case frame.KindDecimal:
		// A decimal cell is written as text in the case, every digit kept.
		text := fmt.Sprint(raw)
		if u, err := decimal.ParseWide(text, f.Scale()); err == nil && u.FitsPrecision(f.Precision()) {
			return frame.DecimalOf(u, f.Scale(), f.Precision()), nil
		}
	case frame.KindInt:
		switch t := raw.(type) {
		case json.Number:
			if i, err := t.Int64(); err == nil {
				return frame.Int(i), nil
			}
		case float64:
			return frame.Int(int64(t)), nil
		case string:
			var i int64
			if _, err := fmt.Sscanf(t, "%d", &i); err == nil {
				return frame.Int(i), nil
			}
		}
	case frame.KindFloat:
		if n, ok := raw.(json.Number); ok {
			if f, err := n.Float64(); err == nil {
				return frame.Float(f), nil
			}
		}
		if f, ok := raw.(float64); ok {
			return frame.Float(f), nil
		}
		if s, ok := raw.(string); ok && s == "NaN" {
			return frame.Float(math.NaN()), nil
		}
	case frame.KindBool:
		if b, ok := raw.(bool); ok {
			return frame.Bool(b), nil
		}
	default:
		if s, ok := raw.(string); ok {
			return frame.Str(s), nil
		}
	}
	return frame.Value{}, fmt.Errorf(
		"%s: row %d col %d: %v is not a %s", caseName, r+1, c+1, raw, k)
}
