// Command explodeconform runs row-expanding generator cases through the
// engine's own block executor (execute.ApplyBlock: projection, generator, the
// filters that name a generated column, limit) over small inline datasets and
// prints the results, so the same cases can be run through Spark and diffed —
// the generator counterpart of aggconform.
//
// Each case is also run with its input cut into batches of several sizes, and
// reports whether every cut agrees with the whole-frame answer: a generator is
// batch-local, and that is the property the streaming path depends on.
//
//	[{
//	  "name": "explode_ints",
//	  "columns": [{"name": "id", "type": "bigint"},
//	              {"name": "arr", "type": "array<bigint>"}],
//	  "rows": [[1, [10, 20]], [2, []], [3, null]],
//	  "generator": {"fn": "explode", "column": "arr", "dropInput": true},
//	  "filters": ["id > 0"], "limit": 5
//	}]
//
// A map cell is {"$map": [[key, value], ...]}, which keeps its entry order;
// a struct cell is an object keyed by field name.
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"strings"

	"github.com/xogtatech/artio-etl/internal/conform"
	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/execute"
	"github.com/xogtatech/artio-etl/internal/frame"
)

type column struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

type genCase struct {
	Name      string              `json:"name"`
	Columns   []column            `json:"columns"`
	Rows      [][]any             `json:"rows"`
	Generator *contract.Generator `json:"generator"`
	Filters   []string            `json:"filters,omitempty"`
	Limit     *int                `json:"limit,omitempty"`
}

type outcome struct {
	Name    string     `json:"name"`
	Columns []string   `json:"columns,omitempty"`
	Rows    [][]string `json:"rows"`
	Err     string     `json:"error,omitempty"`
	// StreamDiffers names the batch size whose answer differed from the
	// whole-frame one; empty when every cut agrees.
	StreamDiffers string `json:"streamDiffers,omitempty"`
}

const nullMark = "<NULL>"

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: explodeconform <cases.json>")
		os.Exit(2)
	}
	raw, err := os.ReadFile(os.Args[1]) // #nosec G703 -- the path comes from the operator's flags or environment; the run id is generated internally
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	var cases []genCase
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&cases); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	out := make([]outcome, 0, len(cases))
	for _, c := range cases {
		out = append(out, runCase(c))
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", " ")
	_ = enc.Encode(out)
}

func render(f *frame.Frame) [][]string {
	rows := make([][]string, f.NumRows())
	for r := range rows {
		rows[r] = make([]string, f.NumCols())
		for c := range rows[r] {
			if f.IsNull(r, c) {
				rows[r][c] = nullMark
				continue
			}
			rows[r][c] = conform.Canonical(f.At(r, c))
		}
	}
	return rows
}

func runCase(c genCase) outcome {
	o := outcome{Name: c.Name}
	var fields []frame.Field
	for _, col := range c.Columns {
		fields = append(fields, frame.FieldFromContract(col.Name, col.Type))
	}
	in := frame.New(fields)
	for ri, row := range c.Rows {
		for ci, raw := range row {
			v, err := cellValue(fields[ci], raw)
			if err != nil {
				o.Err = fmt.Sprintf("%s: row %d col %d: %v", c.Name, ri+1, ci+1, err)
				return o
			}
			appendValue(in.Col(ci), fields[ci], v)
		}
	}

	block := contract.Block{Name: "b", Generator: c.Generator, Filters: c.Filters, Limit: c.Limit}
	for _, col := range c.Columns {
		block.Columns = append(block.Columns, contract.Column{Name: col.Name, Type: col.Type, Keep: true})
	}

	whole, err := execute.ApplyBlock(in, block, 0)
	if err != nil {
		o.Err = err.Error()
		return o
	}
	o.Columns = whole.Names()
	o.Rows = render(whole)
	want := fmt.Sprint(o.Rows)
	for _, n := range []int{1, 2, 3, 7} {
		cut, err := execute.ApplyBlock(in, block, n)
		if err != nil {
			o.StreamDiffers = fmt.Sprintf("batches of %d failed: %v", n, err)
			break
		}
		if fmt.Sprint(render(cut)) != want || strings.Join(cut.Names(), ",") != strings.Join(o.Columns, ",") {
			o.StreamDiffers = fmt.Sprintf("batches of %d", n)
			break
		}
	}
	return o
}

// appendValue adds one cell to a column, null or not.
func appendValue(col *frame.Column, f frame.Field, v frame.Value) {
	if v.Null {
		col.AppendNull()
		return
	}
	col.Append(v)
}

// cellValue builds a frame.Value for a declared field from a decoded JSON cell,
// recursing through containers by building each one in a one-cell column.
func cellValue(f frame.Field, raw any) (frame.Value, error) {
	if raw == nil {
		return frame.NullOf(f.Kind), nil
	}
	switch f.Kind {
	case frame.KindList:
		items, ok := raw.([]any)
		if !ok {
			return frame.Value{}, fmt.Errorf("%v is not an array", raw)
		}
		vals := make([]frame.Value, len(items))
		for i, it := range items {
			v, err := cellValue(*f.Elem, it)
			if err != nil {
				return frame.Value{}, err
			}
			vals[i] = v
		}
		tmp := frame.NewColumnFor(f, 1)
		tmp.AppendList(vals)
		return tmp.At(0), nil
	case frame.KindMap:
		obj, ok := raw.(map[string]any)
		pairs, ok2 := obj["$map"].([]any)
		if !ok || !ok2 {
			return frame.Value{}, fmt.Errorf("%v is not a {\"$map\": [...]}", raw)
		}
		keys := make([]frame.Value, len(pairs))
		vals := make([]frame.Value, len(pairs))
		for i, p := range pairs {
			kv := p.([]any)
			var err error
			if keys[i], err = cellValue(f.Elem.Child[0], kv[0]); err != nil {
				return frame.Value{}, err
			}
			if vals[i], err = cellValue(f.Elem.Child[1], kv[1]); err != nil {
				return frame.Value{}, err
			}
		}
		tmp := frame.NewColumnFor(f, 1)
		tmp.AppendMap(keys, vals)
		return tmp.At(0), nil
	case frame.KindStruct:
		obj, ok := raw.(map[string]any)
		if !ok {
			return frame.Value{}, fmt.Errorf("%v is not an object", raw)
		}
		vals := make([]frame.Value, len(f.Child))
		for i, cf := range f.Child {
			v, err := cellValue(cf, obj[cf.Name])
			if err != nil {
				return frame.Value{}, err
			}
			vals[i] = v
		}
		tmp := frame.NewColumnFor(f, 1)
		if err := tmp.AppendStruct(vals); err != nil {
			return frame.Value{}, err
		}
		return tmp.At(0), nil
	case frame.KindInt:
		if n, ok := raw.(json.Number); ok {
			if i, err := n.Int64(); err == nil {
				return frame.Int(i), nil
			}
		}
	case frame.KindFloat:
		if n, ok := raw.(json.Number); ok {
			if x, err := n.Float64(); err == nil {
				return frame.Float(x), nil
			}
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
	return frame.Value{}, fmt.Errorf("%v is not a %s", raw, f.Kind)
}
