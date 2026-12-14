package window

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"testing"

	"github.com/xogtatech/artio-etl/internal/transforms"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// TestWindowMatchesSparkOracle replays testdata/window_spark_oracle.json, which
// scripts/spark_window_eval.py produced by running the same windows through
// Spark 4.2.0 (local, UTC) with no NULLS clause, so Spark's default null order
// (ASC nulls first, DESC nulls last) is what is verified. Twelve seeded datasets, 15 to 200 rows each, with
// ties in the order column, nulls in the order, value and partition columns,
// partitions of one row, a null partition, and a single all-rows partition; 180
// cases per dataset covering every window function in both directions, with and
// without PARTITION BY, and sum/avg/count/min/max with an ORDER BY (Spark's
// default RANGE UNBOUNDED PRECEDING..CURRENT ROW frame, peers sharing a value)
// and without one (the whole partition). All 2,160 case-answers matched when
// this was recorded; the script header explains how ties are kept deterministic.
func TestWindowMatchesSparkOracle(t *testing.T) {
	raw, err := os.ReadFile("testdata/window_spark_oracle.json")
	if err != nil {
		t.Skipf("no oracle file: %v", err)
	}
	var doc struct {
		Cases []struct {
			Fn    string
			Owner string
			Args  []any
			Part  []string
			Order [][]any
			SQL   string
		}
		Datasets []struct {
			Rows     []map[string]any
			Expected [][]any
		}
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	fields := []frame.Field{
		{Name: "id", Kind: frame.KindInt}, {Name: "g", Kind: frame.KindInt},
		{Name: "o", Kind: frame.KindInt}, {Name: "v", Kind: frame.KindInt},
		{Name: "f", Kind: frame.KindFloat}, {Name: "t", Kind: frame.KindString},
		{Name: "vc", Kind: frame.KindInt},
	}
	index := map[string]int{}
	for i, fl := range fields {
		index[fl.Name] = i
	}
	checked := 0
	for di, ds := range doc.Datasets {
		f := frame.NewSized(fields, len(ds.Rows))
		for _, row := range ds.Rows {
			for ci, fl := range fields {
				x := row[fl.Name]
				switch {
				case x == nil:
					f.Col(ci).AppendNull()
				case fl.Kind == frame.KindInt:
					f.Col(ci).Append(frame.Int(int64(x.(float64))))
				case fl.Kind == frame.KindFloat:
					f.Col(ci).Append(frame.Float(x.(float64)))
				default:
					f.Col(ci).Append(frame.Str(x.(string)))
				}
			}
		}
		for ci, c := range doc.Cases {
			w := Spec{PartitionBy: c.Part}
			for _, o := range c.Order {
				w.OrderBy = append(w.OrderBy, Order{Column: o[0].(string), Desc: o[1].(bool)})
			}
			call := transforms.Call{Fn: c.Fn}
			for _, a := range c.Args {
				call.Args = append(call.Args, transforms.Arg{Kind: transforms.ArgLiteral, Value: a})
			}
			got, err := Compute(call, w, index[c.Owner], f, index)
			if err != nil {
				t.Fatalf("dataset %d %s: %v", di, c.SQL, err)
			}
			for r, want := range ds.Expected[ci] {
				g := got[r]
				label := fmt.Sprintf("dataset %d row %d: %s", di, r, c.SQL)
				if want == nil {
					if !g.Null {
						t.Fatalf("%s = %v, Spark gives NULL", label, g)
					}
					continue
				}
				if g.Null {
					t.Fatalf("%s = NULL, Spark gives %v", label, want)
				}
				switch x := want.(type) {
				case string:
					if g.String() != x {
						t.Fatalf("%s = %q, Spark gives %q", label, g.String(), x)
					}
				case float64:
					gf, ok := g.AsFloat()
					if !ok || math.Abs(gf-x) > 1e-9*math.Max(1, math.Abs(x)) {
						t.Fatalf("%s = %v, Spark gives %v", label, g, x)
					}
				default:
					t.Fatalf("%s: unexpected oracle value %T", label, want)
				}
			}
			checked++
		}
	}
	t.Logf("%d window cases matched Spark", checked)
}
