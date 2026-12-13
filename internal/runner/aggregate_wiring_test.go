package runner

import (
	"reflect"
	"strings"
	"testing"

	"github.com/xogtatech/artio-etl/internal/plan"

	"github.com/xogtatech/artio-etl/internal/execute"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// Every field a document sets on an aggregate must reach the package that
// executes it. A flag dropped in the copy is a DISTINCT the engine never saw.
func TestAggregateSpecCarriesEveryDeclaredField(t *testing.T) {
	got := execute.AggregateSpec(contract.Aggregate{
		Column: "amount", Fn: "max_by", Alias: "top",
		Args:        []contract.Arg{{Kind: "column", Value: "ts"}},
		Distinct:    true,
		WithinGroup: []string{"ts"},
	})
	if got.Column != "amount" || got.Fn != "max_by" || got.Alias != "top" || !got.Distinct ||
		!reflect.DeepEqual(got.WithinGroup, []string{"ts"}) ||
		len(got.Args) != 1 || got.Args[0].Kind != "column" || got.Args[0].Value != "ts" {
		t.Errorf("aggregateSpec dropped a field: %+v", got)
	}
}

// The new aggregates derive their schema at plan time, like the old ones, and
// a refusal (DISTINCT on min, WITHIN GROUP, a bad argument shape) surfaces
// there too, before any source is opened.
func TestNewAggregatesPlanWithTheirTypes(t *testing.T) {
	p := mustPlan(t, doc(func(d *contract.Document) {
		d.Pipeline.Blocks[0].Columns = append(d.Pipeline.Blocks[0].Columns,
			contract.Column{Name: "amount", Type: "bigint", Keep: true},
			contract.Column{Name: "flag", Type: "boolean", Keep: true},
			contract.Column{Name: "region", Type: "string", Keep: true})
		d.Pipeline.Joins[0].GroupBy = []string{"region"}
		d.Pipeline.Joins[0].Aggregates = []contract.Aggregate{
			{Column: "amount", Fn: "sum", Alias: "total"},
			{Column: "amount", Fn: "try_sum", Alias: "safe_total"},
			{Column: "amount", Fn: "count", Alias: "uniq", Distinct: true},
			{Column: "flag", Fn: "count_if", Alias: "flagged"},
			{Column: "region", Fn: "string_agg", Alias: "joined",
				Args: []contract.Arg{{Kind: "literal", Value: ","}}},
			{Column: "amount", Fn: "max_by", Alias: "best",
				Args: []contract.Arg{{Kind: "column", Value: "cust_id"}}},
		}
	}), false)
	want := map[string]frame.Kind{
		"total": frame.KindInt, "safe_total": frame.KindInt, "uniq": frame.KindInt,
		"flagged": frame.KindInt, "joined": frame.KindString, "best": frame.KindInt,
	}
	for _, f := range p.Schema["joined"][1:] {
		if want[f.Name] != f.Kind {
			t.Errorf("%s is %v, want %v", f.Name, f.Kind, want[f.Name])
		}
	}
}

func TestNewAggregateRefusalsSurfaceAtPlanTime(t *testing.T) {
	for _, c := range []struct {
		name string
		agg  contract.Aggregate
		want string
	}{
		{"min distinct", contract.Aggregate{Column: "order_id", Fn: "min", Distinct: true}, "DISTINCT_UNSUPPORTED"},
		{"within group", contract.Aggregate{Column: "order_id", Fn: "listagg", WithinGroup: []string{"order_id"}},
			"WITHIN_GROUP_UNSUPPORTED"},
		{"max_by needs an ordering", contract.Aggregate{Column: "order_id", Fn: "max_by"}, "WRONG_NUM_ARGS"},
	} {
		_, err := plan.Build(doc(func(d *contract.Document) {
			d.Pipeline.Joins[0].GroupBy = []string{"cust_id"}
			d.Pipeline.Joins[0].Aggregates = []contract.Aggregate{c.agg}
		}), false)
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v, want %s", c.name, err, c.want)
		}
	}
}
