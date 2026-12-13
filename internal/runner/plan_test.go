package runner

import (
	"reflect"
	"strings"

	"github.com/xogtatech/artio-etl/internal/plan"

	"runtime"
	"testing"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/guards"
	"github.com/xogtatech/artio-etl/internal/quality"
)

func cols(names ...string) []contract.Column {
	out := make([]contract.Column, len(names))
	for i, n := range names {
		out[i] = contract.Column{Name: n, Type: "bigint", Keep: true}
	}
	return out
}

// doc builds a two-block, one-join, one-target pipeline, the shape everything
// below varies.
func doc(mutate func(*contract.Document)) *contract.Document {
	d := &contract.Document{Pipeline: contract.Pipeline{
		Name: "p",
		Blocks: []contract.Block{
			{Name: "orders", Columns: cols("order_id", "cust_id")},
			{Name: "customers", Columns: cols("cust_id")},
		},
		Joins: []contract.Join{
			{Name: "joined", Left: "orders", Right: "customers", Type: "inner", Using: []string{"cust_id"}},
		},
		Targets: []contract.Target{{Block: "joined", Table: "out"}},
	}}
	if mutate != nil {
		mutate(d)
	}
	return d
}

func mustPlan(t *testing.T, d *contract.Document, dryRun bool) plan.Plan {
	t.Helper()
	p, err := plan.Build(d, dryRun)
	if err != nil {
		t.Fatalf("planning: %v", err)
	}
	return p
}

// The default shape has to stream end to end, or none of this is worth having.
func TestTheOrdinaryPipelineStreamsThroughout(t *testing.T) {
	p := mustPlan(t, doc(nil), false)
	for _, n := range []string{"orders", "customers", "joined"} {
		if p.Materialise[n] {
			t.Errorf("%q was materialised in a pipeline that has no reason to", n)
		}
	}
}

// The rules, each stated as the reason it exists.
func TestWhatForcesANodeToBeMaterialised(t *testing.T) {
	cases := []struct {
		name   string
		want   string
		mutate func(*contract.Document)
	}{
		{
			// A guard is evaluated before the node it counts is consumed, and a
			// stream does not know its own size until afterwards.
			name: "a rowCount guard names it",
			want: "orders",
			mutate: func(d *contract.Document) {
				d.Pipeline.Targets[0].When = &guards.Guard{
					Kind: "rowCount", Dataframe: "orders", Operator: "greaterThan", Value: 0,
				}
			},
		},
		{
			// A stream can be handed to one consumer; the second would find it
			// already drained.
			name: "two things read it",
			want: "orders",
			mutate: func(d *contract.Document) {
				d.Pipeline.Joins = append(d.Pipeline.Joins, contract.Join{
					Name: "second", Left: "orders", Right: "customers",
					Type: "left", Using: []string{"cust_id"},
				})
				d.Pipeline.Targets = append(d.Pipeline.Targets,
					contract.Target{Block: "second", Table: "out2"})
			},
		},
		{
			// Nothing reads it, so nothing would close the cursor it holds.
			name: "nothing reads it",
			want: "spare",
			mutate: func(d *contract.Document) {
				d.Pipeline.Blocks = append(d.Pipeline.Blocks,
					contract.Block{Name: "spare", Columns: cols("x")})
			},
		},
		{
			// A full join owes the build rows nothing matched, which is not
			// knowable until the last probe row.
			name:   "it feeds a join type with no streaming form",
			want:   "orders",
			mutate: func(d *contract.Document) { d.Pipeline.Joins[0].Type = "full" },
		},
		{
			// Uniqueness and a failing fraction are questions about the whole
			// dataset.
			name: "its target has a quality gate",
			want: "joined",
			mutate: func(d *contract.Document) {
				d.Pipeline.Targets[0].Quality = &quality.Spec{}
			},
		},
		{
			// An aggregate cannot emit its first row until it has seen the last.
			name: "it groups",
			want: "joined",
			mutate: func(d *contract.Document) {
				d.Pipeline.Joins[0].GroupBy = []string{"cust_id"}
			},
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			p := mustPlan(t, doc(c.mutate), false)
			if !p.Materialise[c.want] {
				t.Errorf("%q streamed, but %s", c.want, c.name)
			}
		})
	}

	// A dry run reports row counts without writing, so it needs the whole thing.
	if p := mustPlan(t, doc(nil), true); !p.Materialise["joined"] {
		t.Error("a dry run streamed its target's input")
	}
}

// The schema of every node comes from the document, before anything is opened.
func TestTheWholePipelineSchemaIsKnownBeforeReading(t *testing.T) {
	p := mustPlan(t, doc(func(d *contract.Document) {
		d.Pipeline.Blocks[1].Columns = append(d.Pipeline.Blocks[1].Columns,
			contract.Column{Name: "email", Type: "string", Keep: true})
	}), false)

	want := map[string][]frame.Field{
		"orders": {
			{Name: "order_id", Kind: frame.KindInt},
			{Name: "cust_id", Kind: frame.KindInt},
		},
		"customers": {
			{Name: "cust_id", Kind: frame.KindInt},
			{Name: "email", Kind: frame.KindString},
		},
		// USING semantics: the key is emitted once, from the left.
		"joined": {
			{Name: "order_id", Kind: frame.KindInt},
			{Name: "cust_id", Kind: frame.KindInt},
			{Name: "email", Kind: frame.KindString},
		},
	}
	for name, fields := range want {
		got := p.Schema[name]
		if len(got) != len(fields) {
			t.Errorf("%s: %d columns, want %d (%v)", name, len(got), len(fields), got)
			continue
		}
		for i := range fields {
			if !reflect.DeepEqual(got[i], fields[i]) {
				t.Errorf("%s column %d: %v, want %v", name, i, got[i], fields[i])
			}
		}
	}
}

// A schema that cannot exist is a refusal, and it happens before a database is
// opened rather than part-way through reading one.
func TestASchemaErrorIsRefusedBeforeAnythingIsOpened(t *testing.T) {
	// Both sides carry `email`, and the join key is `cust_id`, so `email`
	// arrives twice with nothing to collapse it.
	_, err := plan.Build(doc(func(d *contract.Document) {
		d.Pipeline.Blocks[0].Columns = append(d.Pipeline.Blocks[0].Columns,
			contract.Column{Name: "email", Type: "string", Keep: true})
		d.Pipeline.Blocks[1].Columns = append(d.Pipeline.Blocks[1].Columns,
			contract.Column{Name: "email", Type: "string", Keep: true})
	}), false)
	if err == nil {
		t.Fatal("a join producing two columns named `email` was planned without complaint")
	}

	// And a join naming a key that neither side has.
	if _, err := plan.Build(doc(func(d *contract.Document) {
		d.Pipeline.Joins[0].Using = []string{"nope"}
	}), false); err == nil {
		t.Fatal("a join on a column that does not exist was planned without complaint")
	}
}

// A grouped join is held whole, because an aggregate cannot emit before it has
// seen the last row — but its shape is still a property of the document: the
// group keys keep their type and each aggregate takes the type its function
// produces.
func TestAGroupedJoinsSchemaIsDerivedToo(t *testing.T) {
	p := mustPlan(t, doc(func(d *contract.Document) {
		d.Pipeline.Blocks[0].Columns = append(d.Pipeline.Blocks[0].Columns,
			contract.Column{Name: "amount", Type: "double", Keep: true},
			contract.Column{Name: "region", Type: "string", Keep: true})
		d.Pipeline.Joins[0].GroupBy = []string{"region"}
		d.Pipeline.Joins[0].Aggregates = []contract.Aggregate{
			{Column: "amount", Fn: "sum"},
			{Column: "amount", Fn: "count", Alias: "orders"},
			{Column: "amount", Fn: "max"},
		}
	}), false)

	if !p.Materialise["joined"] {
		t.Error("a grouped join streamed; an aggregate cannot emit before its last row")
	}

	want := []frame.Field{
		{Name: "region", Kind: frame.KindString},    // the key keeps its type
		{Name: "sum_amount", Kind: frame.KindFloat}, // sum widens to double
		{Name: "orders", Kind: frame.KindInt},       // count is a bigint, and aliased
		{Name: "max_amount", Kind: frame.KindFloat}, // min and max keep the column's type
	}
	got := p.Schema["joined"]
	if len(got) != len(want) {
		t.Fatalf("grouped schema is %v, want %v", got, want)
	}
	for i := range want {
		if !reflect.DeepEqual(got[i], want[i]) {
			t.Errorf("column %d is %v, want %v", i, got[i], want[i])
		}
	}
}

// An aggregate over a column the join does not produce is now caught before a
// database is opened, rather than after the join has already run.
func TestAGroupingThatCannotWorkIsRefusedAtPlanTime(t *testing.T) {
	for _, c := range []struct {
		name   string
		mutate func(*contract.Document)
	}{
		{"a group key that is not on the node", func(d *contract.Document) {
			d.Pipeline.Joins[0].GroupBy = []string{"nope"}
			d.Pipeline.Joins[0].Aggregates = []contract.Aggregate{{Column: "order_id", Fn: "count"}}
		}},
		{"an aggregate column that is not on the node", func(d *contract.Document) {
			d.Pipeline.Joins[0].GroupBy = []string{"cust_id"}
			d.Pipeline.Joins[0].Aggregates = []contract.Aggregate{{Column: "nope", Fn: "sum"}}
		}},
		{"an aggregate that is not registered", func(d *contract.Document) {
			d.Pipeline.Joins[0].GroupBy = []string{"cust_id"}
			d.Pipeline.Joins[0].Aggregates = []contract.Aggregate{{Column: "order_id", Fn: "percentile"}}
		}},
		{"an aggregate colliding with a group key", func(d *contract.Document) {
			d.Pipeline.Joins[0].GroupBy = []string{"cust_id"}
			d.Pipeline.Joins[0].Aggregates = []contract.Aggregate{
				{Column: "order_id", Fn: "count", Alias: "cust_id"}}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			if _, err := plan.Build(doc(c.mutate), false); err == nil {
				t.Errorf("%s was planned without complaint", c.name)
			}
		})
	}
}

// A grouped join feeding another node is the case that made this necessary
// rather than merely tidy: without the grouped node's schema, planning the node
// that reads it has nothing to work from.
func TestAGroupedJoinCanFeedAnotherJoin(t *testing.T) {
	p, err := plan.Build(doc(func(d *contract.Document) {
		d.Pipeline.Blocks[0].Columns = append(d.Pipeline.Blocks[0].Columns,
			contract.Column{Name: "amount", Type: "double", Keep: true})
		d.Pipeline.Joins[0].GroupBy = []string{"cust_id"}
		d.Pipeline.Joins[0].Aggregates = []contract.Aggregate{{Column: "amount", Fn: "sum"}}

		d.Pipeline.Blocks = append(d.Pipeline.Blocks,
			contract.Block{Name: "tiers", Columns: cols("cust_id")})
		d.Pipeline.Joins = append(d.Pipeline.Joins, contract.Join{
			Name: "tiered", Left: "joined", Right: "tiers",
			Type: "inner", Using: []string{"cust_id"},
		})
		d.Pipeline.Targets[0].Block = "tiered"
	}), false)
	if err != nil {
		t.Fatalf("a grouped join feeding another join could not be planned: %v", err)
	}

	want := []frame.Field{
		{Name: "cust_id", Kind: frame.KindInt},
		{Name: "sum_amount", Kind: frame.KindFloat},
	}
	got := p.Schema["tiered"]
	if len(got) != len(want) {
		t.Fatalf("downstream schema is %v, want %v", got, want)
	}
	for i := range want {
		if !reflect.DeepEqual(got[i], want[i]) {
			t.Errorf("column %d is %v, want %v", i, got[i], want[i])
		}
	}
}

// The worker budget has one way to be wrong, and dividing the cores by the
// joins finds it: with more joins than half the cores, integer arithmetic
// lands on one worker apiece, which measured 2.7x slower than two.
func TestTheJoinWorkerFloorHolds(t *testing.T) {
	cores := runtime.GOMAXPROCS(0)
	if cores < 4 {
		t.Skip("needs a few cores to tell the cases apart")
	}
	for _, stages := range []int{1, 2, cores, cores * 4} {
		if got := plan.WorkersPerJoin(stages); got < plan.MinJoinWorkers {
			t.Errorf("%d stages gave %d workers a join, below the floor of %d",
				stages, got, plan.MinJoinWorkers)
		}
	}
	// A single streaming join gets the machine, not a share of it.
	if got := plan.WorkersPerJoin(1); got != cores {
		t.Errorf("one stage gave %d workers, want all %d cores", got, cores)
	}
	// And nothing is ever provisioned more workers than the machine has cores.
	if got := plan.WorkersPerJoin(1); got > cores {
		t.Errorf("one stage gave %d workers on a %d-core machine", got, cores)
	}
}

// A filter on a column the block computes — a window rank or a transformed
// value — must stay in the engine. Pushed to the source under the source
// column's name it filters the wrong thing: `recency_rank = 1` over a rank on
// updated_at reached an Iceberg scan as `updated_at = 1` and read nothing,
// and the run reported success with zero rows.
func TestAFilterOnADerivedColumnIsNotPushedToTheSource(t *testing.T) {
	d := doc(func(d *contract.Document) {
		b := &d.Pipeline.Blocks[0]
		b.Columns = append(b.Columns,
			contract.Column{Name: "order_id", Type: "bigint", Alias: "recency_rank", Keep: true,
				Transform: &contract.Transform{Fn: "rank", Window: &contract.Window{
					PartitionBy: []string{"cust_id"},
					OrderBy:     []contract.WindowOrder{{Column: "order_id", Desc: true}},
				}}},
			contract.Column{Name: "cust_id", Type: "bigint", Alias: "cust_abs", Keep: true,
				Transform: &contract.Transform{Fn: "abs"}},
		)
		// The passthrough is the block's only reader, so its filters on plain
		// columns may reach the scan.
		d.Pipeline.Joins = []contract.Join{{
			Name: "latest", Left: b.Name, Type: "passthrough",
			Filters: []string{"recency_rank = 1", "cust_abs > 0", "cust_id > 0"},
		}}
		d.Pipeline.Targets = []contract.Target{{Block: "latest", Table: "out.latest", Load: contract.Load{Mode: "overwrite"}}}
	})
	pl, err := plan.Build(d, false)
	if err != nil {
		t.Fatal(err)
	}
	pushed := pl.Pushed[d.Pipeline.Blocks[0].Name]
	for _, clause := range pushed {
		if strings.Contains(clause, "recency_rank") || strings.Contains(clause, "cust_abs") ||
			strings.Contains(clause, "order_id") {
			t.Errorf("a predicate on a derived column was pushed to the source: %q", clause)
		}
	}
	found := false
	for _, clause := range pushed {
		if strings.Contains(clause, "cust_id") {
			found = true
		}
	}
	if !found {
		t.Errorf("the predicate on the plain column was not pushed; pushed = %v", pushed)
	}
}
