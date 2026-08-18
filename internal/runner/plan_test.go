package runner

import (
	"testing"

	"github.com/xogtatech/etl-engine-go/internal/contract"
	"github.com/xogtatech/etl-engine-go/internal/frame"
	"github.com/xogtatech/etl-engine-go/internal/guards"
	"github.com/xogtatech/etl-engine-go/internal/quality"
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

func mustPlan(t *testing.T, d *contract.Document, dryRun bool) plan {
	t.Helper()
	p, err := planRun(d, dryRun)
	if err != nil {
		t.Fatalf("planning: %v", err)
	}
	return p
}

// The default shape has to stream end to end, or none of this is worth having.
func TestTheOrdinaryPipelineStreamsThroughout(t *testing.T) {
	p := mustPlan(t, doc(nil), false)
	for _, n := range []string{"orders", "customers", "joined"} {
		if p.materialise[n] {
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
			if !p.materialise[c.want] {
				t.Errorf("%q streamed, but %s", c.want, c.name)
			}
		})
	}

	// A dry run reports row counts without writing, so it needs the whole thing.
	if p := mustPlan(t, doc(nil), true); !p.materialise["joined"] {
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
		got := p.schema[name]
		if len(got) != len(fields) {
			t.Errorf("%s: %d columns, want %d (%v)", name, len(got), len(fields), got)
			continue
		}
		for i := range fields {
			if got[i] != fields[i] {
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
	_, err := planRun(doc(func(d *contract.Document) {
		d.Pipeline.Blocks[0].Columns = append(d.Pipeline.Blocks[0].Columns,
			contract.Column{Name: "email", Type: "string", Keep: true})
		d.Pipeline.Blocks[1].Columns = append(d.Pipeline.Blocks[1].Columns,
			contract.Column{Name: "email", Type: "string", Keep: true})
	}), false)
	if err == nil {
		t.Fatal("a join producing two columns named `email` was planned without complaint")
	}

	// And a join naming a key that neither side has.
	if _, err := planRun(doc(func(d *contract.Document) {
		d.Pipeline.Joins[0].Using = []string{"nope"}
	}), false); err == nil {
		t.Fatal("a join on a column that does not exist was planned without complaint")
	}
}
