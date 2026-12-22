package runner

import (
	"fmt"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/guards"
)

// withDefaults is the launch's parameters over the document's declared
// defaults. A supplied value always wins; a declared parameter with neither is
// simply absent, and a placeholder naming it fails with MISSING_PARAMETER.
func withDefaults(declared []contract.Parameter, supplied guards.Params) guards.Params {
	out := guards.Params{}
	for _, p := range declared {
		if p.Default != nil {
			out[p.Name] = *p.Default
		}
	}
	for k, v := range supplied {
		out[k] = v
	}
	return out
}

// expandDocument resolves every ${name} in block filters, source snapshot
// ids and targets' overwrite filters from params. Blocks that change are copied, so the document the caller
// holds still reads as it was written.
func expandDocument(doc *contract.Document, params guards.Params) (*contract.Document, error) {
	out := *doc
	// A filter's placeholder is a value of its declared type, never filter
	// text (guards.ExpandFilter): a value cannot add a column, an operator or
	// a comment to the predicate the engine compiles.
	types := map[string]string{}
	for _, p := range doc.Pipeline.Parameters {
		types[p.Name] = p.Type
	}
	blocks := make([]contract.Block, len(doc.Pipeline.Blocks))
	copy(blocks, doc.Pipeline.Blocks)
	for i := range blocks {
		b := &blocks[i]
		if len(b.Filters) > 0 {
			filters := make([]string, len(b.Filters))
			for j, f := range b.Filters {
				x, err := guards.ExpandFilter(f, params, types)
				if err != nil {
					return nil, fmt.Errorf("block %s: %w", b.Name, err)
				}
				filters[j] = x
			}
			b.Filters = filters
		}
		if b.Source.SnapshotID != "" {
			x, err := guards.Expand(b.Source.SnapshotID, params)
			if err != nil {
				return nil, fmt.Errorf("block %s: %w", b.Name, err)
			}
			b.Source.SnapshotID = x
		}
	}
	out.Pipeline.Blocks = blocks
	// An overwriteFilter is written in either engine's spelling: a bare
	// placeholder becomes a literal of the parameter's declared type, as the
	// PySpark engine renders it, and a quoted one is substituted as text.
	targetsOut := make([]contract.Target, len(doc.Pipeline.Targets))
	copy(targetsOut, doc.Pipeline.Targets)
	for i := range targetsOut {
		t := &targetsOut[i]
		// A delivery's file path may name a run parameter, as
		// chargebacks/${business_date}.csv does. Its expansion is checked
		// again when the delivery opens: a value could carry a .. element.
		if t.Deliver != nil && t.Deliver.Path != "" {
			d := *t.Deliver
			x, err := guards.Expand(d.Path, params)
			if err != nil {
				return nil, fmt.Errorf("target %s: deliver.path: %w", t.Block, err)
			}
			d.Path = x
			t.Deliver = &d
		}
		if t.Load.OverwriteFilter != "" {
			x, err := guards.ExpandFilter(t.Load.OverwriteFilter, params, types)
			if err != nil {
				return nil, fmt.Errorf("target %s: overwriteFilter: %w", t.Block, err)
			}
			t.Load.OverwriteFilter = x
		}
	}
	out.Pipeline.Targets = targetsOut
	return &out, nil
}
