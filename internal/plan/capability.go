package plan

// Capability checking: refuse loudly rather than compute something plausible.
//
// This engine implements part of the contract, and the part it does not
// implement is not inert — a `scd2` load mode that is silently treated as an
// overwrite produces a table that looks right, has the right row count, and is
// wrong. A quality gate that is skipped writes rows that should have been
// routed to a dead-letter table. Both would pass a row-count comparison.
//
// So every document is checked against what the engine can actually honour
// before a single row is read, and anything unsupported stops the run with a
// typed error naming the feature and where it appears. The rule: this engine
// may be incomplete, never quietly wrong.

import (
	"fmt"
	"strings"

	"github.com/xogtatech/artio-etl/internal/aggregate"
	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/joins"
	"github.com/xogtatech/artio-etl/internal/sources"
	"github.com/xogtatech/artio-etl/internal/transforms"
)

// supportedLoadModes are the write modes this engine honours end to end on
// a file target. A catalog (iceberg) target also honours scd2: the
// historized merge, whose contract block loadScd2 now names the deleted
// flag it needs.
var supportedLoadModes = map[string]bool{"overwrite": true, "append": true}

// supportedCatalogLoadModes are the modes an iceberg target honours.
var supportedCatalogLoadModes = map[string]bool{"overwrite": true, "append": true, "scd2": true}

// supportedSourceKinds are the sources it can read.
// A "file" source is further limited to what sources.CheckFileSource accepts:
// an ebcdic file read through a copybook.
var supportedSourceKinds = map[string]bool{"jdbc": true, "odbc": true, "iceberg": true, "cdc": true, "file": true}

// Unsupported is the list of contract features a document needs that this
// engine does not implement.
type Unsupported struct {
	Items []string
}

// Error names every unsupported feature. The typed code lives on the Failure
// the runner builds, so it is not repeated here.
func (u *Unsupported) Error() string {
	return "this engine cannot honour " + strings.Join(u.Items, "; ") +
		" — run this pipeline on the PySpark engine"
}

// Check reports everything in the document this engine cannot honour.
//
// It returns them all at once rather than the first, because a caller deciding
// which engine to route a job to wants the whole list, not one item per attempt.
func Check(doc *contract.Document) error {
	var bad []string

	for i, b := range doc.Pipeline.Blocks {
		where := fmt.Sprintf("/pipeline/blocks/%d", i)
		if !supportedSourceKinds[b.Source.Kind] {
			bad = append(bad, fmt.Sprintf("source kind %q at %s", b.Source.Kind, where))
		} else if b.Source.Kind == "file" {
			if err := sources.CheckFileSource(b.Source); err != nil {
				bad = append(bad, fmt.Sprintf("%v at %s/source", err, where))
			}
		}
		for j, c := range b.Columns {
			if c.Transform == nil {
				continue
			}
			if !transforms.Known(c.Transform.Fn) {
				item := fmt.Sprintf("transform %q at %s/columns/%d", c.Transform.Fn, where, j)
				if why, ok := transforms.Refused(c.Transform.Fn); ok {
					item += fmt.Sprintf(" (%s is not supported: %s)", c.Transform.Fn, why)
				}
				bad = append(bad, item)
				continue
			}
			// The window clause and the window functions are two halves of
			// one feature: an OVER on a scalar function means nothing, and a
			// window function without its OVER has no position to answer
			// from. Either half alone is refused here rather than discovered
			// mid-run.
			switch {
			case c.Transform.Window != nil && !transforms.WindowKnown(c.Transform.Fn):
				bad = append(bad, fmt.Sprintf(
					"window clause on non-window function %q at %s/columns/%d",
					c.Transform.Fn, where, j))
			case c.Transform.Window == nil && transforms.WindowKnown(c.Transform.Fn):
				bad = append(bad, fmt.Sprintf(
					"window function %q without a window clause at %s/columns/%d",
					c.Transform.Fn, where, j))
			}
		}
	}

	for i, j := range doc.Pipeline.Joins {
		where := fmt.Sprintf("/pipeline/joins/%d", i)
		if !joins.Valid(joins.Type(j.Type)) {
			bad = append(bad, fmt.Sprintf("join type %q at %s", j.Type, where))
		}
		for k, a := range j.Aggregates {
			if !aggregate.Supported[a.Fn] {
				bad = append(bad, fmt.Sprintf("aggregate %q at %s/aggregates/%d", a.Fn, where, k))
			}
		}
	}

	for i, t := range doc.Pipeline.Targets {
		where := fmt.Sprintf("/pipeline/targets/%d", i)
		if t.IsDelivery() {
			// The contract has checked its kind and mode; the delivery
			// writers cover all of them.
			continue
		}
		if t.Catalog != "" || t.Format == "iceberg" {
			// A cdc load is a stream's merge; only `serve` runs one, and
			// the contract has already tied it to a cdc block.
			if t.Load.Mode == "cdc" && doc.HasCDC() {
				continue
			}
			if !supportedCatalogLoadModes[t.Load.Mode] {
				bad = append(bad, fmt.Sprintf("load mode %q on an iceberg target at %s", t.Load.Mode, where))
			}
			continue
		}
		if !supportedLoadModes[t.Load.Mode] {
			// The important one: writing the frame plainly would look like
			// success.
			//
			// The reason has moved, though, and the old one is worth not
			// repeating. scd2 and cdc no longer wait on MERGE semantics —
			// internal/targets implements close-and-insert over Iceberg both
			// ways, with soft deletes and history that survives compaction
			// (ADR 0002). What they wait on is the contract: `loadScd2` sets
			// additionalProperties:false and has no `deletedFlag`, so a
			// document cannot name the column a historized merge requires.
			// That is a change to the shared schema, not to this engine.
			bad = append(bad, fmt.Sprintf("load mode %q at %s", t.Load.Mode, where))
		}
	}

	if len(bad) > 0 {
		return &Unsupported{Items: bad}
	}
	return nil
}
