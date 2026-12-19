// Package lineage names what a pipeline reads and writes.
//
// The names are the point. A dataset URI here is the identity a dataset has
// everywhere else — in the estate's lineage records, and in the UI's
// project-wide graph, where one pipeline's output is matched against
// another's input by string equality. Two spellings of the same table are two
// datasets, and the graph silently comes apart into disconnected halves, so
// this is the single place the spelling is decided.
package lineage

import (
	"fmt"
	"sort"

	"github.com/xogtatech/artio-etl/internal/contract"
)

// Edges is one pipeline's inputs and outputs.
type Edges struct {
	Inputs  []string `json:"inputs"`
	Outputs []string `json:"outputs"`
	Job     string   `json:"job"`
}

// SourceDataset names what a block reads.
//
// A table in a catalog is named by catalog and table, because that is what
// identifies it to every engine that can reach it. Everything else is named
// by the connection it came through: a JDBC table is only identifiable
// alongside the database it lives in, and the connection name is what the
// document carries instead of a host — a URL or a password must never end up
// in a lineage record.
func SourceDataset(s contract.Source) string {
	switch s.Kind {
	case "iceberg", "delta":
		return fmt.Sprintf("%s://%s/%s", s.Kind, s.Catalog, s.Table)
	default:
		name := s.Table
		if s.Mode == "sql" {
			// A query has no table to name, and naming the SQL would make
			// every edit a different dataset.
			name = "(query)"
		}

		return fmt.Sprintf("%s:%s/%s", s.Kind, s.Connection, name)
	}
}

// TargetDataset names what a target writes.
//
// A target with no catalog is landed output — files under the run's warehouse
// directory, in whatever format the run was given. It has no catalog to name
// and the warehouse is a flag rather than part of the document, so it is named
// as landed and nothing is invented. The older spelling built the same string
// unconditionally and produced ":///sales.orders" for these, which is not a
// name: every landed target in the estate collided on the empty catalog.
func TargetDataset(t contract.Target) string {
	if t.Deliver != nil {
		// A delivery leaves the lake: named by its connection and
		// destination, never a host.
		return fmt.Sprintf("deliver-%s://%s/%s", t.Deliver.Kind, t.Deliver.Connection, t.Deliver.Destination())
	}
	if t.Catalog == "" {
		return "landed:/" + t.Table
	}

	return fmt.Sprintf("%s://%s/%s", t.Format, t.Catalog, t.Table)
}

// Of returns one document's edges.
func Of(doc *contract.Document) Edges {
	e := Edges{Job: doc.Pipeline.Name, Inputs: []string{}, Outputs: []string{}}
	for _, b := range doc.Pipeline.Blocks {
		e.Inputs = append(e.Inputs, SourceDataset(b.Source))
	}
	for _, t := range doc.Pipeline.Targets {
		e.Outputs = append(e.Outputs, TargetDataset(t))
	}

	return e
}

// Graph is the lineage of several pipelines together, which is the only form
// in which "who else reads this table" is a question that can be asked.
type Graph struct {
	Pipelines []Edges `json:"pipelines"`
}

// Across returns the graph of the given documents, ordered by pipeline name so
// the output is stable enough to commit as a fixture.
func Across(docs []*contract.Document) Graph {
	g := Graph{Pipelines: make([]Edges, 0, len(docs))}
	for _, doc := range docs {
		g.Pipelines = append(g.Pipelines, Of(doc))
	}
	sort.Slice(g.Pipelines, func(i, j int) bool { return g.Pipelines[i].Job < g.Pipelines[j].Job })

	return g
}
