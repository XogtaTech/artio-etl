// Package targets writes a finished frame out and records what it wrote.
//
// The Go engine deliberately stops at landed files plus a manifest. Committing
// those files into a governed Iceberg or Delta table is `pushparq`'s job, which
// already does it without a JVM: an Iceberg AddFiles snapshot for an append, or
// a copy-on-write ReplaceDataFiles update for an upsert. Reimplementing that
// here would duplicate a component that exists and is already trusted.
//
// So a target in this engine means: write the data where the table can reach it,
// and emit a manifest precise enough for the commit step to be mechanical.
package targets

import (
	"github.com/xogtatech/etl-engine-go/internal/frame"
)

// Written records one target's output.
type Written struct {
	Table    string   `json:"table"`
	Format   string   `json:"format"`
	Mode     string   `json:"mode"`
	Files    []string `json:"files"`
	RowCount int      `json:"rowCount"`
	Bytes    int64    `json:"bytes"`
}

// Options controls where output lands.
type Options struct {
	// Warehouse is the catalog's root; a table name becomes a directory under it.
	Warehouse string
	// Format is "csv", "jsonl" or "parquet". All three stream: see Writer.
	Format string
}

// Write lands a frame and returns what it wrote.
//
// It is the streaming writer with one batch, so the materialised and streaming
// paths cannot drift apart in what they produce — a CSV header, a Parquet
// schema or a null's rendering is decided in exactly one place.
func Write(f *frame.Frame, table, mode string, opts Options) (*Written, error) {
	return WriteStream(frame.Of(f), f.Fields, table, mode, opts)
}
