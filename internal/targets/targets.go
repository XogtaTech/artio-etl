// Package targets writes a finished frame out and records what it wrote.
//
// The Go engine deliberately stops at landed files plus a manifest. Committing
// those files into a governed Iceberg or Delta table is `pushparq`'s job, which
// already does it without a JVM: an Iceberg AddDataFilesByPath snapshot for an
// append, or a copy-on-write ReplaceDataFilesByPath update for an upsert.
// Reimplementing that here would duplicate a component that exists and is
// already trusted.
//
// So a target in this engine means: write the data where the table can reach it,
// and emit a manifest precise enough for the commit step to be mechanical.
package targets

import (
	"fmt"

	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/memory"
)

// Written records one target's output.
type Written struct {
	Table    string   `json:"table"`
	Format   string   `json:"format"`
	Mode     string   `json:"mode"`
	Files    []string `json:"files"`
	RowCount int      `json:"rowCount"`
	Bytes    int64    `json:"bytes"`
	// Snapshot is the Iceberg snapshot a write committed, when the target
	// is a table and the caller looked it up; zero otherwise.
	Snapshot int64 `json:"snapshot,omitempty"`
}

// Options controls where output lands.
type Options struct {
	// Warehouse is the catalog's root; a table name becomes a directory under it.
	Warehouse string
	// Format is "csv", "jsonl" or "parquet". All three stream: see Writer.
	Format string
	// Budget bounds the bytes of the batches waiting for parallel writers
	// (see byteGate). The zero value is unbounded.
	Budget memory.Budget
}

// CheckFormat refuses a file format the writers do not produce. The empty
// format is csv. An unknown one used to fall through to the csv encoder and
// land a CSV file whose extension was the unknown name (part-1.iceberg).
func CheckFormat(format string) error {
	switch format {
	case "", "csv", "jsonl", "parquet":
		return nil
	}
	return fmt.Errorf("INVALID_TARGET: %q is not a file format; it is csv, jsonl or parquet (an iceberg table is written through its catalog)", format)
}

// Write lands a frame and returns what it wrote.
//
// It is the streaming writer with one batch, so the materialised and streaming
// paths cannot drift apart in what they produce — a CSV header, a Parquet
// schema or a null's rendering is decided in exactly one place.
func Write(f *frame.Frame, table, mode string, opts Options) (*Written, error) {
	if err := CheckFormat(opts.Format); err != nil {
		return nil, err
	}
	return WriteStream(frame.Of(f), f.Fields, table, mode, opts)
}
