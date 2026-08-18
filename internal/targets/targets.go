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
	"encoding/csv"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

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
	// Format is "csv" or "jsonl". Parquet is written by the parquet writer when
	// it is available; see writeParquet.
	Format string
}

// Write lands a frame and returns what it wrote.
func Write(f *frame.Frame, table, mode string, opts Options) (*Written, error) {
	dir := filepath.Join(opts.Warehouse, strings.ReplaceAll(table, ".", string(os.PathSeparator)))

	if mode == "overwrite" {
		// Overwrite replaces the data this engine previously landed for the
		// table. It never touches sibling directories.
		if err := os.RemoveAll(dir); err != nil {
			return nil, fmt.Errorf("WRITE_FAILED: %v", err)
		}
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("WRITE_FAILED: %v", err)
	}

	format := opts.Format
	if format == "" {
		format = "csv"
	}
	name := fmt.Sprintf("part-%d.%s", time.Now().UTC().UnixNano(), format)
	path := filepath.Join(dir, name)

	var err error
	switch format {
	case "jsonl":
		err = writeJSONL(f, path)
	case "parquet":
		err = writeParquet(f, path)
	default:
		err = writeCSV(f, path)
	}
	if err != nil {
		return nil, err
	}

	info, statErr := os.Stat(path)
	var size int64
	if statErr == nil {
		size = info.Size()
	}
	return &Written{
		Table:    table,
		Format:   format,
		Mode:     mode,
		Files:    []string{path},
		RowCount: f.NumRows(),
		Bytes:    size,
	}, nil
}

func writeCSV(f *frame.Frame, path string) error {
	fh, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("WRITE_FAILED: %v", err)
	}
	defer fh.Close()

	w := csv.NewWriter(fh)
	if err := w.Write(f.Names()); err != nil {
		return fmt.Errorf("WRITE_FAILED: %v", err)
	}
	for _, row := range f.Rows() {
		rec := make([]string, len(row))
		for i, v := range row {
			rec[i] = v.String()
		}
		if err := w.Write(rec); err != nil {
			return fmt.Errorf("WRITE_FAILED: %v", err)
		}
	}
	w.Flush()
	return w.Error()
}

// writeJSONL keeps a real null distinct from an empty string, which CSV cannot.
func writeJSONL(f *frame.Frame, path string) error {
	fh, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("WRITE_FAILED: %v", err)
	}
	defer fh.Close()

	enc := json.NewEncoder(fh)
	names := f.Names()
	for _, row := range f.Rows() {
		obj := make(map[string]any, len(row))
		for i, v := range row {
			if v.Null {
				obj[names[i]] = nil
				continue
			}
			switch v.Kind {
			case frame.KindInt:
				obj[names[i]] = v.I
			case frame.KindFloat:
				obj[names[i]] = v.F
			case frame.KindBool:
				obj[names[i]] = v.B
			default:
				obj[names[i]] = v.String()
			}
		}
		if err := enc.Encode(obj); err != nil {
			return fmt.Errorf("WRITE_FAILED: %v", err)
		}
	}
	return nil
}
