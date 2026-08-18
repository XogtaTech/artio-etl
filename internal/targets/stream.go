package targets

import (
	"bufio"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow/array"
	arrowmem "github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"

	"github.com/xogtatech/etl-engine-go/internal/frame"
)

// Writer lands a stream of batches as one file.
//
// A target is the other end of the memory problem the join could not reach. A
// join that streams its output into a frame so the frame can be written has not
// bounded anything; the result is still whole in memory, and on the shapes in
// `docs/MEMORY.md` §5 the result was the largest thing in the run. So the
// writer takes batches, and the bytes leave the process as they are produced.
//
// The schema is fixed at Open rather than read from the first batch, because
// two of the three formats have to commit to it before any data is written — a
// CSV header, and a Parquet file schema.
type Writer struct {
	table  string
	mode   string
	format string
	path   string
	fields []frame.Field

	file *os.File
	buf  *bufio.Writer

	csv  *csv.Writer
	json *json.Encoder
	pq   *pqarrow.FileWriter

	names []string
	rows  int
	// row is reused across batches for the formats that render a row at a time.
	row []string
}

// bufferSize is the write buffer under the text formats. Parquet does its own
// buffering by row group.
const bufferSize = 256 << 10

// Open prepares a target for a stream of the given schema.
func Open(fields []frame.Field, table, mode string, opts Options) (*Writer, error) {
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
	path := filepath.Join(dir,
		fmt.Sprintf("part-%d.%s", time.Now().UTC().UnixNano(), format))

	fh, err := os.Create(path)
	if err != nil {
		return nil, fmt.Errorf("WRITE_FAILED: %v", err)
	}

	w := &Writer{
		table: table, mode: mode, format: format, path: path,
		fields: fields, file: fh,
		names: make([]string, len(fields)),
		row:   make([]string, len(fields)),
	}
	for i, fl := range fields {
		w.names[i] = fl.Name
	}

	switch format {
	case "parquet":
		schema := arrowSchemaOf(fields)
		props := parquet.NewWriterProperties(
			// Snappy is what the rest of the tooling reads by default and is
			// the cheapest codec that every Iceberg reader supports.
			parquet.WithCompression(compress.Codecs.Snappy),
		)
		pq, err := pqarrow.NewFileWriter(schema, fh, props, pqarrow.DefaultWriterProps())
		if err != nil {
			fh.Close()
			return nil, fmt.Errorf("WRITE_FAILED: %v", err)
		}
		w.pq = pq
	case "jsonl":
		w.buf = bufio.NewWriterSize(fh, bufferSize)
		w.json = json.NewEncoder(w.buf)
	default:
		w.buf = bufio.NewWriterSize(fh, bufferSize)
		w.csv = csv.NewWriter(w.buf)
		if err := w.csv.Write(w.names); err != nil {
			fh.Close()
			return nil, fmt.Errorf("WRITE_FAILED: %v", err)
		}
	}
	return w, nil
}

// Write lands one batch.
func (w *Writer) Write(f *frame.Frame) error {
	if f == nil || f.NumRows() == 0 {
		return nil
	}
	switch {
	case w.pq != nil:
		return w.writeParquetBatch(f)
	case w.json != nil:
		return w.writeJSONBatch(f)
	default:
		return w.writeCSVBatch(f)
	}
}

func (w *Writer) writeCSVBatch(f *frame.Frame) error {
	for _, row := range f.Rows() {
		for i := range row {
			w.row[i] = row[i].String()
		}
		if err := w.csv.Write(w.row); err != nil {
			return fmt.Errorf("WRITE_FAILED: %v", err)
		}
		w.rows++
	}
	return nil
}

// writeJSONBatch keeps a real null distinct from an empty string, which CSV
// cannot.
func (w *Writer) writeJSONBatch(f *frame.Frame) error {
	for _, row := range f.Rows() {
		obj := make(map[string]any, len(row))
		for i, v := range row {
			if v.Null {
				obj[w.names[i]] = nil
				continue
			}
			switch v.Kind {
			case frame.KindInt:
				obj[w.names[i]] = v.I
			case frame.KindFloat:
				obj[w.names[i]] = v.F
			case frame.KindBool:
				obj[w.names[i]] = v.B
			default:
				obj[w.names[i]] = v.String()
			}
		}
		if err := w.json.Encode(obj); err != nil {
			return fmt.Errorf("WRITE_FAILED: %v", err)
		}
		w.rows++
	}
	return nil
}

// writeParquetBatch lands a batch as one row group. Row groups are how Parquet
// is streamed; a reader sees one file either way.
func (w *Writer) writeParquetBatch(f *frame.Frame) error {
	schema := arrowSchemaOf(w.fields)
	b := array.NewRecordBuilder(arrowmem.NewGoAllocator(), schema)
	defer b.Release()

	for _, row := range f.Rows() {
		for i, v := range row {
			appendValue(b.Field(i), v, w.fields[i].Kind)
		}
	}
	rec := b.NewRecord()
	defer rec.Release()

	if err := w.pq.Write(rec); err != nil {
		return fmt.Errorf("WRITE_FAILED: %v", err)
	}
	w.rows += f.NumRows()
	return nil
}

// Close finishes the file and reports what was written.
func (w *Writer) Close() (*Written, error) {
	if w.file == nil {
		return nil, fmt.Errorf("WRITE_FAILED: writer is already closed")
	}
	file := w.file
	w.file = nil

	var closeErr error
	if w.pq != nil {
		// The Parquet writer owns the file once it has been handed one: its
		// Close writes the footer and closes the handle. Closing it again here
		// is not harmless — it reports "file already closed" and turns a
		// successful write into a failed one.
		closeErr = w.pq.Close()
	} else {
		if w.csv != nil {
			w.csv.Flush()
			closeErr = w.csv.Error()
		}
		if w.buf != nil && closeErr == nil {
			closeErr = w.buf.Flush()
		}
		if err := file.Close(); err != nil && closeErr == nil {
			closeErr = err
		}
	}
	if closeErr != nil {
		return nil, fmt.Errorf("WRITE_FAILED: %v", closeErr)
	}

	var size int64
	if info, err := os.Stat(w.path); err == nil {
		size = info.Size()
	}
	return &Written{
		Table:    w.table,
		Format:   w.format,
		Mode:     w.mode,
		Files:    []string{w.path},
		RowCount: w.rows,
		Bytes:    size,
	}, nil
}

// WriteStream lands a whole stream and reports what it wrote, holding one batch
// at a time.
func WriteStream(s frame.Stream, fields []frame.Field, table, mode string, opts Options) (*Written, error) {
	w, err := Open(fields, table, mode, opts)
	if err != nil {
		return nil, err
	}
	for batch, err := range s {
		if err != nil {
			w.Close()
			return nil, err
		}
		if err := w.Write(batch); err != nil {
			w.Close()
			return nil, err
		}
	}
	return w.Close()
}
