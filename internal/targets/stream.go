package targets

import (
	"bufio"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/apache/arrow-go/v18/arrow/array"
	arrowmem "github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"

	"github.com/xogtatech/snook-etl/internal/frame"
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
	// Parquet accumulates batches into a row group rather than writing one per
	// batch: a batch is sized for the memory a pipeline holds, and a row group
	// is sized for the file a reader will later open. They are not the same
	// number, and tying them together makes a wide pipeline write a Parquet
	// file of hundreds of tiny row groups.
	arrow    *array.RecordBuilder
	rowGroup int
	buffered int

	names []string
	rows  int
	// row is reused across batches for the formats that render a row at a time.
	row []string
}

// partSeq numbers part files within a process so that writers opening at the
// same instant cannot choose the same name.
var partSeq uint64

// bufferSize is the write buffer under the text formats. Parquet does its own
// buffering by row group.
const bufferSize = 256 << 10

// RowGroupBytes is roughly what one Parquet row group should weigh. The row
// count follows from the schema, for the same reason a batch's does: a fixed
// count is a different size for every table.
//
// The bounds are a reader's concern rather than a writer's. Too few rows in a
// group and the file is mostly footer, its statistics useless for pruning; too
// many and the writer holds the whole group before it can flush.
const (
	RowGroupBytes   = 32 << 20
	MinRowGroupRows = 1024
	MaxRowGroupRows = 262144
)

// rowGroupRowsFor is how many rows of this schema make a row group.
func rowGroupRowsFor(fields []frame.Field) int {
	rowBytes := frame.RowBytes(fields)
	if rowBytes < 1 {
		rowBytes = 1
	}
	n := RowGroupBytes / rowBytes
	if n < MinRowGroupRows {
		return MinRowGroupRows
	}
	if n > MaxRowGroupRows {
		return MaxRowGroupRows
	}
	return int(n)
}

// targetDir is where a table's part files live: one directory per table,
// dotted names split into nested directories.
func targetDir(opts Options, table string) string {
	return filepath.Join(opts.Warehouse, strings.ReplaceAll(table, ".", string(os.PathSeparator)))
}

// newStagingDir creates a private directory for an overwrite's part files.
//
// The data being replaced is not touched until the replacement is complete.
// Deleting the table directory up front meant a mid-stream failure left the
// table partial or empty exactly where good data stood — and a retry-based
// scheduler makes that failure a matter of time, not chance.
func newStagingDir(opts Options, table string) (string, error) {
	name := fmt.Sprintf("%s-%d-%d",
		strings.ReplaceAll(table, ".", "_"),
		time.Now().UTC().UnixNano(), atomic.AddUint64(&partSeq, 1))
	// 0700. A staging directory holds a table that is half written: rows
	// already flushed, the rest still coming, and no promotion yet to say the
	// contents are the answer. A reader who finds it gets a partial table with
	// nothing marking it partial, which is worse than not finding it.
	//
	// The promoted warehouse below stays 0755/0644 deliberately — see the
	// comment on promote — because a filesystem warehouse is a shared read
	// surface and Spark or DuckDB reading it may not be this uid.
	dir := filepath.Join(opts.Warehouse, ".staging", name)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", fmt.Errorf("WRITE_FAILED: %v", err)
	}
	return dir, nil
}

// promote swaps a staged table directory into its final home.
//
// The old data moves aside first and is removed only once the new data is in
// place, so an interruption between the two renames leaves the previous
// version rather than nothing at all.
//
// The removal used to be a `defer`, which made that claim true for a crash —
// where a deferred call never runs — and false for the more likely failure,
// an error. A returned error runs deferred calls: the second rename failing
// (a full disk, a permission, a staging directory across a device boundary)
// deleted the only remaining copy of the table on its way out. The table was
// then gone, not stale.
//
// So: delete only after success, and on failure put the previous version
// back. If it cannot be put back, the backup is deliberately left on disk and
// its path named in the error — a stray directory an operator can rename is a
// far better outcome than a tidy one with no data in it.
// The promoted warehouse is world-readable on purpose, and this is the note
// that says so rather than leaving it to be inferred from a mode.
//
// A local-filesystem warehouse exists to be read by something else — Spark,
// DuckDB, a notebook — and that reader is often not the uid that wrote it. So
// the tables land 0755/0644 as any published dataset would. What that means
// is that a filesystem warehouse is a shared read surface: on a host with
// other users, protect it with the directory it sits in, or use an object
// store, where the catalog's own credentials are the boundary.
//
// The staging directory is 0700 because a half-written table is not that.
func promote(staging, final string) error {
	if err := os.MkdirAll(filepath.Dir(final), 0o755); err != nil {
		return fmt.Errorf("WRITE_FAILED: %v", err)
	}
	trash := fmt.Sprintf("%s.replaced-%d-%d", final,
		time.Now().UTC().UnixNano(), atomic.AddUint64(&partSeq, 1))

	movedAside := false
	if _, err := os.Lstat(final); err == nil {
		if err := os.Rename(final, trash); err != nil {
			return fmt.Errorf("WRITE_FAILED: %v", err)
		}
		movedAside = true
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("WRITE_FAILED: %v", err)
	}

	if err := os.Rename(staging, final); err != nil {
		if movedAside {
			if back := os.Rename(trash, final); back != nil {
				return fmt.Errorf(
					"WRITE_FAILED: %v; the previous table could not be restored either (%v) "+
						"and is at %s", err, back, trash)
			}
		}

		return fmt.Errorf("WRITE_FAILED: %v", err)
	}

	if movedAside {
		// Best effort: the new data is in place, and a leftover directory is
		// not a reason to report a successful write as failed.
		_ = os.RemoveAll(trash)
	}

	return nil
}

// relink points a manifest at the files' final home after the staging
// directory they were written into was renamed.
func relink(files []string, from, to string) []string {
	out := make([]string, len(files))
	for i, f := range files {
		rel, err := filepath.Rel(from, f)
		if err != nil {
			out[i] = f
			continue
		}
		out[i] = filepath.Join(to, rel)
	}
	return out
}

// Open prepares a target for a stream of the given schema.
//
// Nothing here deletes anything, including on overwrite: the staged-swap in
// WriteStream and WriteStreamParallel owns that, once the whole stream has
// landed.
func Open(fields []frame.Field, table, mode string, opts Options) (*Writer, error) {
	return openWriter(fields, table, targetDir(opts, table), mode, opts)
}

func openWriter(fields []frame.Field, table, dir, mode string, opts Options) (*Writer, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("WRITE_FAILED: %v", err)
	}

	format := opts.Format
	if format == "" {
		format = "csv"
	}
	// The sequence number is what makes several writers safe: a nanosecond is
	// not fine enough to separate files opened in the same instant.
	path := filepath.Join(dir, fmt.Sprintf("part-%d-%05d.%s",
		time.Now().UTC().UnixNano(), atomic.AddUint64(&partSeq, 1), format))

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
		w.arrow = array.NewRecordBuilder(arrowmem.NewGoAllocator(), schema)
		w.rowGroup = rowGroupRowsFor(fields)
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

// jsonValueOf renders a value the way a JSON document wants it: containers
// as native arrays and objects (not strings that happen to contain JSON),
// scalars as their own types, nulls as nil.
func jsonValueOf(v frame.Value) any {
	if v.Null {
		return nil
	}
	switch v.Kind {
	case frame.KindInt:
		return v.I
	case frame.KindFloat:
		return v.F
	case frame.KindBool:
		return v.B
	case frame.KindList:
		out := make([]any, 0, v.ListLen())
		for i := 0; i < v.ListLen(); i++ {
			out = append(out, jsonValueOf(v.ListAt(i)))
		}
		return out
	case frame.KindMap:
		out := make(map[string]any, v.MapLen())
		for i := 0; i < v.MapLen(); i++ {
			// The entry at i, taken by position. Rendering walked the entries
			// and then looked each key up again, so every key was written
			// with whichever entry MapGet's equality matched first — the first
			// one, for a map keyed by a date or a timestamp.
			out[v.MapKey(i).String()] = jsonValueOf(v.MapValue(i))
		}
		return out
	case frame.KindStruct:
		out := make(map[string]any)
		for _, name := range v.StructNames() {
			fv, _ := v.StructGet(name)
			out[name] = jsonValueOf(fv)
		}
		return out
	default:
		return v.String()
	}
}

// writeJSONBatch keeps a real null distinct from an empty string, which CSV
// cannot.
func (w *Writer) writeJSONBatch(f *frame.Frame) error {
	for _, row := range f.Rows() {
		obj := make(map[string]any, len(row))
		for i, v := range row {
			obj[w.names[i]] = jsonValueOf(v)
		}
		if err := w.json.Encode(obj); err != nil {
			return fmt.Errorf("WRITE_FAILED: %v", err)
		}
		w.rows++
	}
	return nil
}

// writeParquetBatch adds a batch to the row group being built, flushing it when
// it is large enough.
func (w *Writer) writeParquetBatch(f *frame.Frame) error {
	for i := range w.fields {
		appendColumn(w.arrow.Field(i), f.Col(i), w.fields[i].Kind)
	}
	w.buffered += f.NumRows()
	w.rows += f.NumRows()
	if w.buffered >= w.rowGroup {
		return w.flushRowGroup()
	}
	return nil
}

// flushRowGroup writes what has accumulated as one row group. NewRecord resets
// the builder, so it is reused rather than rebuilt per group.
func (w *Writer) flushRowGroup() error {
	if w.buffered == 0 {
		return nil
	}
	rec := w.arrow.NewRecord()
	defer rec.Release()
	if err := w.pq.Write(rec); err != nil {
		return fmt.Errorf("WRITE_FAILED: %v", err)
	}
	w.buffered = 0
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
		closeErr = w.flushRowGroup()
		if w.arrow != nil {
			w.arrow.Release()
			w.arrow = nil
		}
		// Closed even when the flush failed, or the file is leaked; the first
		// error is the one worth reporting. The Parquet writer owns the file
		// once it has been handed one — its Close writes the footer and closes
		// the handle — so closing it again here is not harmless: it reports
		// "file already closed" and turns a successful write into a failed one.
		if err := w.pq.Close(); err != nil && closeErr == nil {
			closeErr = err
		}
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

// discard removes the part file a failed append left behind, so a run that
// died part-way does not leave orphan rows for the next read to pick up.
// Staging directories belong to their callers, which remove them whole.
func (w *Writer) discard() {
	if w.path != "" {
		os.Remove(w.path)
	}
}

// landStream drains s into w, closing the writer whatever happens.
func landStream(w *Writer, s frame.Stream) (*Written, error) {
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

// WriteStream lands a whole stream and reports what it wrote, holding one batch
// at a time.
//
// An overwrite writes into a staging directory and swaps it in only after the
// stream has landed completely; any failure before that leaves the previous
// table exactly as it was. A failed append removes the part file it opened, so
// no partial rows are left behind for the next reader.
func WriteStream(s frame.Stream, fields []frame.Field, table, mode string, opts Options) (*Written, error) {
	dir := targetDir(opts, table)
	work := dir
	if mode == "overwrite" {
		staging, err := newStagingDir(opts, table)
		if err != nil {
			return nil, err
		}
		work = staging
	}
	cleanup := func() {
		if work != dir {
			os.RemoveAll(work)
		}
	}

	w, err := openWriter(fields, table, work, mode, opts)
	if err != nil {
		cleanup()
		return nil, err
	}
	out, werr := landStream(w, s)
	if werr != nil {
		w.discard()
		cleanup()
		return nil, werr
	}
	if work == dir {
		return out, nil
	}
	if err := promote(work, dir); err != nil {
		os.RemoveAll(work)
		return nil, err
	}
	out.Files = relink(out.Files, work, dir)
	return out, nil
}
