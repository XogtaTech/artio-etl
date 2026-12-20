package targets

import (
	"bufio"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	arrowmem "github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"

	"github.com/xogtatech/artio-etl/internal/frame"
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

	file io.WriteCloser
	buf  *bufio.Writer
	// custom is set when the file was opened by a caller-supplied create (an
	// Iceberg table's FileIO), so its size comes from the bytes written and
	// not from a stat of the local filesystem.
	custom bool
	// dtypes is the Arrow type of each column as the Parquet schema declares
	// it: arrowTypeOf's, or the table's own when a spec supplied a schema.
	dtypes []arrow.DataType

	csv  *csv.Writer
	json *json.Encoder
	pq   rowGroupEncoder
	sink *asyncSink
	// Row groups are encoded on their own goroutine: Write hands a finished
	// record down enc and carries on building the next, so the Parquet
	// encoding runs beside the pipeline instead of on its critical path.
	enc     chan encJob
	encDone chan struct{}
	encMu   sync.Mutex
	encErr  error
	// Parquet accumulates batches into a row group rather than writing one per
	// batch: a batch is sized for the memory a pipeline holds, and a row group
	// is sized for the file a reader will later open. They are not the same
	// number, and tying them together makes a wide pipeline write a Parquet
	// file of hundreds of tiny row groups.
	arrow    *array.RecordBuilder
	rowGroup int
	buffered int
	// pending is the converted batches not yet handed to the encoder: small
	// batches (a record-at-a-time source, a morsel's worth of filtered rows)
	// are gathered to encodeBatchRows so that the per-batch cost of the
	// column goroutines (a slot, a channel hand-off, a write context) is
	// paid once per few tens of thousands of rows, as it was when a whole
	// row group was handed over at once.
	pending     [][]arrow.Array
	pendingRows int
	pendingKeep []*frame.Frame
	// rgBytes is the byte target the row-group row count follows. The first
	// batch re-derives rowGroup from its own bytes per row (rgSized records
	// that it has), which is truer than the schema's nominal row for strings;
	// rgLimit, when set, is a row ceiling the table asked for.
	rgBytes int64
	rgLimit int
	rgSized bool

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
	return rowGroupRowsOf(RowGroupBytes, frame.RowBytes(fields))
}

// rowGroupRowsOf is how many rows of rowBytes each make target bytes, within
// the bounds.
func rowGroupRowsOf(target, rowBytes int64) int {
	if rowBytes < 1 {
		rowBytes = 1
	}
	n := target / rowBytes
	if n < MinRowGroupRows {
		return MinRowGroupRows
	}
	if n > MaxRowGroupRows {
		return MaxRowGroupRows
	}
	return int(n)
}

// rowGroupTargetBytes is the in-memory size a row group is cut at:
// ARTIO_PQ_ROW_GROUP_BYTES when set (for A/B runs), else the table's
// write.parquet.row-group-size-bytes when the table sets it, else
// RowGroupBytes. The table's number is Iceberg's encoded size; here it is
// compared with the batch's in-memory size, which is several times larger for
// compressible data, so a table's setting yields smaller groups than a Spark
// writer would cut. That is the safe side for a writer's memory.
func rowGroupTargetBytes(table int64) int64 {
	if v, err := strconv.ParseInt(os.Getenv("ARTIO_PQ_ROW_GROUP_BYTES"), 10, 64); err == nil && v > 0 {
		return v
	}
	if table > 0 {
		return table
	}
	return RowGroupBytes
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
	if err := os.MkdirAll(filepath.Dir(final), 0o755); err != nil { // #nosec G301 -- the parent of the operator's local warehouse table; the table is promoted from a 0700 staging dir, see the comment above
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
	return openWriterSpec(fields, table, dir, mode, opts, nil)
}

// parquetSpec is what an Iceberg table asks of the Parquet writer that the
// plain Parquet target does not: the file schema carrying the table's field
// ids, the table's own encoding properties, and a FileIO to create the file
// in. Everything else (the async sink, the encoder goroutine per row group,
// zero-copy wrapping, row group sizing) is shared with the Parquet target.
type parquetSpec struct {
	schema   *arrow.Schema
	props    *parquet.WriterProperties
	rowGroup int
	// rowGroupBytes, when set, is the byte target the writer cuts row groups at
	// (rows derived from the first batch); rowGroup is then only the ceiling.
	rowGroupBytes int64
	path          string
	create        func(path string) (io.WriteCloser, error)
}

func openWriterSpec(fields []frame.Field, table, dir, mode string, opts Options, spec *parquetSpec) (*Writer, error) {
	if err := CheckFormat(opts.Format); err != nil {
		return nil, err
	}
	format := opts.Format
	if format == "" {
		format = "csv"
	}
	if spec != nil {
		format = "parquet"
	} else if err := os.MkdirAll(dir, 0o755); err != nil { // #nosec G301 -- the local output directory the contract's target names, read by the operator's tools
		return nil, fmt.Errorf("WRITE_FAILED: %v", err)
	}
	// The sequence number is what makes several writers safe: a nanosecond is
	// not fine enough to separate files opened in the same instant.
	path := filepath.Join(dir, fmt.Sprintf("part-%d-%05d.%s",
		time.Now().UTC().UnixNano(), atomic.AddUint64(&partSeq, 1), format))

	var fh io.WriteCloser
	var err error
	if spec != nil {
		path = spec.path
		fh, err = spec.create(path)
	} else {
		fh, err = os.Create(path) // #nosec G304 -- a part-<ns>-<seq> file name this function builds inside the target directory
	}
	if err != nil {
		return nil, fmt.Errorf("WRITE_FAILED: %v", err)
	}

	w := &Writer{
		table: table, mode: mode, format: format, path: path,
		fields: fields, file: fh, custom: spec != nil,
		names: make([]string, len(fields)),
		row:   make([]string, len(fields)),
	}
	for i, fl := range fields {
		w.names[i] = fl.Name
	}

	switch format {
	case "parquet":
		schema := arrowSchemaOf(fields)
		props := parquetProps(fields)
		rgBytes := rowGroupTargetBytes(0)
		rowGroup := rowGroupRowsOf(rgBytes, frame.RowBytes(fields))
		var rgLimit int
		if spec != nil {
			schema, props = spec.schema, spec.props
			if spec.rowGroupBytes > 0 {
				rgBytes = spec.rowGroupBytes
				rowGroup = rowGroupRowsOf(rgBytes, frame.RowBytes(fields))
				rgLimit = spec.rowGroup
				if rgLimit > 0 {
					rowGroup = min(rowGroup, rgLimit)
				}
			} else if spec.rowGroup > 0 {
				rowGroup, rgBytes = spec.rowGroup, 0
			}
		}
		w.dtypes = make([]arrow.DataType, len(fields))
		for i := range fields {
			w.dtypes[i] = schema.Field(i).Type
		}
		// Through a sink that writes on its own goroutine. The Parquet writer
		// hands pages to its sink as it encodes them, and with the file as
		// the sink every page was a system call on the goroutine that was
		// also doing the encoding: a third of a twenty-million-row streaming
		// run was the encoder waiting on write(2). Now the encoder hands a
		// page off and carries on; the disk is kept busy by the last page
		// while the next one is made.
		w.sink = newAsyncSink(fh)
		pq, err := newRowGroupEncoder(schema, w.sink, props)
		if err != nil {
			fh.Close()
			return nil, fmt.Errorf("WRITE_FAILED: %v", err)
		}
		w.pq = pq
		if _, ok := pq.(*parallelEncoder); ok {
			if _, goAlloc := props.Allocator().(*arrowmem.GoAllocator); goAlloc {
				if sinkOwnsLargeWrites {
					w.sink.ownFrom = asyncSinkOwnMin
				}
			}
		}
		w.arrow = array.NewRecordBuilder(arrowmem.NewGoAllocator(), schema)
		w.rowGroup, w.rgBytes, w.rgLimit = rowGroup, rgBytes, rgLimit
		w.enc = make(chan encJob, 2)
		w.encDone = make(chan struct{})
		go func() {
			defer close(w.encDone)
			fail := func(err error) {
				w.encMu.Lock()
				w.encErr = err
				w.encMu.Unlock()
			}
			for job := range w.enc {
				if w.encFailed() != nil {
					for _, arrs := range job.cols {
						for _, c := range arrs {
							c.Release()
						}
					}
					continue
				}
				if job.cols != nil {
					if err := pq.writeBatch(job.cols, job.rows, job.keep); err != nil {
						fail(err)
						continue
					}
				}
				if job.end {
					if err := pq.endRowGroup(); err != nil {
						fail(err)
					}
				}
			}
		}()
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
	if !w.rgSized {
		w.rgSized = true
		if w.rgBytes > 0 {
			w.rowGroup = rowGroupRowsOf(w.rgBytes, f.Bytes()/int64(f.NumRows()))
			if w.rgLimit > 0 {
				w.rowGroup = min(w.rowGroup, w.rgLimit)
			}
		}
	}
	if err := w.encFailed(); err != nil {
		return fmt.Errorf("WRITE_FAILED: %v", err)
	}
	// The arrays are immutable once built, so the encoder works on this
	// batch while the next is converted. The batch ends its row group when
	// the group has reached its row target.
	if w.pending == nil {
		w.pending = make([][]arrow.Array, len(w.fields))
	}
	aliased := false
	for i := range w.fields {
		arr, alias := w.columnArray(i, f.Col(i))
		w.pending[i] = append(w.pending[i], arr)
		aliased = aliased || alias
	}
	if aliased {
		// a text column's array is a view of the frame's bytes: the frame
		// stays referenced until the encoder has released the arrays
		w.pendingKeep = append(w.pendingKeep, f)
	}
	n := f.NumRows()
	w.pendingRows += n
	w.buffered += n
	w.rows += n
	end := w.buffered >= w.rowGroup
	if end || w.pendingRows >= encodeBatchRows {
		w.sendPending(end)
	}
	return nil
}

// encodeBatchRows is how many rows the writer gathers before handing them to
// the encoder.
const encodeBatchRows = 1 << 16

// sendPending hands the gathered batches to the encoder; end also closes
// the row group they complete.
func (w *Writer) sendPending(end bool) {
	w.enc <- encJob{cols: w.pending, rows: w.pendingRows, end: end, keep: w.pendingKeep}
	w.pending, w.pendingRows, w.pendingKeep = nil, 0, nil
	if end {
		w.buffered = 0
	}
}

// flushRowGroup hands over what is gathered and closes the row group being
// filled, if any.
func (w *Writer) flushRowGroup() error {
	if w.buffered == 0 {
		return nil
	}
	if err := w.encFailed(); err != nil {
		return fmt.Errorf("WRITE_FAILED: %v", err)
	}
	w.sendPending(true)
	return nil
}

// encJob is a run of batches on its way to the encoder (cols, the arrays of
// each field in batch order, owned by the encoder from here) and whether its
// row group ends with it; a job with no columns only ends the group.
type encJob struct {
	cols [][]arrow.Array
	rows int
	end  bool
	// keep holds the frames whose bytes the arrays alias (wrapText), until
	// the encoder has released the arrays.
	keep []*frame.Frame
}

// columnArray is the batch's column i as an Arrow array: wrapped around the
// frame's own values where the layout matches, built through the column's
// builder otherwise.
func (w *Writer) columnArray(i int, c *frame.Column) (arrow.Array, bool) {
	k := w.fields[i].Kind
	if wrappable(c, k) {
		return wrapFixed(c, k, w.dtypes[i], 0, c.Len()), false
	}
	if k == frame.KindString && w.dtypes[i].ID() == arrow.STRING {
		if arr, ok := wrapText(c, 0, c.Len()); ok {
			return arr, true
		}
	}
	bld := w.arrow.Field(i)
	appendColumn(bld, c, k)
	return bld.NewArray(), false
}

// encFailed is the first error the encoding goroutine met, if any.
func (w *Writer) encFailed() error {
	w.encMu.Lock()
	defer w.encMu.Unlock()
	return w.encErr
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
		close(w.enc)
		<-w.encDone
		if err := w.encFailed(); err != nil && closeErr == nil {
			closeErr = err
		}
		if w.arrow != nil {
			w.arrow.Release()
			w.arrow = nil
		}
		// Closed even when the flush failed, or the file is leaked; the first
		// error is the one worth reporting. The Parquet writer's Close writes
		// the footer and would close its sink if the sink could be closed;
		// the buffer in front of the file cannot be, so the flush and the
		// file close are this writer's to do, in that order.
		if err := w.pq.Close(); err != nil && closeErr == nil {
			closeErr = err
		}
		if err := w.sink.Close(); err != nil && closeErr == nil {
			closeErr = err
		}
		if err := file.Close(); err != nil && closeErr == nil {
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
	if w.custom && w.sink != nil {
		size = w.sink.bytes.Load()
	} else if info, err := os.Stat(w.path); err == nil {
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

// parquetProps is how every plain Parquet file this package writes is encoded.
// An Iceberg table's data files are zstd instead (icebergParquetProps), so that
// one table never mixes codecs; the table's codec property overrides it.
//
// Snappy is what the rest of the tooling reads by default and is the cheapest
// codec every Iceberg reader supports. Dictionaries are kept for strings,
// where repeated values are the norm, and turned off for everything numeric:
// the writer tries a dictionary on every column by default and gives up on a
// numeric one once it sees too many distinct values, having built the
// dictionary first, and on a twenty-million-row stream that attempt was a
// fifth of the writer's time. Plain-encoded integers also compressed smaller.
func parquetProps(fields []frame.Field) *parquet.WriterProperties {
	opts := []parquet.WriterProperty{
		parquet.WithCompression(compress.Codecs.Snappy),
		parquet.WithDictionaryDefault(false),
		decimalProps(),
	}
	opts = append(opts, pageIndexOpts(0)...)
	for _, fl := range fields {
		if fl.Kind == frame.KindString {
			opts = append(opts, parquet.WithDictionaryFor(fl.Name, true))
		}
	}
	return parquet.NewWriterProperties(opts...)
}

// decimalProps stores a decimal the way Spark and Iceberg's Java writer do:
// INT32 up to 9 digits, INT64 up to 18, and a FIXED_LEN_BYTE_ARRAY sized to
// the precision past that. The Parquet spec allows all three for DECIMAL, and
// Iceberg's spec names them; without this every decimal was a 16-byte-or-less
// fixed array, which readers accept but which is not what the reference
// engines write, and is larger and slower for the narrow ones.
func decimalProps() parquet.WriterProperty { return parquet.WithStoreDecimalAsInteger(true) }

// defaultPageBytes is the data-page size the writers cut at when the page
// index is on. arrow-go cuts a page when its encoded (pre-compression) bytes
// reach the limit and has no rows-per-page bound, so at its 1 MiB default a
// 131,072-row group of int64 is one page per column, and a dictionary or
// run-length column is millions of rows to a page: an index over those prunes
// nothing. Measured on the 5M-row events lake (4 files, zstd), selective
// filter on event_id (10,000 rows), bytes read from the files:
//
//	page size   file size   bytes read   pages skipped
//	1 MiB       107.7 MB    1,233 KB     0
//	256 KiB     130.4 MB      649 KB     30
//	64 KiB      144.8 MB      550 KB     139
//	16 KiB      148.8 MB      619 KB     520
//
// 64 KiB is eight thousand int64 rows a page, the least read; 16 KiB reads
// more (the index itself grows) and compresses no better. The size cost is
// zstd seeing less of a column at a time and is largest on highly repetitive
// columns; ARTIO_PQ_PAGE_INDEX=0 returns to the old layout.
//
// The default stays at 1 MiB all the same, because of how this writer cuts
// row groups: one per incoming batch, about 32K rows on a projected stream,
// so a row group's column chunk is already a page-sized byte range and the
// row-group statistics prune at that grain. Measured on scalar_wide (5M rows,
// 52 columns, zstd, interleaved runs): 64 KiB pages cost 14% more bytes
// (541 MB against 475) and about 10% more time; 256 KiB cut nothing further
// on the fixed columns (one page per row group either way) and still cost 4
// to 8%; 1 MiB with the index on was within noise of no index at all and the
// same size. The index is therefore free at 1 MiB and is what a reader uses
// on files whose row groups are large; a table that wants finer pages sets
// write.parquet.page-size-bytes (or ARTIO_PQ_PAGE_SIZE for a run).
const defaultPageBytes = 1 << 20

// pageIndexOpts is what the Parquet writers add to their properties so the
// files carry a page index (a column index with per-page min/max and null
// counts, and an offset index with each page's byte range and first row), and
// pages small enough for the index to be selective. A reader that filters on
// a column then reads only the pages whose range can match.
//
// ARTIO_PQ_PAGE_INDEX=0 writes files without the index and with arrow-go's
// default pages, for A/B measurement. ARTIO_PQ_PAGE_SIZE sets the page size in
// bytes; pageBytes, when non-zero, is a table property that wins over both
// defaults (Iceberg's write.parquet.page-size-bytes, if the table sets it).
func pageIndexOpts(pageBytes int64) []parquet.WriterProperty {
	if os.Getenv("ARTIO_PQ_PAGE_INDEX") == "0" {
		if pageBytes > 0 {
			return []parquet.WriterProperty{parquet.WithDataPageSize(pageBytes)}
		}
		return nil
	}
	size := int64(defaultPageBytes)
	if v, err := strconv.ParseInt(os.Getenv("ARTIO_PQ_PAGE_SIZE"), 10, 64); err == nil && v > 0 {
		size = v
	}
	if pageBytes > 0 {
		size = pageBytes
	}
	return []parquet.WriterProperty{parquet.WithPageIndexEnabled(true), parquet.WithDataPageSize(size)}
}

// asyncSink is an io.Writer that hands each write to a goroutine and returns
// at once, so the goroutine encoding Parquet pages never waits for the disk.
//
// Writes are copied, because the Parquet writer reuses its page buffers once
// Write returns, and ordered, because they go down one channel. The first
// error the writer goroutine meets is returned by the next Write or by Close,
// and nothing after it is written: a file that failed part-way is discarded
// by the caller, so what matters is that the failure is reported, not where
// in the file it fell. The channel is bounded, so a slow disk holds the
// encoder back after a few pages rather than letting pages pile up in memory.
type asyncSink struct {
	ch    chan []byte
	done  chan struct{}
	err   error
	mu    sync.Mutex
	close sync.Once
	// bytes is what has been handed to Write: the file's size once the sink
	// is closed, and a running measure of it while pages are still coming.
	bytes atomic.Int64
	// ownFrom, when above zero, is the write size from which Write keeps the
	// caller's slice instead of copying it (see asyncSinkOwnMin). It is set
	// once, before the first large write, by the writer that knows its
	// encoder never reuses what it hands over.
	ownFrom int
}

// asyncSinkOwnMin is the size from which a write to a sink whose encoder
// hands over buffers it will not touch again is queued without a copy.
//
// The column-parallel encoder (parallelEncoder) writes a buffered row group:
// each column's pages are staged in a buffer of their own, and when the row
// group closes bufferedPageWriter.Close takes that buffer out of its writer
// (BufferWriter.Finish leaves the writer with a fresh one), writes it to the
// sink whole, then releases it. With the Go allocator, which the writers use
// because nothing here sets another, Release frees nothing and the bytes stay
// valid for as long as the sink holds them; nobody writes to them again. The
// other large writes are the page index, the bloom filters and the footer,
// each serialised by a thrift serializer made for that one call. The serial
// encoder (pqarrow's own row group writer) writes each page from a buffer it
// reuses, so it never gets this: sink.ownFrom stays zero for it, and for any
// writer whose properties name another allocator.
//
// Measured on the 800K-row, 16-column benchmark (one file, zstd, 12 cores):
// 45 MB less allocated per file (the file's size, no longer copied; median of
// ten runs 818 MB to 773 MB), and with GOMAXPROCS=1 about 5% less time (500
// ms to 472 ms median). On twelve cores the wall time did not move beyond the
// run-to-run noise. Writing the owned slices straight to the file past the
// bufio (flushing it first, for order) was measured too and did not pay: the
// copy into a 4 MiB buffer is small beside the write itself.
const asyncSinkOwnMin = 64 << 10

// sinkOwnsLargeWrites is asyncSinkOwnMin's switch; a test turns it off to
// write the same file the copying way and compare the bytes.
var sinkOwnsLargeWrites = true

// asyncSinkDepth is how many writes may be queued ahead of the disk.
const asyncSinkDepth = 8

// asyncSinkBuffer is how much the writing goroutine gathers before a system
// call. Parquet pages are tens of kilobytes; a megabyte at a time is what
// the disk prefers.
const asyncSinkBuffer = 4 << 20

func newAsyncSink(w io.Writer) *asyncSink {
	s := &asyncSink{ch: make(chan []byte, asyncSinkDepth), done: make(chan struct{})}
	go func() {
		defer close(s.done)
		buf := bufio.NewWriterSize(w, asyncSinkBuffer)
		fail := func(err error) {
			s.mu.Lock()
			if s.err == nil {
				s.err = err
			}
			s.mu.Unlock()
		}
		for p := range s.ch {
			if s.failed() != nil {
				continue // drain; the error is already recorded
			}
			if _, err := buf.Write(p); err != nil {
				fail(err)
			}
		}
		if s.failed() == nil {
			if err := buf.Flush(); err != nil {
				fail(err)
			}
		}
	}()
	return s
}

func (s *asyncSink) failed() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

// Write queues p. It reports a failure from an earlier write, which is the
// soonest the caller can learn of one.
func (s *asyncSink) Write(p []byte) (int, error) {
	if err := s.failed(); err != nil {
		return 0, err
	}
	buf := p
	if s.ownFrom == 0 || len(p) < s.ownFrom {
		buf = make([]byte, len(p))
		copy(buf, p)
	}
	s.bytes.Add(int64(len(p)))
	s.ch <- buf
	return len(p), nil
}

// Close waits for every queued write to reach the file and returns the first
// error, if any. It does not close the underlying file. The Parquet writer
// closes its sink when it is closed, and the Writer closes it again to be
// sure the pages are down before the file is closed; the second call is a
// wait, not a fault.
func (s *asyncSink) Close() error {
	s.close.Do(func() { close(s.ch) })
	<-s.done
	return s.failed()
}
