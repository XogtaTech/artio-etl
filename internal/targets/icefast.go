package targets

import (
	"context"
	"fmt"
	"io"
	"os"
	"runtime"
	"strings"
	"sync"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/google/uuid"
	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	iceio "github.com/xogtatech/artio-ingest/third_party/iceberg-go/io"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/memory"
	"github.com/xogtatech/artio-etl/internal/sources"
)

// The Iceberg target's data files are written by the same machinery as the
// Parquet target's: Writer's async sink, an encoder goroutine per row group,
// zero-copy wrapping of the frame's columns, row groups sized by bytes. What is
// Iceberg's is only the file's place and schema (the table's data location and
// field ids) and the commit, which is ONE transaction that adds the finished
// files by path. The merge paths (merge, scd2, the CDC sink) write the same way
// through the same writers: see mergewrite.go.
//
// iceberg-go's own write (Transaction.Append / Overwrite) is a single rolling
// writer on one goroutine, fed by a record reader that builds every batch as
// Arrow and then converts it to the table's schema a second time. It defaults
// to zstd (kept here), data page v2, and no dictionary for strings. Measured at one
// million rows of scalar_wide that writer was the whole difference between an
// Iceberg and a Parquet target (docs/COMPARISON-20261105.md).
//
// The statistics a reader prunes on are not computed here. The commit
// (Transaction.AddDataFilesByPath) reads each file's footer and builds the manifest entry
// from the column chunks' own min, max and null counts, which is also what
// iceberg-go does at the end of its own writer; nothing is computed per cell.
//
// The fast path is taken only when the frame can be written as the table's
// schema as it stands: same columns in the same order, the same types, every
// column optional, an unpartitioned table, Parquet files, no bloom filters or
// encryption asked for. Anything else (a table whose column is an int where the
// frame has a long, a reordered column, a partition) goes through iceberg-go
// exactly as before, which knows how to convert. ARTIO_ICEBERG_FASTWRITE=0
// turns the path off.

// fastWriteEnabled reports whether the direct write path is allowed.
func fastWriteEnabled() bool { return os.Getenv("ARTIO_ICEBERG_FASTWRITE") != "0" }

// fastPlan is a table's side of the direct write.
type fastPlan struct {
	tbl      *icetable.Table
	fields   []frame.Field
	schema   *arrow.Schema
	props    *parquet.WriterProperties
	rowGroup int
	// rgBytes is the byte target a row group is cut at; rgLimit the table's
	// row ceiling (0 for none).
	rgBytes    int64
	rgLimit    int
	targetSize int64
	prov       icetable.LocationProvider
	fs         iceio.WriteFileIO
	// ctx is the context fs was loaded with. iceberg-go v0.8.0 takes a context
	// on every FileIO call where v0.7.0 used the one the FileIO was loaded
	// with; passing that same one keeps the writes and the cleanup bound as
	// they were.
	ctx context.Context
}

// planFast decides whether f's columns can be written straight into tbl's data
// files, and if so, how.
func planFast(ctx context.Context, tbl *icetable.Table, fields []frame.Field) (*fastPlan, bool) {
	if !fastWriteEnabled() || len(fields) == 0 {
		return nil, false
	}
	if !tbl.Spec().IsUnpartitioned() {
		return nil, false
	}
	tp := tbl.Properties()
	if f := tp.Get(icetable.WriteFormatDefaultKey, icetable.WriteFormatDefaultDefault); !strings.EqualFold(f, "parquet") {
		return nil, false
	}
	for k := range tp {
		if strings.HasPrefix(k, icetable.ParquetBloomFilterColumnEnabledKeyPrefix) || strings.HasPrefix(k, "encryption.") {
			return nil, false
		}
	}
	sc := tbl.Schema()
	tf := sc.Fields()
	if len(tf) != len(fields) {
		return nil, false
	}
	arrowSchema, err := icetable.SchemaToArrowSchema(sc, nil, true, false)
	if err != nil || arrowSchema.NumFields() != len(fields) {
		return nil, false
	}
	for i, fl := range fields {
		af := arrowSchema.Field(i)
		if af.Name != fl.Name || !af.Nullable || !arrow.TypeEqual(af.Type, arrowTypeOf(fl)) {
			return nil, false
		}
	}
	fsys, err := tbl.FS(ctx)
	if err != nil {
		return nil, false
	}
	wfs, ok := fsys.(iceio.WriteFileIO)
	if !ok {
		return nil, false
	}
	prov, err := tbl.LocationProvider()
	if err != nil {
		return nil, false
	}
	props, ok := icebergParquetProps(fields, tp)
	if !ok {
		return nil, false
	}
	// The table's own row-group size, only when it sets one: Iceberg's 128 MB
	// default is encoded bytes and is not ours to apply to in-memory ones.
	var tableBytes int64
	if _, set := tp[icetable.ParquetRowGroupSizeBytesKey]; set {
		tableBytes = int64(tp.GetInt(icetable.ParquetRowGroupSizeBytesKey, 0))
	}
	rgBytes := rowGroupTargetBytes(tableBytes)
	rowGroup := rowGroupRowsOf(rgBytes, frame.RowBytes(fields))
	limit := tp.GetInt(icetable.ParquetRowGroupLimitKey, 0)
	if limit > 0 && limit < rowGroup {
		rowGroup = max(limit, 1)
	}
	return &fastPlan{ctx: ctx, rgBytes: rgBytes, rgLimit: max(limit, 0),
		tbl: tbl, fields: fields, schema: arrowSchema, props: props, rowGroup: rowGroup,
		targetSize: int64(tp.GetInt(icetable.WriteTargetFileSizeBytesKey, icetable.WriteTargetFileSizeBytesDefault)),
		prov:       prov, fs: wfs,
	}, true
}

// icebergParquetProps is the encoding of an Iceberg table's data files:
// Snappy, dictionary for strings, Parquet format version 1.0 with v1 data
// pages. The table's write.parquet.compression-codec and
// write.parquet.compression-level override the codec and level, as they do
// for every other Iceberg writer.
//
// The defaults are the floor of Cloudera CDP 7.1.9, whose engines read what
// this writes. zstd (iceberg-go's default, and Iceberg Java's from 1.4) is
// decoded by Hive 3.1 only through libhadoop's native zstd, which Apache
// Hadoop 3.1 builds do not always carry: Hive 3.1.3 failed on such a file with
// "native zStandard library not available". And Impala 4.0 refuses a file
// whose footer says format version 2, arrow-go's default. Tables this engine
// creates also carry the codec and v1 pages as properties (icetarget.go), so
// iceberg-go's own writer, which the paths that cannot write directly still
// use, writes them the same way.
func icebergParquetProps(fields []frame.Field, tp iceberg.Properties) (*parquet.WriterProperties, bool) {
	var codec compress.Compression
	switch strings.ToLower(tp.Get(icetable.ParquetCompressionKey, "snappy")) {
	case "snappy":
		codec = compress.Codecs.Snappy
	case "zstd":
		codec = compress.Codecs.Zstd
	case "gzip":
		codec = compress.Codecs.Gzip
	case "uncompressed", "none":
		codec = compress.Codecs.Uncompressed
	case "lz4":
		codec = compress.Codecs.Lz4Raw
	default:
		return nil, false
	}
	opts := []parquet.WriterProperty{
		parquet.WithCompression(codec),
		parquet.WithCompressionLevel(tp.GetInt(icetable.ParquetCompressionLevelKey, icetable.ParquetCompressionLevelDefault)),
		parquet.WithDictionaryDefault(false),
		decimalProps(),
		parquet.WithVersion(parquet.V1_0),
		parquet.WithDataPageVersion(parquet.DataPageV1),
	}
	// Only a page size the table sets itself overrides ours: iceberg's own
	// default (1 MiB) is the size the page index is there to improve on.
	var pageBytes int64
	if _, set := tp[icetable.ParquetPageSizeBytesKey]; set {
		pageBytes = int64(tp.GetInt(icetable.ParquetPageSizeBytesKey, icetable.ParquetPageSizeBytesDefault))
	}
	opts = append(opts, pageIndexOpts(pageBytes)...)
	if stringDictionary(codec) {
		for _, fl := range fields {
			if fl.Kind == frame.KindString {
				opts = append(opts, parquet.WithDictionaryFor(fl.Name, true))
			}
		}
	}
	return parquet.NewWriterProperties(opts...), true
}

// stringDictionary says whether string columns are dictionary-encoded. Under
// zstd a dictionary is built, hashed against and then compressed anyway, and
// measured not to pay (see docs/RIVALS.md, writer defaults); under the cheaper
// codecs it shrinks the file and is kept. ARTIO_ICEBERG_STRDICT=1 or 0 forces
// it either way.
func stringDictionary(codec compress.Compression) bool {
	switch os.Getenv("ARTIO_ICEBERG_STRDICT") {
	case "1":
		return true
	case "0":
		return false
	}
	return codec != compress.Codecs.Zstd
}

// icebergFiles is what a direct write produced.
type icebergFiles struct {
	paths []string
	rows  int
	bytes int64
}

// fileWorker owns the data files of one writer: it rolls to a new file when the
// current one reaches the table's target size.
type fileWorker struct {
	p     *fastPlan
	id    int
	run   string
	cur   *Writer
	n     int
	files icebergFiles
}

func (w *fileWorker) open() error {
	w.n++
	name := fmt.Sprintf("%05d-%d-%s-%05d.parquet", w.id, w.n, w.run, w.n)
	path := w.p.prov.NewDataLocation(name, "")
	cur, err := openWriterSpec(w.p.fields, "", "", "append", Options{Format: "parquet"}, &parquetSpec{
		schema: w.p.schema, props: w.p.props, rowGroup: w.p.rgLimit, rowGroupBytes: w.p.rgBytes, path: path,
		create: func(p string) (io.WriteCloser, error) { return w.p.fs.Create(w.p.ctx, p) },
	})
	if err != nil {
		return err
	}
	w.cur = cur
	return nil
}

func (w *fileWorker) write(b *frame.Frame) error {
	if b == nil || b.NumRows() == 0 {
		return nil
	}
	if w.cur == nil {
		if err := w.open(); err != nil {
			return err
		}
	}
	if err := w.cur.Write(b); err != nil {
		return err
	}
	if w.cur.sink.bytes.Load() >= w.p.targetSize {
		return w.close()
	}
	return nil
}

func (w *fileWorker) close() error {
	if w.cur == nil {
		return nil
	}
	cur := w.cur
	w.cur = nil
	// The path is remembered before the close so a failed file is still
	// removed by the caller.
	w.files.paths = append(w.files.paths, cur.path)
	written, err := cur.Close()
	if err != nil {
		return err
	}
	w.files.rows += written.RowCount
	w.files.bytes += written.Bytes
	return nil
}

// writerRampRows and writerRampBytes are how much the dealer gives the writers
// already open before it opens the next.
const (
	writerRampRows  = 1 << 16
	writerRampBytes = 2 << 20
)

// writeFiles lands the stream as data files in the table's location through
// `writers` parallel writers, each dealt batches round-robin as the Parquet
// target deals them. On failure every file written is removed.
//
// budget bounds the bytes dealt and not yet written, as in WriteStreamParallel.
func (p *fastPlan) writeFiles(ctx context.Context, batches frame.Stream, writers int, budget memory.Budget) (*icebergFiles, error) {
	writers = icebergWriters(writers)
	run := uuid.NewString()
	ws := make([]*fileWorker, writers)
	gate := newByteGate(budget, "the writers of the iceberg table's data files")
	queues := make([]chan dealt, writers)
	for i := range ws {
		ws[i] = &fileWorker{p: p, id: i, run: run}
		queues[i] = make(chan dealt, queueDepth)
	}

	var (
		wg    sync.WaitGroup
		mu    sync.Mutex
		first error
	)
	fail := func(err error) {
		mu.Lock()
		if first == nil {
			first = err
		}
		mu.Unlock()
	}
	for i, w := range ws {
		wg.Add(1)
		go func(w *fileWorker, in <-chan dealt) {
			defer wg.Done()
			for d := range in {
				err := w.write(d.b)
				gate.release(d.n)
				if err != nil {
					fail(err)
					for d := range in {
						gate.release(d.n)
					}
					break
				}
			}
			if err := w.close(); err != nil {
				fail(err)
			}
		}(w, queues[i])
	}

	// The writers open one at a time as the data arrives: round-robin among
	// the first one until writerRampRows rows or writerRampBytes bytes have
	// been dealt, then among the first two, and so on. A small output (an
	// aggregate's groups, a join's roll-up) lands as one file instead of one
	// per writer, each with its footer, its page index and a compressor per
	// column for a few hundred rows; a large one has every writer busy
	// within its first quarter million rows. Bytes count as well as rows
	// because a short output can be wide: aggregate_wide's 1,391 groups
	// carry a listagg column of 9 MB, whose encode on one writer was an 18
	// ms tail after the aggregate had finished; spread over the writers it
	// is a few.
	var seq int
	var dealtRows int
	var dealtBytes int64
	for b, err := range batches {
		if err == nil {
			err = ctx.Err()
		}
		if err != nil {
			fail(err)
			break
		}
		open := min(1+max(dealtRows/writerRampRows, int(dealtBytes/writerRampBytes)), writers)
		bytes := b.Bytes()
		var n int64
		if gate != nil {
			n = bytes
		}
		if err := gate.acquire(n); err != nil {
			fail(err)
			break
		}
		queues[seq%open] <- dealt{b, n}
		dealtRows += b.NumRows()
		dealtBytes += bytes
		seq++
	}
	for _, q := range queues {
		close(q)
	}
	wg.Wait()

	out := &icebergFiles{}
	for _, w := range ws {
		out.paths = append(out.paths, w.files.paths...)
		out.rows += w.files.rows
		out.bytes += w.files.bytes
	}
	if first != nil {
		p.remove(out.paths)
		return nil, first
	}
	return out, nil
}

// remove deletes files a failed write or commit left, best effort.
func (p *fastPlan) remove(paths []string) {
	for _, f := range paths {
		_ = p.fs.Remove(p.ctx, f)
	}
}

// commitFiles adds the files to the table in txn: appended, or, when replace is
// set, in place of every data file the table holds now, as one snapshot either
// way. props are the snapshot summary properties.
func (p *fastPlan) commitFiles(ctx context.Context, txn *icetable.Transaction, files []string, replace bool, props iceberg.Properties) error {
	if replace {
		var old []string
		if p.tbl.CurrentSnapshot() != nil {
			tasks, err := sources.PlanWholeFiles(ctx, p.tbl.Scan())
			if err != nil {
				return err
			}
			old = make([]string, 0, len(tasks))
			for _, t := range tasks {
				old = append(old, t.File.FilePath())
			}
		}
		if len(old) > 0 {
			return txn.ReplaceDataFilesByPath(ctx, old, files, props)
		}
	}
	// The files carry fresh names, so the duplicate check, which reads every
	// manifest of the table, has nothing to find.
	return txn.AddDataFilesByPath(ctx, files, props, true)
}

// writeIcebergFast is the append and whole-table overwrite of WriteIcebergStream
// and WriteIceberg on a table planFast accepted: the stream lands as data files,
// then one transaction adds them.
func writeIcebergFast(ctx context.Context, plan *fastPlan, t contract.Target, load contract.Load, batches frame.Stream, scope iceberg.BooleanExpression, writers int, budget memory.Budget) (*IcebergWrite, error) {
	files, err := plan.writeFiles(ctx, batches, writers, budget)
	if err != nil {
		return nil, fmt.Errorf("WRITE_FAILED: %s: %w", load.Mode, err)
	}
	out := &IcebergWrite{Written: Written{Table: t.Table, Format: "iceberg", Mode: load.Mode, RowCount: files.rows, Bytes: files.bytes}}
	txn := plan.tbl.NewTransaction()
	if len(files.paths) == 0 {
		// Nothing arrived. An overwrite of nothing still means the rows in
		// scope are gone; a delete of them is that commit.
		if load.Mode == "overwrite" {
			if err := txn.Delete(ctx, scope, nil); err != nil {
				return nil, fmt.Errorf("WRITE_FAILED: %v", err)
			}
			if _, err := txn.Commit(ctx); err != nil {
				return nil, fmt.Errorf("WRITE_FAILED: %v", err)
			}
		}
		return out, nil
	}
	if err := plan.commitFiles(ctx, txn, files.paths, load.Mode == "overwrite", nil); err != nil {
		plan.remove(files.paths)
		return nil, fmt.Errorf("WRITE_FAILED: %s: %w", load.Mode, err)
	}
	if _, err := txn.Commit(ctx); err != nil {
		plan.remove(files.paths)
		return nil, fmt.Errorf("WRITE_FAILED: %v", err)
	}
	return out, nil
}

// frameStream is f as a stream of batches of at most rows rows, zero-copy where
// the columns allow.
func frameStream(f *frame.Frame, rows int) frame.Stream {
	return func(yield func(*frame.Frame, error) bool) {
		for lo := 0; lo < f.NumRows(); lo += rows {
			hi := min(lo+rows, f.NumRows())
			if !yield(f.Slice(lo, hi), nil) {
				return
			}
		}
	}
}

// writersFor is how many writers a frame of n rows is worth: one per row group
// it can fill, up to the default parallelism, so a small frame is not scattered
// across files.
func (p *fastPlan) writersFor(n int) int {
	return max(1, min(defaultFastWriters, n/max(p.rowGroup, 1)))
}

// defaultFastWriters is the writer count for a frame already in memory (the
// merge and the collected-frame path), which have no --target-writers to ask.
var defaultFastWriters = defaultIcebergWriters()

// defaultIcebergWriters is the data files an Iceberg target writes at once when
// --target-writers is not given: half the cores, at most eight. An Iceberg
// table promises no row order, so unlike a CSV or Parquet file target it does
// not need the single writer. Measured at one million rows on twelve cores
// (docs/RIVALS.md, writer defaults): scalar_wide 1960 ms with one writer, 695
// with four, 585 with six, 558 with eight; quality_gate 165, 70, 56, 54. Six
// is where the wall time has nearly stopped falling and the resident set has
// not yet reached what eight and twelve cost.
//
// From 48 threads up a quarter of them, at most twelve: at 50M rows on 48
// threads the scan is fast enough for quality_gate to be writer-bound, and 8,
// 12, 16 and 24 writers took 879, 779, 800 and 790 ms (best of six timed
// reps; the other shapes did not move and the resident set did not grow).
func defaultIcebergWriters() int {
	p := runtime.GOMAXPROCS(0)
	return max(1, min(p/2, 8), min(p/4, 12))
}

// icebergWriters resolves a requested writer count: zero asks for the default.
func icebergWriters(requested int) int {
	if requested <= 0 {
		return defaultIcebergWriters()
	}
	return requested
}
