package targets

import (
	"context"
	"fmt"
	"io"
	"os"
	"runtime"
	"sync/atomic"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// Column-parallel, batch-at-a-time Parquet encoding.
//
// A row group's columns are independent until the group is closed: each has
// its own encoder, page buffer, statistics and page-index builder, and the
// file holds the columns in schema order whatever order they were encoded in.
// arrow-go's buffered row group exposes that independence
// (BufferedRowGroupWriter.Column), but its Arrow front end does not: the
// FileWriter advances one shared column cursor per call, so a Writer that went
// through it encoded a row group one column after another on one goroutine,
// and a writer's share of a five-million-row copy was a single core's worth of
// plain encoding and zstd however many cores were idle. The gap measured on
// quality_gate was the writer count: four writers took 254 ms, eight 184.
//
// A file whose columns are scalars or lists of scalars is therefore written
// through the Parquet writer directly: a buffered row group stays open across
// the batches that fill it, every batch's columns are encoded on their own
// goroutines as the batch arrives, and the group is closed at the row target.
// Encoding keeps pace with the pipeline instead of starting when a row group
// is complete, so the last row group of a file is not a bubble of its own at
// the end of a run, and the Arrow arrays of a batch are released once encoded
// rather than held for the whole group. The definition and repetition levels
// are what pqarrow's level builder derives for a primitive leaf or a list of
// one (addTerminalInfo, visitListLike), so the pages, statistics, page index
// and footer are byte for byte the serial file's. A schema with a map, struct
// or nested list keeps the serial front end, whose level builder knows the
// nesting; it gathers a row group's batches and encodes them when the group
// is complete, as the Arrow API requires.
//
// The column goroutines of every writer in the process share one bound of
// GOMAXPROCS slots, so a wide table across several writers does not hold
// hundreds of page buffers and compressors at once. ARTIO_PQ_PARALLEL_COLS=0
// turns the parallel path off for comparison.

var parallelColumns = os.Getenv("ARTIO_PQ_PARALLEL_COLS") != "0"

// encodeSlots bounds the column encodes in flight across the process.
var encodeSlots = make(chan struct{}, max(runtime.GOMAXPROCS(0), 1))

// rowGroupEncoder is the file-level Parquet writer behind a Writer. Batches
// are handed over one at a time; endRowGroup closes the group they filled.
type rowGroupEncoder interface {
	// writeBatch takes ownership of cols (per field, its arrays in batch
	// order) and releases them once they are encoded or gathered; keep is
	// what the arrays alias and is let go with them.
	writeBatch(cols [][]arrow.Array, rows int, keep []*frame.Frame) error
	endRowGroup() error
	Close() error
}

// serialEncoder is the Arrow front end, which writes a row group a column at
// a time and so needs the group's batches gathered first.
type serialEncoder struct {
	pq     *pqarrow.FileWriter
	dtypes []arrow.DataType
	chunks [][]arrow.Array
	keep   []*frame.Frame
	rows   int
}

func (e *serialEncoder) writeBatch(cols [][]arrow.Array, rows int, keep []*frame.Frame) error {
	for i, arrs := range cols {
		e.chunks[i] = append(e.chunks[i], arrs...)
	}
	e.keep = append(e.keep, keep...)
	e.rows += rows
	return nil
}

func (e *serialEncoder) endRowGroup() error {
	if e.rows == 0 {
		return nil
	}
	e.pq.NewRowGroup()
	var first error
	for i, arrs := range e.chunks {
		c := arrow.NewChunked(e.dtypes[i], arrs)
		for _, a := range arrs {
			a.Release()
		}
		e.chunks[i] = nil
		if first == nil {
			if err := e.pq.WriteColumnChunked(c, 0, int64(e.rows)); err != nil {
				first = err
			}
		}
		c.Release()
	}
	e.keep = nil
	e.rows = 0
	return first
}

func (e *serialEncoder) Close() error {
	for i, arrs := range e.chunks {
		for _, a := range arrs {
			a.Release()
		}
		e.chunks[i] = nil
	}
	return e.pq.Close()
}

// parallelEncoder writes each column of an open buffered row group on its own
// goroutine, fed a batch at a time.
type parallelEncoder struct {
	fw       *file.Writer
	nullable []bool // per column, from the Arrow schema
	arrProps pqarrow.ArrowWriterProperties
	rgw      file.BufferedRowGroupWriter // the open row group, or nil
	cols     []*columnFeed
}

// columnFeed is one column's goroutine for the open row group: it takes the
// column's arrays in batch order and encodes each as it comes, holding an
// encode slot only while it encodes. The feed is bounded, so a column that
// lags (strings behind integers, say) holds the batch stream back after a
// few batches instead of letting arrays pile up, and the columns of a batch
// are not made to finish together: a wide row's cheap columns run ahead.
type columnFeed struct {
	ch   chan feedItem
	done chan error
}

// feedItem is one hand-off to a column goroutine: the column's arrays of a
// job and the job's release record, counted down as each column finishes
// with its arrays so that the frames they alias are let go once.
type feedItem struct {
	arrs []arrow.Array
	rel  *jobRelease
}

type jobRelease struct {
	left atomic.Int32
	keep []*frame.Frame
}

func (r *jobRelease) done() {
	if r != nil && r.left.Add(-1) == 0 {
		r.keep = nil
	}
}

const columnFeedDepth = 4

// flushTailPage encodes, compresses and stages the column's last, part-filled
// page on the column's own goroutine, so that rowGroupWriter.Close, which
// closes the columns one after another on a single goroutine, finds nothing
// left to compress. Without this every column's last page was compressed
// serially at the group's close: on the 800K-row, 16-column benchmark
// (zstd, five groups) Close took 5.8 ms for the last group and 25 to 29 ms
// for each full one, nearly all of it that serial compression, while the
// column goroutines sat idle.
//
// The bytes do not change: Close would flush the same page first thing
// (after writing the dictionary page, which a dictionary column stages
// behind it either way), and the page is flushed only when the encoder holds
// values, because flushing an empty page would write one. The encoder is
// asked rather than counted. A dictionary encoder reports the raw bytes seen
// since its last flush, a plain one the bytes it holds; either is non-zero
// only if a value arrived after the last flush. A column of nulls only, or of
// empty strings, reports zero and is left to Close, which is a lost
// opportunity and never a wrong page.
func flushTailPage(cw file.ColumnChunkWriter) error {
	f, ok := cw.(interface{ FlushCurrentPage() error })
	if !ok {
		return nil
	}
	var pending bool
	switch enc := cw.CurrentEncoder().(type) {
	case interface{ ObservedRawSize() int64 }:
		pending = enc.ObservedRawSize() > 0
	default:
		pending = enc.EstimatedDataEncodedSize() > 0
	}
	if !pending {
		return nil
	}
	return f.FlushCurrentPage()
}

func (e *parallelEncoder) startColumn(cw file.ColumnChunkWriter, nullable bool) *columnFeed {
	f := &columnFeed{ch: make(chan feedItem, columnFeedDepth), done: make(chan error, 1)}
	go func() {
		var first error
		var def []int16 // the column's level scratch, reused by every chunk
		for it := range f.ch {
			if first == nil {
				encodeSlots <- struct{}{}
				ctx := pqarrow.NewArrowWriteContext(context.Background(), &e.arrProps)
				for _, arr := range it.arrs {
					if first = writeColumnChunk(ctx, cw, arr, nullable, &def); first != nil {
						break
					}
				}
				<-encodeSlots
			}
			for _, arr := range it.arrs {
				arr.Release()
			}
			it.rel.done()
		}
		if first == nil {
			encodeSlots <- struct{}{}
			first = flushTailPage(cw)
			<-encodeSlots
		}
		f.done <- first
	}()
	return f
}

// parallelSchema says whether every column is a leaf this file can derive
// the levels of itself: a scalar, or a list of scalars.
func parallelSchema(schema *arrow.Schema) bool {
	for _, f := range schema.Fields() {
		t := f.Type
		if t.ID() == arrow.LIST {
			t = t.(*arrow.ListType).Elem()
		}
		id := t.ID()
		if arrow.IsNested(id) || id == arrow.DICTIONARY || id == arrow.EXTENSION || id == arrow.RUN_END_ENCODED {
			return false
		}
	}
	return true
}

// newRowGroupEncoder opens the file-level writer on sink: the parallel one
// when the schema allows it, the serial one otherwise.
func newRowGroupEncoder(schema *arrow.Schema, sink io.Writer, props *parquet.WriterProperties) (rowGroupEncoder, error) {
	arrProps := pqarrow.DefaultWriterProps()
	if !parallelColumns || !parallelSchema(schema) {
		pq, err := pqarrow.NewFileWriter(schema, sink, props, arrProps)
		if err != nil {
			return nil, err
		}
		e := &serialEncoder{pq: pq, dtypes: make([]arrow.DataType, schema.NumFields()), chunks: make([][]arrow.Array, schema.NumFields())}
		for i, f := range schema.Fields() {
			e.dtypes[i] = f.Type
		}
		return e, nil
	}
	// What pqarrow.NewFileWriter does before it hands over to the Parquet
	// writer: the schema conversion and the file's key-value metadata. The
	// Arrow schema itself is not stored (DefaultWriterProps does not ask for
	// it), as before.
	pqschema, err := pqarrow.ToParquet(schema, props, arrProps)
	if err != nil {
		return nil, err
	}
	meta := make(metadata.KeyValueMetadata, 0)
	for i := 0; i < schema.Metadata().Len(); i++ {
		meta.Append(schema.Metadata().Keys()[i], schema.Metadata().Values()[i])
	}
	fw, err := file.NewParquetWriterWithError(sink, pqschema.Root(), file.WithWriterProps(props), file.WithWriteMetadata(meta))
	if err != nil {
		return nil, err
	}
	e := &parallelEncoder{fw: fw, nullable: make([]bool, schema.NumFields()), arrProps: arrProps}
	for i, f := range schema.Fields() {
		e.nullable[i] = f.Nullable
	}
	return e, nil
}

func (e *parallelEncoder) Close() error {
	if err := e.endRowGroup(); err != nil {
		return err
	}
	return e.fw.Close()
}

func (e *parallelEncoder) endRowGroup() error {
	if e.rgw == nil {
		return nil
	}
	rgw, cols := e.rgw, e.cols
	e.rgw, e.cols = nil, nil
	var first error
	for i, f := range cols {
		close(f.ch)
		if err := <-f.done; err != nil && first == nil {
			first = fmt.Errorf("column %d: %v", i, err)
		}
	}
	if first != nil {
		return first
	}
	// Close flushes the column chunks to the sink in schema order and
	// finishes the row group's metadata.
	return rgw.Close()
}

func (e *parallelEncoder) writeBatch(cols [][]arrow.Array, rows int, keep []*frame.Frame) error {
	release := func() {
		for _, arrs := range cols {
			for _, c := range arrs {
				c.Release()
			}
		}
	}
	if e.rgw == nil {
		rgw, err := e.fw.AppendBufferedRowGroupChecked()
		if err != nil {
			release()
			return err
		}
		feeds := make([]*columnFeed, len(cols))
		for i := range cols {
			cw, err := rgw.Column(i)
			if err != nil {
				release()
				for _, f := range feeds[:i] {
					close(f.ch)
					<-f.done
				}
				return err
			}
			feeds[i] = e.startColumn(cw, e.nullable[i])
		}
		e.rgw, e.cols = rgw, feeds
	}
	var rel *jobRelease
	if len(keep) > 0 {
		rel = &jobRelease{keep: keep}
		rel.left.Store(int32(len(cols))) // #nosec G115 -- len(cols) is the target's column count; a Parquet footer records num_children as int32, so a writable schema has fewer than 2^31 columns
	}
	for i, c := range cols {
		e.cols[i].ch <- feedItem{arrs: c, rel: rel}
	}
	return nil
}

// writeColumnChunk encodes one array into its column writer on the calling
// goroutine.
//
// The levels are the ones pqarrow's path builder derives: for a primitive
// leaf (addTerminalInfo) the leaf's maximum definition level for a chunk with
// no nulls, one below it for a chunk that is all null, the bitmap otherwise;
// for a list of primitives (visitListLike) the usual Dremel levels: a null
// list is one level below an empty list, an empty list one below a present
// element, a null element one below that, and the repetition level is zero at
// each list's first entry and one after. leafFieldNullable follows the same
// rule as the builder's, so the column writer takes the branch (dense or
// spaced) it would have taken through the front end.
//
// scratch is the column's definition-level slice, kept across chunks: the
// column writer encodes the levels before WriteArrowToColumn returns and
// holds no reference to them, so one slice sized for the largest chunk
// serves them all instead of a fresh n-int16 allocation per chunk.
func writeColumnChunk(ctx context.Context, cw file.ColumnChunkWriter, arr arrow.Array, nullable bool, scratch *[]int16) error {
	n := arr.Len()
	if n == 0 {
		return nil
	}
	if la, ok := arr.(*array.List); ok {
		return writeListChunk(ctx, cw, la, nullable)
	}
	if cap(*scratch) < n {
		*scratch = make([]int16, n)
	}
	def := (*scratch)[:n]
	var maxDef int16
	if nullable {
		maxDef = 1
	}
	leafNullable := nullable
	switch {
	case arr.NullN() == 0:
		fill16(def, maxDef)
		leafNullable = false
	case arr.NullN() == n:
		fill16(def, maxDef-1)
	default:
		bits, off := arr.NullBitmapBytes(), arr.Data().Offset()
		for i := range def {
			if bitutil.BitIsSet(bits, off+i) {
				def[i] = maxDef
			} else {
				def[i] = maxDef - 1
			}
		}
	}
	return pqarrow.WriteArrowToColumn(ctx, cw, arr, def, nil, leafNullable)
}

func writeListChunk(ctx context.Context, cw file.ColumnChunkWriter, la *array.List, nullable bool) error {
	n := la.Len()
	off := la.Data().Offset()
	offsets := la.Offsets()[off : off+n+1]
	child := la.ListValues()
	elemNullable := la.DataType().(*arrow.ListType).ElemField().Nullable
	// the levels: a present list is dList, its elements dRep and above
	var dList int16
	if nullable {
		dList = 1
	}
	dRep := dList + 1
	dElem := dRep
	if elemNullable {
		dElem++
	}
	if info := cw.LevelInfo(); info.DefLevel != dElem || info.RepLevel != 1 {
		return fmt.Errorf("list column %s: levels (%d,%d) do not match the writer's (%d,%d)",
			cw.Descr().Name(), dElem, 1, info.DefLevel, info.RepLevel)
	}
	entries := 0
	for i := 0; i < n; i++ {
		entries += max(int(offsets[i+1]-offsets[i]), 1)
	}
	def := make([]int16, 0, entries)
	rep := make([]int16, 0, entries)
	listBits, childBits := la.NullBitmapBytes(), child.NullBitmapBytes()
	childOff := child.Data().Offset()
	childHasNulls := child.NullN() > 0
	for i := 0; i < n; i++ {
		if nullable && la.NullN() > 0 && !bitutil.BitIsSet(listBits, off+i) {
			def = append(def, dList-1)
			rep = append(rep, 0)
			continue
		}
		s, e := int(offsets[i]), int(offsets[i+1])
		if s == e {
			def = append(def, dList)
			rep = append(rep, 0)
			continue
		}
		for k := s; k < e; k++ {
			d := dElem
			if elemNullable && childHasNulls && !bitutil.BitIsSet(childBits, childOff+k) {
				d--
			}
			def = append(def, d)
			if k == s {
				rep = append(rep, 0)
			} else {
				rep = append(rep, 1)
			}
		}
	}
	values := array.NewSlice(child, int64(offsets[0]), int64(offsets[n]))
	defer values.Release()
	// as the builder's addTerminalInfo on the whole child array
	leafNullable := elemNullable && childHasNulls
	return pqarrow.WriteArrowToColumn(ctx, cw, values, def, rep, leafNullable)
}

func fill16(s []int16, v int16) {
	if len(s) == 0 {
		return
	}
	s[0] = v
	for n := 1; n < len(s); n *= 2 {
		copy(s[n:], s[:n])
	}
}
