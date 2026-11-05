package targets

import (
	"context"
	"fmt"
	"io"
	"os"
	"runtime"
	"sync"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

// Column-parallel Parquet encoding.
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
// A file whose columns are all flat is therefore written through the Parquet
// writer directly, one goroutine per column of each row group. The definition
// levels of a flat column are what pqarrow's level builder produces for it (all
// present, all null, or the validity bitmap), so the pages, statistics, page
// index and footer are byte for byte the serial file's. A schema with a list,
// map or struct column keeps the serial front end, whose level builder knows
// the nesting.
//
// The column goroutines of every writer in the process share one bound of
// GOMAXPROCS slots, so a wide table across several writers does not hold
// hundreds of page buffers and compressors at once. SNOOK_PQ_PARALLEL_COLS=0
// turns the parallel path off for comparison.

var parallelColumns = os.Getenv("SNOOK_PQ_PARALLEL_COLS") != "0"

// encodeSlots bounds the column encodes in flight across the process.
var encodeSlots = make(chan struct{}, max(runtime.GOMAXPROCS(0), 1))

// rowGroupEncoder is the file-level Parquet writer behind a Writer.
type rowGroupEncoder interface {
	writeRowGroup(rg rowGroupData) error
	Close() error
}

// serialEncoder is the Arrow front end, a column at a time.
type serialEncoder struct{ pq *pqarrow.FileWriter }

func (e serialEncoder) writeRowGroup(rg rowGroupData) error {
	e.pq.NewRowGroup()
	for _, c := range rg.cols {
		if err := e.pq.WriteColumnChunked(c, 0, int64(rg.rows)); err != nil {
			return err
		}
	}
	return nil
}

func (e serialEncoder) Close() error { return e.pq.Close() }

// parallelEncoder writes flat columns on their own goroutines.
type parallelEncoder struct {
	fw       *file.Writer
	nullable []bool // per column, from the Arrow schema
	arrProps pqarrow.ArrowWriterProperties
}

// flatSchema says whether every column is a single Parquet leaf whose levels
// this file can derive itself.
func flatSchema(schema *arrow.Schema) bool {
	for _, f := range schema.Fields() {
		id := f.Type.ID()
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
	if !parallelColumns || !flatSchema(schema) {
		pq, err := pqarrow.NewFileWriter(schema, sink, props, arrProps)
		if err != nil {
			return nil, err
		}
		return serialEncoder{pq}, nil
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

func (e *parallelEncoder) Close() error { return e.fw.Close() }

func (e *parallelEncoder) writeRowGroup(rg rowGroupData) error {
	rgw, err := e.fw.AppendBufferedRowGroupChecked()
	if err != nil {
		return err
	}
	cws := make([]file.ColumnChunkWriter, len(rg.cols))
	for i := range rg.cols {
		if cws[i], err = rgw.Column(i); err != nil {
			return err
		}
	}
	errs := make([]error, len(rg.cols))
	var wg sync.WaitGroup
	for i := range rg.cols {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			encodeSlots <- struct{}{}
			defer func() { <-encodeSlots }()
			errs[i] = writeFlatColumn(cws[i], rg.cols[i].Chunks(), e.nullable[i], &e.arrProps)
		}(i)
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			return fmt.Errorf("column %d: %v", i, err)
		}
	}
	// Close flushes the column chunks to the sink in schema order and
	// finishes the row group's metadata.
	return rgw.Close()
}

// writeFlatColumn encodes one column's chunks on the calling goroutine.
//
// The definition levels are the ones pqarrow's path builder derives for a
// primitive leaf (addTerminalInfo): the leaf's maximum level for a chunk with
// no nulls, one below it for a chunk that is all null, the bitmap otherwise.
// leafFieldNullable follows the same rule, so the column writer takes the same
// branch (dense or spaced) it would have taken through the front end.
func writeFlatColumn(cw file.ColumnChunkWriter, chunks []arrow.Array, nullable bool, arrProps *pqarrow.ArrowWriterProperties) error {
	ctx := pqarrow.NewArrowWriteContext(context.Background(), arrProps)
	var levels []int16
	for _, arr := range chunks {
		n := arr.Len()
		if n == 0 {
			continue
		}
		if cap(levels) < n {
			levels = make([]int16, n)
		}
		def := levels[:n]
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
		if err := pqarrow.WriteArrowToColumn(ctx, cw, arr, def, nil, leafNullable); err != nil {
			return err
		}
	}
	return nil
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
