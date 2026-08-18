package targets

// Parquet output is what makes this engine's result usable by the rest of the
// Go tooling. `pushparq` commits landed Parquet into Iceberg or Delta without a
// JVM, and it consumes files plus a manifest — so writing Parquet here is what
// closes the loop from "the Go engine computed a result" to "a governed table
// contains it".
//
// arrow-go is used rather than a generic struct-tag Parquet library because the
// schema is only known at run time: it comes from the pipeline document, not
// from a Go type. Building an arrow.Schema from the frame's fields is the
// natural fit, and it is the same library `copyparq` already writes Parquet
// with, so the two agree about types.

import (
	"fmt"
	"os"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"

	"github.com/xogtatech/etl-engine-go/internal/frame"
)

// arrowType maps a frame Kind onto the arrow type the Parquet writer uses.
//
// Timestamps are microseconds in UTC because that is what Iceberg's timestamptz
// expects; writing nanoseconds would land a column the catalog cannot read as a
// timestamp. Dates are date32 for the same reason.
func arrowType(k frame.Kind) arrow.DataType {
	switch k {
	case frame.KindInt:
		return arrow.PrimitiveTypes.Int64
	case frame.KindFloat:
		return arrow.PrimitiveTypes.Float64
	case frame.KindBool:
		return arrow.FixedWidthTypes.Boolean
	case frame.KindDate:
		return arrow.FixedWidthTypes.Date32
	case frame.KindTimestamp:
		return &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}
	default:
		return arrow.BinaryTypes.String
	}
}

func arrowSchema(f *frame.Frame) *arrow.Schema {
	fields := make([]arrow.Field, len(f.Fields))
	for i, fl := range f.Fields {
		fields[i] = arrow.Field{
			Name: fl.Name,
			Type: arrowType(fl.Kind),
			// Every column is nullable. The contract's `keep` says what is
			// projected, not what is guaranteed present, and an outer join can
			// null any column regardless of its source's constraints.
			Nullable: true,
		}
	}
	return arrow.NewSchema(fields, nil)
}

// writeParquet lands the frame as a single Parquet file.
func writeParquet(f *frame.Frame, path string) error {
	schema := arrowSchema(f)
	pool := memory.NewGoAllocator()
	b := array.NewRecordBuilder(pool, schema)
	defer b.Release()

	for _, row := range f.Rows() {
		for i, v := range row {
			appendValue(b.Field(i), v, f.Fields[i].Kind)
		}
	}

	rec := b.NewRecord()
	defer rec.Release()

	fh, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("WRITE_FAILED: %v", err)
	}
	defer fh.Close()

	props := parquet.NewWriterProperties(
		// Snappy is what the rest of the tooling reads by default and is the
		// cheapest codec that every Iceberg reader supports.
		parquet.WithCompression(compress.Codecs.Snappy),
	)
	w, err := pqarrow.NewFileWriter(schema, fh, props, pqarrow.DefaultWriterProps())
	if err != nil {
		return fmt.Errorf("WRITE_FAILED: %v", err)
	}
	if err := w.Write(rec); err != nil {
		w.Close()
		return fmt.Errorf("WRITE_FAILED: %v", err)
	}
	if err := w.Close(); err != nil {
		return fmt.Errorf("WRITE_FAILED: %v", err)
	}
	return nil
}

// appendValue writes one cell, preserving nulls as real Parquet nulls rather
// than as a sentinel — the whole point of carrying Value.Null through the
// engine is that it survives to here.
func appendValue(bld array.Builder, v frame.Value, k frame.Kind) {
	if v.Null {
		bld.AppendNull()
		return
	}
	switch k {
	case frame.KindInt:
		bld.(*array.Int64Builder).Append(v.I)
	case frame.KindFloat:
		bld.(*array.Float64Builder).Append(v.F)
	case frame.KindBool:
		bld.(*array.BooleanBuilder).Append(v.B)
	case frame.KindDate:
		days := arrow.Date32FromTime(v.T.UTC())
		bld.(*array.Date32Builder).Append(days)
	case frame.KindTimestamp:
		bld.(*array.TimestampBuilder).Append(arrow.Timestamp(v.T.UTC().UnixMicro()))
	default:
		bld.(*array.StringBuilder).Append(v.String())
	}
}
