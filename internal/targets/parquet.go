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
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"math"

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

func arrowSchemaOf(in []frame.Field) *arrow.Schema {
	fields := make([]arrow.Field, len(in))
	for i, fl := range in {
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

// appendColumn hands Arrow a whole column at once.
//
// The per-cell path below it costs a type switch and an interface assertion for
// every value, and on a 333-column output that is billions of them: measured at
// 39M cells a second against 141M for this. A frame's column already holds the
// typed array Arrow wants, so for the kinds stored the way Arrow stores them —
// integers, strings, and timestamps, which this engine keeps as microseconds —
// the array goes across untouched.
//
// A column that has widened is the exception. Its cells no longer all carry the
// column's kind, so there is no single array to hand over and it takes the
// per-cell path, which is what it is for.
func appendColumn(bld array.Builder, c *frame.Column, k frame.Kind) {
	n := c.Len()
	if n == 0 {
		return
	}
	if !c.Uniform() {
		for i := 0; i < n; i++ {
			appendValue(bld, c.At(i), k)
		}
		return
	}

	valid := make([]bool, n)
	anyNull := false
	for i := 0; i < n; i++ {
		valid[i] = !c.IsNull(i)
		anyNull = anyNull || !valid[i]
	}
	if !anyNull {
		// A nil validity slice means "all present", which saves Arrow a pass.
		valid = nil
	}

	d := c.Data()
	switch k {
	case frame.KindInt:
		bld.(*array.Int64Builder).AppendValues(d.Fixed[:n], valid)
	case frame.KindString:
		bld.(*array.StringBuilder).AppendValues(d.Text[:n], valid)
	case frame.KindTimestamp:
		// Stored as microseconds, which is the unit the Arrow field declares.
		ts := make([]arrow.Timestamp, n)
		for i := range ts {
			ts[i] = arrow.Timestamp(d.Fixed[i])
		}
		bld.(*array.TimestampBuilder).AppendValues(ts, valid)
	case frame.KindFloat:
		vs := make([]float64, n)
		for i := range vs {
			vs[i] = math.Float64frombits(uint64(d.Fixed[i]))
		}
		bld.(*array.Float64Builder).AppendValues(vs, valid)
	case frame.KindBool:
		vs := make([]bool, n)
		for i := range vs {
			vs[i] = d.Fixed[i] != 0
		}
		bld.(*array.BooleanBuilder).AppendValues(vs, valid)
	default: // date: stored as microseconds, written as days since the epoch
		for i := 0; i < n; i++ {
			appendValue(bld, c.At(i), k)
		}
	}
}
