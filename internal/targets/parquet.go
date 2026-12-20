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
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/xogtatech/artio-etl/internal/decimal"
	"math"

	"github.com/xogtatech/artio-etl/internal/frame"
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
			Type: arrowTypeOf(fl),
			// Every column is nullable. The contract's `keep` says what is
			// projected, not what is guaranteed present, and an outer join can
			// null any column regardless of its source's constraints.
			Nullable: true,
		}
	}
	return arrow.NewSchema(fields, nil)
}

// arrowTypeOf maps a declared field onto its Arrow type, recursing through
// containers: array<string> becomes a list of strings, struct<...> a struct
// of its children. Scalar leaves go through arrowType as always.
func arrowTypeOf(f frame.Field) arrow.DataType {
	switch f.Kind {
	case frame.KindList:
		elem := frame.KindString
		if f.Elem != nil {
			elem = f.Elem.Kind
		}
		return arrow.ListOf(arrowTypeOf(frame.Field{Kind: elem}))
	case frame.KindStruct:
		fields := make([]arrow.Field, 0, len(f.Child))
		for _, cf := range f.Child {
			fields = append(fields, arrow.Field{
				Name: cf.Name, Type: arrowTypeOf(cf), Nullable: true,
			})
		}
		return arrow.StructOf(fields...)
	case frame.KindMap:
		key := frame.KindString
		val := frame.KindString
		if f.Elem != nil && len(f.Elem.Child) == 2 {
			key = f.Elem.Child[0].Kind
			val = f.Elem.Child[1].Kind
		}
		return arrow.MapOf(arrowTypeOf(frame.Field{Kind: key}), arrowTypeOf(frame.Field{Kind: val}))
	case frame.KindDecimal:
		// Decimal128 with the column's declared precision and scale, which is
		// what Parquet, Iceberg and every engine reading them expect. The
		// values stored are the unscaled integers the frame already holds, so
		// nothing is converted on the way out — writing a decimal as a double
		// here would have undone the exactness at the last step.
		//
		// In the file a decimal of up to 9 digits is an INT32, up to 18 an
		// INT64 and a wider one a FIXED_LEN_BYTE_ARRAY of the fewest bytes
		// its precision needs — what Spark and Iceberg's own writers produce
		// (parquet.WithStoreDecimalAsInteger, set in decimalProps).
		return &arrow.Decimal128Type{Precision: f.Precision(), Scale: f.Scale()}
	default:
		return arrowType(f.Kind)
	}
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
	case frame.KindDecimal:
		u := v.Unscaled()
		bld.(*array.Decimal128Builder).Append(decimal128.New(u.Hi, u.Lo))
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
	appendColumnRange(bld, c, k, 0, c.Len())
}

// appendColumnRange appends the column's rows [from, to) to the builder: what
// a write in batches asks for, one batch at a time.
func appendColumnRange(bld array.Builder, c *frame.Column, k frame.Kind, from, to int) {
	n := to - from
	if n <= 0 {
		return
	}
	switch k {
	case frame.KindList:
		lb := bld.(*array.ListBuilder)
		vb := lb.ValueBuilder()
		elemK := c.ElemField().Kind
		for i := from; i < to; i++ {
			if c.IsNull(i) {
				lb.AppendNull()
				continue
			}
			lb.Append(true)
			cell := c.At(i)
			for j := 0; j < cell.ListLen(); j++ {
				appendValue(vb, cell.ListAt(j), elemK)
			}
		}
		return
	case frame.KindStruct:
		sb := bld.(*array.StructBuilder)
		childFields := c.ChildFields()
		for i := from; i < to; i++ {
			if c.IsNull(i) {
				sb.AppendNull()
				continue
			}
			sb.Append(true)
			cell := c.At(i)
			for fi := range childFields {
				appendValue(sb.FieldBuilder(fi), cell.StructAt(fi), childFields[fi].Kind)
			}
		}
		return
	case frame.KindMap:
		mb := bld.(*array.MapBuilder)
		kb := mb.KeyBuilder()
		ivb := mb.ItemBuilder()
		childFields := c.ChildFields()
		keyK := childFields[0].Kind
		valK := childFields[1].Kind
		for i := from; i < to; i++ {
			if c.IsNull(i) {
				mb.AppendNull()
				continue
			}
			mb.Append(true)
			cell := c.At(i)
			for j := 0; j < cell.MapLen(); j++ {
				appendValue(kb, cell.MapKey(j), keyK)
				appendValue(ivb, cell.MapValue(j), valK)
			}
		}
		return
	}
	if !c.Uniform() {
		for i := from; i < to; i++ {
			appendValue(bld, c.At(i), k)
		}
		return
	}

	valid := make([]bool, n)
	anyNull := false
	for i := from; i < to; i++ {
		valid[i-from] = !c.IsNull(i)
		anyNull = anyNull || !valid[i-from]
	}
	if !anyNull {
		// A nil validity slice means "all present", which saves Arrow a pass.
		valid = nil
	}

	d := c.Data()
	switch k {
	case frame.KindInt:
		bld.(*array.Int64Builder).AppendValues(d.Fixed[from:to], valid)
	case frame.KindString:
		bld.(*array.StringBuilder).AppendValues(d.Text[from:to], valid)
	case frame.KindTimestamp:
		// Stored as microseconds, which is the unit the Arrow field declares.
		ts := make([]arrow.Timestamp, n)
		for i := range ts {
			ts[i] = arrow.Timestamp(d.Fixed[from+i])
		}
		bld.(*array.TimestampBuilder).AppendValues(ts, valid)
	case frame.KindDecimal:
		vs := make([]decimal128.Num, n)
		if d.Hi != nil {
			// A column holding wide values: both words of each.
			for i := range vs {
				u := decimal.FromParts(d.Hi[from+i], d.Fixed[from+i])
				vs[i] = decimal128.New(u.Hi, u.Lo)
			}
		} else {
			for i := range vs {
				vs[i] = decimal128.FromI64(d.Fixed[from+i])
			}
		}
		bld.(*array.Decimal128Builder).AppendValues(vs, valid)
	case frame.KindFloat:
		vs := make([]float64, n)
		for i := range vs {
			vs[i] = math.Float64frombits(uint64(d.Fixed[from+i])) // #nosec G115 -- a float cell's Fixed slot holds the float64's raw bits (frame.PackFloat); uint64 hands the same bits to Float64frombits
		}
		bld.(*array.Float64Builder).AppendValues(vs, valid)
	case frame.KindBool:
		vs := make([]bool, n)
		for i := range vs {
			vs[i] = d.Fixed[from+i] != 0
		}
		bld.(*array.BooleanBuilder).AppendValues(vs, valid)
	default: // date: stored as microseconds, written as days since the epoch
		for i := from; i < to; i++ {
			appendValue(bld, c.At(i), k)
		}
	}
}
