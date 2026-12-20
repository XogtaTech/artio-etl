package sources

// Reading a governed Iceberg table, by catalog and table name rather than by
// path.
//
// Reading the directory instead would be wrong, not merely impolite: an
// overwritten Iceberg table keeps its superseded data files so time travel
// works, so a directory listing returns every generation at once. Going through
// the catalog resolves the current snapshot and returns exactly the rows the
// table holds now.
//
// It is also what connects the lineage graph. A pipeline that reads
// `iceberg://lake/chain.step1_customers` produces an input dataset name equal to
// the previous pipeline's output name, and that equality is the edge.

import (
	"context"
	"fmt"
	"iter"
	"strconv"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/decimal"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/predicate"
)

// readIceberg materialises a governed table through its catalog.
func openIceberg(src contract.Source, cols []contract.Column, cats Catalogs, opt ReadOptions) (*Streamed, error) {
	ds := Dataset{Namespace: "iceberg://" + src.Catalog, Name: src.Table}

	def, ok := cats[src.Catalog]
	if !ok {
		return nil, fmt.Errorf("CONNECTION_UNAVAILABLE: no catalog named %q", src.Catalog)
	}
	if err := def.Validate(src.Catalog); err != nil {
		return nil, err
	}

	parts := strings.Split(src.Table, ".")
	if len(parts) < 2 {
		return nil, fmt.Errorf(
			"MALFORMED_TABLE: %q needs a namespace and a table name", src.Table)
	}

	ctx := context.Background()
	cat, err := openCatalog(ctx, src.Catalog, def)
	if err != nil {
		return nil, err
	}

	tbl, err := cat.LoadTable(ctx, icetable.Identifier(parts))
	if err != nil {
		// The usual cause is an upstream step that has not run yet, which is
		// worth saying rather than leaving as a bare "not found".
		return nil, fmt.Errorf(
			"CONNECTION_UNAVAILABLE: cannot load %s — has the upstream pipeline run? (%v)", src.Table, err)
	}

	// Push the projection into the scan, exactly as the JDBC path pushes it
	// into the SELECT. Iceberg does more with it than a database does: the
	// columns a scan does not ask for are never decoded out of Parquet, and on
	// a wide table that is most of the read.
	//
	// The declared names are resolved against the table's own spelling first.
	// Iceberg field names are case-sensitive and a contract is written by a
	// person, so `CUST_ID` against a `cust_id` column would otherwise be a scan
	// that quietly returns nothing.
	selected, err := selectedFields(tbl.Schema(), cols)
	if err != nil {
		return nil, err
	}

	options := []icetable.ScanOption{icetable.WithSelectedFields(selected...)}
	var residual []*predicate.Expr
	if len(opt.Filters) > 0 {
		// Declared block filters become an Iceberg row filter: manifests,
		// partitions and data files are pruned before any byte moves. The
		// conjuncts Iceberg cannot state exactly as the engine means them stay
		// with the engine (see pushdown.go) rather than failing the read.
		var filterExpr iceberg.BooleanExpression
		filterExpr, residual, err = splitIcebergFilters(opt.Filters, cols)
		if err != nil {
			return nil, err
		}
		if filterExpr != nil {
			options = append(options, icetable.WithRowFilter(filterExpr))
		}
	}
	if src.SnapshotID != "" {
		// A pinned read: the table as it stood at that snapshot, not now.
		id, err := strconv.ParseInt(strings.TrimSpace(src.SnapshotID), 10, 64)
		if err != nil {
			return nil, fmt.Errorf("INVALID_SNAPSHOT: snapshotId %q is not a snapshot id", src.SnapshotID)
		}
		if tbl.SnapshotByID(id) == nil {
			return nil, fmt.Errorf("UNKNOWN_SNAPSHOT: %s has no snapshot %d; it may have expired", src.Table, id)
		}
		options = append(options, icetable.WithSnapshotID(id))
	}
	scan := tbl.Scan(options...)
	fast, err := newFastScan(tbl, scan, cols, opt)
	if err != nil {
		return nil, err
	}
	var (
		schema  *arrow.Schema
		records iter.Seq2[arrow.RecordBatch, error]
	)
	if fast != nil {
		schema = fast.want
	} else {
		schema, records, err = scan.ToArrowRecords(ctx)
		if err != nil {
			return nil, fmt.Errorf("READ_FAILED: %v", err)
		}
	}

	// The declared column type wins, exactly as it does for a JDBC read, so the
	// two engines agree even where Arrow and the contract disagree.
	declared := map[string]string{}
	for _, c := range cols {
		declared[strings.ToLower(c.Name)] = c.Type
	}

	fields := make([]frame.Field, len(schema.Fields()))
	for i, f := range schema.Fields() {
		if isContainerArrow(f.Type) {
			// Containers declare their shape from the Arrow type itself, and a
			// declared container type does not override it. A declared scalar
			// type does: "string" (which is also what an untyped column is)
			// asks for the cell as text, and the frame's field must say so,
			// because a field that calls a column text while the column holds
			// a list is a frame the writers cannot read.
			fields[i] = fieldFromArrow(f.Name, f.Type)
			if t, ok := declared[strings.ToLower(f.Name)]; ok && !isContainerKind(frame.FieldFromContract(f.Name, t).Kind) {
				if kind, _, _, _ := frame.TypeFromContract(t); kind != frame.KindString {
					return nil, fmt.Errorf("column %q is %s in the table and cannot be read as %q; declare it as an array, map or struct type, or as string", f.Name, f.Type, t)
				}
				fields[i] = frame.Field{Name: f.Name, Kind: frame.KindString}
			}
			continue
		}
		k := kindFromArrow(f.Type)
		precision, scale := arrowDecimalType(f.Type)
		if t, ok := declared[strings.ToLower(f.Name)]; ok {
			// A declared type wins, and carries its own precision and scale:
			// dropping them here rebuilt the column at scale zero, which
			// renders the unscaled integer rather than the number.
			declaredKind, p, sc, err := frame.TypeFromContract(t)
			if err != nil {
				return nil, fmt.Errorf("column %q: %w", f.Name, err)
			}
			k, precision, scale = declaredKind, p, sc
		}
		if k == frame.KindDecimal && precision > decimal.MaxPrecision {
			return nil, fmt.Errorf(
				"column %q is decimal(%d,%d): this engine carries %d significant "+
					"digits exactly, as Spark and Iceberg do, and will not read a wider one as a float",
				f.Name, precision, scale, decimal.MaxPrecision)
		}
		if k == frame.KindDecimal {
			fields[i] = frame.DecimalField(f.Name, precision, scale)

			continue
		}
		fields[i] = frame.Field{Name: f.Name, Kind: k}
	}

	// An Arrow record is already a batch of columns, so it is the natural unit
	// to hand on: no batch size to choose, and the boundaries are the ones the
	// Parquet files were written with.
	batches := func(yield func(*frame.Frame, error) bool) {
		records(func(rec arrow.RecordBatch, err error) bool {
			if err != nil {
				yield(nil, fmt.Errorf("READ_FAILED: %v", err))
				return false
			}
			b, err := frameFromRecord(rec, fields)
			if err != nil {
				yield(nil, err)
				return false
			}
			return yield(b, nil)
		})
	}

	if fast != nil {
		fast.fields = fields
		fast.index, err = filterIndex(fields, cols, fast.exprs)
		if err != nil {
			return nil, err
		}
		fctx := opt.Ctx
		if fctx == nil {
			fctx = ctx
		}
		fast.positions, fast.keepRows = opt.Positions, opt.Keep
		outFields := fields
		if opt.Positions {
			outFields = append(append([]frame.Field{}, fields...), frame.Field{Name: PositionField, Kind: frame.KindInt})
		}
		st := &Streamed{Fields: outFields, Dataset: ds, Batches: fast.stream(fctx), Residual: residual, filtersApplied: true}
		if src.SnapshotID != "" {
			st.Snapshot, st.Replayable = strings.TrimSpace(src.SnapshotID), true
		} else if cur := tbl.CurrentSnapshot(); cur != nil {
			st.Snapshot, st.Replayable = strconv.FormatInt(cur.SnapshotID, 10), true
		}
		return st, nil
	}
	return &Streamed{Fields: fields, Dataset: ds, Batches: batches, Residual: residual}, nil
}

// frameFromRecord turns one Arrow batch into a frame.
//
// Column at a time where the types line up (bulkFromArrow), cell at a time
// where they do not. Both paths produce the same frame; the fast one just does
// not build a Value to get there.
func frameFromRecord(rec arrow.RecordBatch, fields []frame.Field) (*frame.Frame, error) {
	n := int(rec.NumRows())
	b := frame.NewSized(fields, n)
	for c := range fields {
		col := rec.Column(c)
		if isContainerArrow(col.DataType()) {
			if err := fillContainer(b.Col(c), col, fields[c]); err != nil {
				return nil, err
			}
			continue
		}
		if bulkFromArrow(b.Col(c), col, fields[c]) {
			continue
		}
		for r := 0; r < n; r++ {
			b.Col(c).Append(valueFromArrow(col, r, fields[c]))
		}
	}
	return b, nil
}

func kindFromArrow(t arrow.DataType) frame.Kind {
	switch t.ID() {
	case arrow.INT8, arrow.INT16, arrow.INT32, arrow.INT64,
		arrow.UINT8, arrow.UINT16, arrow.UINT32, arrow.UINT64:
		return frame.KindInt
	case arrow.FLOAT16, arrow.FLOAT32, arrow.FLOAT64:
		return frame.KindFloat
	case arrow.DECIMAL128, arrow.DECIMAL256:
		// Decimals mapped to KindFloat here, which meant a table read from
		// Iceberg lost its exactness at the door — and Iceberg to ETL to
		// Iceberg is the path this engine is actually used on.
		return frame.KindDecimal
	case arrow.BOOL:
		return frame.KindBool
	case arrow.DATE32, arrow.DATE64:
		return frame.KindDate
	case arrow.TIMESTAMP:
		return frame.KindTimestamp
	default:
		return frame.KindString
	}
}

// valueFromArrow reads one cell, preserving nulls.
//
// Takes the whole declared field rather than its Kind: a decimal declared at a
// scale the table does not store has to be rescaled, and a Kind alone cannot
// say which scale was asked for.
func valueFromArrow(col arrow.Array, i int, want frame.Field) frame.Value {
	k := want.Kind
	if col.IsNull(i) {
		return frame.NullOf(k)
	}
	switch a := col.(type) {
	case *array.Int64:
		return coerceInt(a.Value(i), k)
	case *array.Int32:
		return coerceInt(int64(a.Value(i)), k)
	case *array.Float64:
		return coerceFloat(a.Value(i), k)
	case *array.Float32:
		return coerceFloat(float64(a.Value(i)), k)
	case *array.Boolean:
		return frame.Bool(a.Value(i))
	case *array.String:
		if k == frame.KindString {
			return frame.Str(a.Value(i))
		}
		return parseIntoField(a.Value(i), want)
	case *array.LargeString:
		return frame.Str(a.Value(i))
	case *array.Date32:
		return frame.Date(a.Value(i).ToTime().UTC())
	case *array.Timestamp:
		unit := arrow.Microsecond
		if tt, ok := a.DataType().(*arrow.TimestampType); ok {
			unit = tt.Unit
		}
		return frame.Time(a.Value(i).ToTime(unit).UTC())
	case *array.Decimal128:
		dt := a.DataType().(*arrow.Decimal128Type)
		if k == frame.KindDecimal {
			// Arrow's 128 bits are the engine's: no big.Int on the way.
			n := a.Value(i)
			return decimalAt(decimal.Int128{Hi: n.HighBits(), Lo: n.LowBits()}, dt.Scale, want.Scale())
		}
		// The column was declared double, so the operator asked for a float.
		return frame.Float(a.Value(i).ToFloat64(dt.Scale))
	case *array.Decimal256:
		dt := a.DataType().(*arrow.Decimal256Type)
		if k == frame.KindDecimal {
			u, ok := decimal.FromBig(a.Value(i).BigInt())
			if !ok || !u.FitsPrecision(decimal.MaxPrecision) {
				return frame.NullOf(frame.KindDecimal)
			}
			return decimalAt(u, dt.Scale, want.Scale())
		}

		return frame.Float(a.Value(i).ToFloat64(dt.Scale))
	}
	return frame.Str(col.ValueStr(i))
}

func coerceInt(v int64, k frame.Kind) frame.Value {
	switch k {
	case frame.KindFloat:
		return frame.Float(float64(v))
	case frame.KindString:
		return frame.Str(fmt.Sprint(v))
	case frame.KindTimestamp:
		return frame.Time(time.UnixMicro(v).UTC())
	default:
		return frame.Int(v)
	}
}

func coerceFloat(v float64, k frame.Kind) frame.Value {
	switch k {
	case frame.KindInt:
		return frame.Int(int64(v))
	case frame.KindString:
		return frame.Str(fmt.Sprint(v))
	default:
		return frame.Float(v)
	}
}

// selectedFields resolves the declared columns against the table's schema,
// returning the names the scan should ask for.
//
// A block that declares no columns reads the table as it is, which is the
// contract's "everything" and the only case where a full scan is what was
// asked for.
func selectedFields(schema *iceberg.Schema, cols []contract.Column) ([]string, error) {
	if len(cols) == 0 {
		return nil, nil
	}
	actual := map[string]string{}
	for _, f := range schema.Fields() {
		actual[strings.ToLower(f.Name)] = f.Name
	}
	out := make([]string, 0, len(cols))
	for _, c := range cols {
		name, ok := actual[strings.ToLower(c.Name)]
		if !ok {
			return nil, fmt.Errorf(
				"COLUMN_NOT_FOUND: the table has no column %q", c.Name)
		}
		out = append(out, name)
	}
	return out, nil
}

// ScanTable materialises rows from an already-opened Iceberg table.
//
// It exists for the merge path, which has to read a table it is about to write
// to: closing a row means re-emitting it with an end date, and that needs the
// row's current values. Reading it here rather than in the writer keeps one
// implementation of Arrow-to-frame conversion, so a merge and a source read
// cannot disagree about a type or a null.
//
// The filter is pushed into the scan, so a merge reads the open rows for the
// keys it carries rather than the table.
func ScanTable(ctx context.Context, tbl *icetable.Table, filter iceberg.BooleanExpression) (*frame.Frame, error) {
	var out *frame.Frame
	err := ScanTableBatches(ctx, tbl, filter, func(batch *frame.Frame) error {
		if out == nil {
			out = frame.New(batch.Fields)
		}
		for r := 0; r < batch.NumRows(); r++ {
			row := make([]frame.Value, len(batch.Fields))
			batch.RowInto(r, row)
			if err := out.Append(row); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if out == nil {
		fields, err := scanFields(ctx, tbl, filter)
		if err != nil {
			return nil, err
		}
		out = frame.New(fields)
	}
	return out, nil
}

// ScanTableBatches reads the table one Arrow batch at a time and hands each
// to `each` as a frame that is dropped when `each` returns. A merge over ten
// million open rows walks them this way, keeping only the rows it closes,
// instead of holding the whole table beside the batch it is merging.
func ScanTableBatches(ctx context.Context, tbl *icetable.Table, filter iceberg.BooleanExpression, each func(*frame.Frame) error) error {
	options := []icetable.ScanOption{}
	if filter != nil {
		options = append(options, icetable.WithRowFilter(filter))
	}
	schema, records, err := tbl.Scan(options...).ToArrowRecords(ctx)
	if err != nil {
		return fmt.Errorf("READ_FAILED: %v", err)
	}
	fields, err := fieldsFromArrowSchema(schema)
	if err != nil {
		return err
	}

	var scanErr error
	records(func(rec arrow.RecordBatch, err error) bool {
		if err != nil {
			scanErr = fmt.Errorf("READ_FAILED: %v", err)
			return false
		}
		batch, err := frameFromRecord(rec, fields)
		if err != nil {
			scanErr = err
			return false
		}
		if err := each(batch); err != nil {
			scanErr = err
			return false
		}
		return true
	})
	return scanErr
}

func fieldsFromArrowSchema(schema *arrow.Schema) ([]frame.Field, error) {
	fields := make([]frame.Field, len(schema.Fields()))
	for i, f := range schema.Fields() {
		if isContainerArrow(f.Type) {
			fields[i] = fieldFromArrow(f.Name, f.Type)
			continue
		}
		// Precision and scale belong to the type. Without them this path —
		// which is what a merge and a history read use — rebuilt every
		// decimal column at scale zero, so 123.45 came back as 12345.
		kind := kindFromArrow(f.Type)
		if kind == frame.KindDecimal {
			precision, scale := arrowDecimalType(f.Type)
			if precision < 1 || scale < 0 || scale > precision {
				// Arrow allows a negative scale; Parquet and Iceberg do not, and
				// frame.DecimalField panics on one. A file that breaks the spec
				// is refused rather than crashing the read.
				return nil, fmt.Errorf("READ_FAILED: column %q is decimal(%d,%d): precision must be at least 1 and scale between 0 and the precision", f.Name, precision, scale)
			}
			if precision > decimal.MaxPrecision {
				// A Decimal256 past 38 digits has no exact form here; its
				// text keeps every digit.
				fields[i] = frame.Field{Name: f.Name, Kind: frame.KindString}
				continue
			}
			fields[i] = frame.DecimalField(f.Name, precision, scale)

			continue
		}
		fields[i] = frame.Field{Name: f.Name, Kind: kind}
	}
	return fields, nil
}

// UnsupportedDecimals names any column in a schema whose decimal is wider than
// this engine carries exactly.
//
// The read path refuses these when it opens. This is the same check for the
// scan path, which has no schema of its own to consult and would otherwise
// truncate per row.
func UnsupportedDecimals(fields []frame.Field) error {
	for _, f := range fields {
		if f.Kind == frame.KindDecimal && f.Precision() > decimal.MaxPrecision {
			return fmt.Errorf(
				"column %q is decimal(%d,%d): this engine carries %d significant digits exactly",
				f.Name, f.Precision(), f.Scale(), decimal.MaxPrecision)
		}
	}

	return nil
}

// scanFields is the frame shape a scan would produce, for a scan that
// produced no batch at all.
func scanFields(ctx context.Context, tbl *icetable.Table, filter iceberg.BooleanExpression) ([]frame.Field, error) {
	options := []icetable.ScanOption{}
	if filter != nil {
		options = append(options, icetable.WithRowFilter(filter))
	}
	schema, _, err := tbl.Scan(options...).ToArrowRecords(ctx)
	if err != nil {
		return nil, fmt.Errorf("READ_FAILED: %v", err)
	}
	return fieldsFromArrowSchema(schema)
}

// arrowDecimalType reads an Arrow decimal's precision and scale; zero for any
// other type.
func arrowDecimalType(t arrow.DataType) (int32, int32) {
	switch dt := t.(type) {
	case *arrow.Decimal128Type:
		return dt.Precision, dt.Scale
	case *arrow.Decimal256Type:
		return dt.Precision, dt.Scale
	}

	return 0, 0
}

// decimalAt reads a stored value at the scale the column was declared with.
//
// The two are usually the same and were assumed to be: the declared scale was
// put on the field while the stored unscaled integer was kept as it was, so a
// table storing 123.45 at scale 2, declared at scale 4, produced 12345 read as
// scale 4 — 1.2345, a hundredth of the real figure. Rescaling is exact or it
// is a null; there is no rounding here, because a declaration that cannot hold
// the data is a contract error rather than a rounding instruction.
func decimalAt(unscaled decimal.Int128, stored, declared int32) frame.Value {
	if declared == stored {
		return frame.DecimalOf(unscaled, stored, 0)
	}
	moved, err := decimal.RescaleWide(unscaled, stored, declared)
	if err != nil {
		return frame.NullOf(frame.KindDecimal)
	}

	return frame.DecimalOf(moved, declared, 0)
}
