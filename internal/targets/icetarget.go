package targets

import (
	"context"
	"fmt"
	"strings"

	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icecatalog "github.com/xogtatech/artio-ingest/third_party/iceberg-go/catalog"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/memory"
	"github.com/xogtatech/artio-etl/internal/sources"
)

// The Iceberg target: a frame committed to a table through a catalog.
//
// The engine's first design stopped at landed files, leaving the commit to
// artio-load. That still holds for a file target. A catalog target commits
// here, because the historized merge (ADR 0002) is this engine's and nobody
// else's: closing a key's open version when a tracked column changes is a
// question about the incoming frame and the table together, and only the
// process holding the frame can answer it.
//
// Modes:
//
//	overwrite  replace every row in the table with the frame
//	append     add the frame's rows as a new snapshot
//	scd2       historized merge: MergeSpec with retention "historized"
//
// A table that does not exist is created from the frame's schema, plus the
// three metadata columns for scd2, so a first run needs no provisioning
// step. The namespace is created too.

// IcebergWrite is one target's outcome, in the run manifest's shape.
type IcebergWrite struct {
	Written
	Merge *MergeResult `json:"merge,omitempty"`
}

// Default names for the scd2 metadata columns when the load does not name
// them. They are what a reader of the table looks for.
const (
	DefaultEffectiveTo = "effective_to"
	DefaultCurrentFlag = "is_current"
	DefaultDeletedFlag = "is_deleted"
)

// WriteIceberg commits f to the target's table in the target's catalog.
func WriteIceberg(ctx context.Context, cat icecatalog.Catalog, t contract.Target, f *frame.Frame, params map[string]string) (*IcebergWrite, error) {
	ident := identifier(t.Table)
	if len(ident) < 2 {
		return nil, fmt.Errorf("INVALID_TARGET: iceberg table %q must be namespace.table", t.Table)
	}
	load := t.Load
	if load.Mode == "scd2" {
		if load.EffectiveTo == "" {
			load.EffectiveTo = DefaultEffectiveTo
		}
		if load.CurrentFlag == "" {
			load.CurrentFlag = DefaultCurrentFlag
		}
		if load.DeletedFlag == "" {
			load.DeletedFlag = DefaultDeletedFlag
		}
	}

	var err error
	if load.Mode == "scd2" {
		// The merge reads and writes the interval columns on the frame
		// itself: every incoming row is an open version until the merge
		// says otherwise.
		if f, err = withHistoryColumns(f, load); err != nil {
			return nil, err
		}
	}
	tbl, err := ensureTable(ctx, cat, ident, f, load)
	if err != nil {
		return nil, err
	}
	out := &IcebergWrite{Written: Written{Table: t.Table, Format: "iceberg", Mode: load.Mode, RowCount: f.NumRows()}}

	switch load.Mode {
	case "overwrite", "append":
		// An overwrite owns the whole table, or only the rows its filter
		// names: "business_date = '2026-09-02'" replaces one day and keeps
		// the rest.
		var scope iceberg.BooleanExpression = iceberg.AlwaysTrue{}
		if load.Mode == "overwrite" && strings.TrimSpace(load.OverwriteFilter) != "" {
			kinds := map[string]frame.Kind{}
			for i, name := range f.Names() {
				kinds[strings.ToLower(name)] = f.Col(i).Kind()
			}
			expr, err := sources.IcebergFilter(load.OverwriteFilter, kinds)
			if err != nil {
				return nil, fmt.Errorf("UNSUPPORTED_FILTER: overwriteFilter %q: %v", load.OverwriteFilter, err)
			}
			scope = expr
		}
		if f.NumRows() == 0 {
			if load.Mode == "overwrite" {
				// An overwrite with nothing to write still means "the rows in
				// scope are gone"; a delete of them is that commit.
				txn := tbl.NewTransaction()
				if err := txn.Delete(ctx, scope, nil); err != nil {
					return nil, fmt.Errorf("WRITE_FAILED: %v", err)
				}
				if _, err := txn.Commit(ctx); err != nil {
					return nil, fmt.Errorf("WRITE_FAILED: %v", err)
				}
			}
			return out, nil
		}
		if _, whole := scope.(iceberg.AlwaysTrue); whole || load.Mode == "append" {
			if plan, ok := planFast(ctx, tbl, f.Fields); ok {
				return writeIcebergFast(ctx, plan, t, load, frameStream(f, writeBatchRows), scope, plan.writersFor(f.NumRows()), memory.Budget{})
			}
		}
		rdr := newFrameBatches(f, writeBatchRows)
		defer rdr.Release()
		txn := tbl.NewTransaction()
		if load.Mode == "overwrite" {
			err = txn.Overwrite(ctx, rdr, nil, icetable.WithOverwriteFilter(scope))
		} else {
			err = txn.Append(ctx, rdr, nil)
		}
		if err == nil {
			err = rdr.Err()
		}
		if err != nil {
			return nil, fmt.Errorf("WRITE_FAILED: %s: %v", load.Mode, err)
		}
		if _, err := txn.Commit(ctx); err != nil {
			return nil, fmt.Errorf("WRITE_FAILED: %v", err)
		}
		return out, nil

	case "scd2":
		spec, err := scd2MergeSpec(load, params)
		if err != nil {
			return nil, err
		}
		res, err := MergeIceberg(ctx, tbl, f, spec)
		if err != nil {
			return nil, err
		}
		out.Merge = res
		out.RowCount = res.RowsWritten
		return out, nil
	}
	return nil, fmt.Errorf("UNSUPPORTED_LOAD_MODE: %q on an iceberg target", load.Mode)
}

// scd2MergeSpec turns the load block into the merge's specification.
func scd2MergeSpec(load contract.Load, params map[string]string) (MergeSpec, error) {
	if len(load.Keys) == 0 {
		return MergeSpec{}, fmt.Errorf("MISSING_MERGE_KEYS: an scd2 load needs keys")
	}
	if load.EffectiveFrom == "" {
		return MergeSpec{}, fmt.Errorf("MISSING_EFFECTIVE_FROM: an scd2 load needs effectiveFrom, the input column carrying when a version starts")
	}
	strategy := load.Strategy
	if strategy == "" {
		strategy = "auto"
	}
	spec := MergeSpec{
		Keys:      load.Keys,
		Strategy:  strategy,
		Retention: RetainHistory,
		History: &HistorySpec{
			CurrentFlag:   load.CurrentFlag,
			EffectiveTo:   load.EffectiveTo,
			EffectiveFrom: load.EffectiveFrom,
			DeletedFlag:   load.DeletedFlag,
		},
		TrackedColumns: load.TrackedColumns,
		Completeness:   Delta,
	}
	if load.Deletes != nil {
		switch load.Deletes.DetectedBy {
		case "operation":
			spec.Deletes = &DeleteSpec{OperationColumn: load.Deletes.OperationColumn, Codes: load.Deletes.Codes}
		case "absence":
			spec.Completeness = Snapshot
			at, ok := params[load.Deletes.SnapshotAtParameter]
			if !ok || at == "" {
				return MergeSpec{}, fmt.Errorf("MISSING_SNAPSHOT_AT: deletes.detectedBy absence needs --param %s=<instant>", load.Deletes.SnapshotAtParameter)
			}
			v := frame.Value{Kind: frame.KindString, S: at}
			spec.SnapshotAt = &v
		case "none", "":
		default:
			return MergeSpec{}, fmt.Errorf("UNSUPPORTED_DELETES: detectedBy %q is operation, absence or none", load.Deletes.DetectedBy)
		}
	}
	return spec, nil
}

// ensureTable loads the table or creates it from the frame's schema.
func ensureTable(ctx context.Context, cat icecatalog.Catalog, ident icetable.Identifier, f *frame.Frame, load contract.Load) (*icetable.Table, error) {
	tbl, err := cat.LoadTable(ctx, ident)
	if err == nil {
		return tbl, nil
	}
	if !isNotFound(err) {
		return nil, fmt.Errorf("CONNECTION_UNAVAILABLE: loading %s: %v", strings.Join(ident, "."), err)
	}
	// Only the schema is needed to create the table; no record is built.
	arrowSchema := arrowSchemaOf(f.Fields)
	schema, err := icetable.ArrowSchemaToIcebergWithFreshIDs(arrowSchema, true)
	if err != nil {
		return nil, fmt.Errorf("WRITE_FAILED: schema for %s: %v", strings.Join(ident, "."), err)
	}
	ns := ident[:len(ident)-1]
	// Asked before created: a principal allowed to use a database and not
	// to make one — the least privilege a governed catalog hands out — was
	// refused here on a database that already existed, because the create
	// came first and its refusal was not "exists".
	present, err := cat.CheckNamespaceExists(ctx, ns)
	if err != nil {
		return nil, fmt.Errorf("WRITE_FAILED: namespace %s: %v", strings.Join(ns, "."), err)
	}
	if !present {
		if err := cat.CreateNamespace(ctx, ns, nil); err != nil && !isAlreadyExists(err) {
			return nil, fmt.Errorf("WRITE_FAILED: namespace %s: %v", strings.Join(ns, "."), err)
		}
	}
	tbl, err = cat.CreateTable(ctx, ident, schema, icecatalog.WithProperties(CreateProperties()))
	if err != nil {
		return nil, fmt.Errorf("WRITE_FAILED: creating %s: %v", strings.Join(ident, "."), err)
	}
	return tbl, nil
}

// CreateProperties are the properties of a table this engine creates: format
// version 2, and Snappy with v1 data pages for every Parquet file written into
// it, by this engine's writer or by iceberg-go's. That is the floor of
// Cloudera CDP 7.1.9: Iceberg 1.3 reads v2 and not v3, and its Hive and Impala
// read these files (icebergParquetProps says why the codec and pages).
func CreateProperties() iceberg.Properties {
	return iceberg.Properties{
		icetable.PropertyFormatVersion:       "2",
		icetable.ParquetCompressionKey:       "snappy",
		icetable.DeleteParquetCompressionKey: "snappy",
		icetable.ParquetPageVersionKey:       "1",
		icetable.DeleteParquetPageVersionKey: "1",
	}
}

func identifier(table string) icetable.Identifier {
	return icetable.Identifier(strings.Split(strings.TrimSpace(table), "."))
}

func isNotFound(err error) bool {
	m := strings.ToLower(err.Error())
	return strings.Contains(m, "not found") || strings.Contains(m, "does not exist") || strings.Contains(m, "no such table") || strings.Contains(m, "nosuchtable")
}

func isAlreadyExists(err error) bool {
	m := strings.ToLower(err.Error())
	return strings.Contains(m, "already exist")
}

// withHistoryColumns returns the frame with the scd2 interval columns
// present: the current flag true, the end date null (typed like the start
// date, since closing a row copies one into the other), the deleted flag
// false. Columns the frame already carries are kept as they are.
func withHistoryColumns(f *frame.Frame, load contract.Load) (*frame.Frame, error) {
	has := map[string]bool{}
	fromKind := frame.KindString
	for _, fld := range f.Fields {
		has[fld.Name] = true
		if fld.Name == load.EffectiveFrom {
			fromKind = fld.Kind
		}
	}
	if !has[load.EffectiveFrom] {
		return nil, fmt.Errorf("MISSING_EFFECTIVE_FROM: the frame has no column %q", load.EffectiveFrom)
	}
	type extra struct {
		field frame.Field
		value frame.Value
	}
	var add []extra
	if !has[load.EffectiveTo] {
		add = append(add, extra{frame.Field{Name: load.EffectiveTo, Kind: fromKind}, frame.NullOf(fromKind)})
	}
	if !has[load.CurrentFlag] {
		add = append(add, extra{frame.Field{Name: load.CurrentFlag, Kind: frame.KindBool}, frame.Value{Kind: frame.KindBool, B: true}})
	}
	if !has[load.DeletedFlag] {
		add = append(add, extra{frame.Field{Name: load.DeletedFlag, Kind: frame.KindBool}, frame.Value{Kind: frame.KindBool, B: false}})
	}
	if len(add) == 0 {
		return f, nil
	}
	fields := append([]frame.Field(nil), f.Fields...)
	for _, e := range add {
		fields = append(fields, e.field)
	}
	// The columns the frame has are shared, not copied cell by cell; each
	// added column is one value repeated.
	n := f.NumRows()
	cols := make([]*frame.Column, 0, len(fields))
	for i := range f.Fields {
		cols = append(cols, f.Col(i).View())
	}
	for _, e := range add {
		c := frame.NewColumnFor(e.field, n)
		for r := 0; r < n; r++ {
			c.Append(e.value)
		}
		cols = append(cols, c)
	}
	return frame.NewFromColumns(fields, cols), nil
}
