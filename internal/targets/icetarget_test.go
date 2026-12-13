package targets

import (
	"context"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/parquet/file"

	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icecatalog "github.com/xogtatech/artio-ingest/third_party/iceberg-go/catalog"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/sources"
)

func profileFrame(t *testing.T, rows [][3]any) *frame.Frame {
	t.Helper()
	f := frame.NewSized([]frame.Field{
		{Name: "cust_id", Kind: frame.KindInt},
		{Name: "city", Kind: frame.KindString},
		{Name: "updated_ts", Kind: frame.KindString},
	}, len(rows))
	for _, r := range rows {
		if err := f.Append([]frame.Value{frame.Int(r[0].(int64)), frame.Str(r[1].(string)), frame.Str(r[2].(string))}); err != nil {
			t.Fatal(err)
		}
	}
	return f
}

func scan(t *testing.T, cat icecatalog.Catalog, table string) *frame.Frame {
	t.Helper()
	tbl, err := cat.LoadTable(context.Background(), identifier(table))
	if err != nil {
		t.Fatal(err)
	}
	f, err := sources.ScanTable(context.Background(), tbl, iceberg.AlwaysTrue{})
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func rowsOf(f *frame.Frame) []map[string]any {
	var out []map[string]any
	for r := 0; r < f.NumRows(); r++ {
		m := map[string]any{}
		for i, fld := range f.Fields {
			v := f.Col(i).At(r)
			switch {
			case v.Null:
				m[fld.Name] = nil
			case v.Kind == frame.KindInt:
				m[fld.Name] = v.I
			case v.Kind == frame.KindBool:
				m[fld.Name] = v.B
			default:
				m[fld.Name] = v.S
			}
		}
		out = append(out, m)
	}
	return out
}

// A catalog target creates its table from the frame, overwrite replaces it,
// append adds to it, and scd2 keeps every version.
func TestIcebergTargetOverwriteAppendAndHistorizedMerge(t *testing.T) {
	ctx := context.Background()
	cat, err := icecatalog.Load(ctx, "lake", iceberg.Properties{"type": "hadoop", "warehouse": t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}

	// overwrite, twice: the second replaces the first.
	plain := contract.Target{Block: "b", Format: "iceberg", Catalog: "lake", Table: "gold.summary", Load: contract.Load{Mode: "overwrite"}}
	if _, err := WriteIceberg(ctx, cat, plain, profileFrame(t, [][3]any{{int64(1), "Toronto", "d1"}, {int64(2), "Ottawa", "d1"}}), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := WriteIceberg(ctx, cat, plain, profileFrame(t, [][3]any{{int64(3), "Halifax", "d2"}}), nil); err != nil {
		t.Fatal(err)
	}
	if got := rowsOf(scan(t, cat, "gold.summary")); len(got) != 1 || got[0]["cust_id"] != int64(3) {
		t.Fatalf("after overwrite: %v", got)
	}
	plain.Load.Mode = "append"
	if _, err := WriteIceberg(ctx, cat, plain, profileFrame(t, [][3]any{{int64(4), "Calgary", "d2"}}), nil); err != nil {
		t.Fatal(err)
	}
	if got := rowsOf(scan(t, cat, "gold.summary")); len(got) != 2 {
		t.Fatalf("after append: %v", got)
	}

	// scd2: day 1 opens three versions; day 2 changes one, repeats one
	// unchanged, and deletes one by operation.
	scd := contract.Target{Block: "b", Format: "iceberg", Catalog: "lake", Table: "gold.customer_dim", Load: contract.Load{
		Mode: "scd2", Keys: []string{"cust_id"}, TrackedColumns: []string{"city"}, EffectiveFrom: "updated_ts",
	}}
	day1 := profileFrame(t, [][3]any{{int64(1), "Toronto", "2026-09-01"}, {int64(2), "Ottawa", "2026-09-01"}, {int64(3), "Halifax", "2026-09-01"}})
	w, err := WriteIceberg(ctx, cat, scd, day1, nil)
	if err != nil {
		t.Fatalf("day 1: %v", err)
	}
	if w.Merge == nil || w.Merge.RowsWritten != 3 {
		t.Fatalf("day 1 merge %+v", w.Merge)
	}
	day2 := profileFrame(t, [][3]any{{int64(1), "Vancouver", "2026-09-02"}, {int64(2), "Ottawa", "2026-09-02"}})
	w, err = WriteIceberg(ctx, cat, scd, day2, nil)
	if err != nil {
		t.Fatalf("day 2: %v", err)
	}
	if w.Merge.RowsClosed != 1 || w.Merge.RowsUnchanged != 1 {
		t.Fatalf("day 2 merge: closed=%d unchanged=%d written=%d", w.Merge.RowsClosed, w.Merge.RowsUnchanged, w.Merge.RowsWritten)
	}
	got := rowsOf(scan(t, cat, "gold.customer_dim"))
	byKey := map[int64][]map[string]any{}
	for _, r := range got {
		byKey[r["cust_id"].(int64)] = append(byKey[r["cust_id"].(int64)], r)
	}
	if len(byKey[1]) != 2 {
		t.Fatalf("customer 1 should hold two versions: %v", byKey[1])
	}
	var open, closed int
	for _, r := range byKey[1] {
		if r[DefaultCurrentFlag] == true {
			open++
			if r["city"] != "Vancouver" || r[DefaultEffectiveTo] != nil {
				t.Fatalf("open version of 1: %v", r)
			}
		} else {
			closed++
			if r["city"] != "Toronto" || r[DefaultEffectiveTo] != "2026-09-02" {
				t.Fatalf("closed version of 1: %v", r)
			}
		}
	}
	if open != 1 || closed != 1 {
		t.Fatalf("customer 1: open=%d closed=%d", open, closed)
	}
	if len(byKey[2]) != 1 || len(byKey[3]) != 1 {
		t.Fatalf("unchanged and untouched keys should keep one version: 2=%v 3=%v", byKey[2], byKey[3])
	}
	tbl, _ := cat.LoadTable(ctx, icetable.Identifier{"gold", "customer_dim"})
	if tbl.Metadata().FormatVersion() != 2 {
		t.Fatalf("created table is format v%d, want 2", tbl.Metadata().FormatVersion())
	}
}

func TestSCD2LoadNeedsKeysAndEffectiveFrom(t *testing.T) {
	if _, err := scd2MergeSpec(contract.Load{Mode: "scd2", EffectiveFrom: "ts"}, nil); err == nil {
		t.Fatal("no keys accepted")
	}
	if _, err := scd2MergeSpec(contract.Load{Mode: "scd2", Keys: []string{"k"}}, nil); err == nil {
		t.Fatal("no effectiveFrom accepted")
	}
	if _, err := scd2MergeSpec(contract.Load{Mode: "scd2", Keys: []string{"k"}, EffectiveFrom: "ts",
		Deletes: &contract.Deletes{DetectedBy: "absence", SnapshotAtParameter: "snapshot_at"}}, nil); err == nil {
		t.Fatal("absence without the snapshot parameter accepted")
	}
	spec, err := scd2MergeSpec(contract.Load{Mode: "scd2", Keys: []string{"k"}, EffectiveFrom: "ts", CurrentFlag: "cur", EffectiveTo: "to", DeletedFlag: "del",
		Deletes: &contract.Deletes{DetectedBy: "absence", SnapshotAtParameter: "snapshot_at"}}, map[string]string{"snapshot_at": "2026-09-02"})
	if err != nil || spec.Completeness != Snapshot || spec.SnapshotAt == nil || spec.Retention != RetainHistory {
		t.Fatalf("%+v %v", spec, err)
	}
}

// A managed table's data files go where the table says, carrying the ids that
// name their columns.
//
// Both halves of this are the Iceberg client's own doing rather than this
// engine's — every file committed here is written by the client from the
// table's current schema — and both are load-bearing on a governed catalog,
// so they are asserted rather than assumed. Databricks Unity Catalog reports
// a managed table's location as the metadata subtree and its write.data.path
// as the directory data may actually live in, and refuses a commit naming
// files outside it; and having forbidden schema.name-mapping.default (see
// suppressNameMapping in internal/sources), it has nothing but the ids in the
// file with which to name a column. A change of client that dropped either
// would land files a Databricks reader cannot see, and this is what fails
// first if that happens.
func TestDataFilesFollowWriteDataPathAndCarryFieldIDs(t *testing.T) {
	ctx := context.Background()
	dataPath := t.TempDir()
	cat, err := icecatalog.Load(ctx, "lake", iceberg.Properties{"type": "hadoop", "warehouse": t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	f := profileFrame(t, [][3]any{{int64(1), "Toronto", "d1"}, {int64(2), "Ottawa", "d1"}})
	schema, err := icetable.ArrowSchemaToIcebergWithFreshIDs(arrowSchemaOf(f.Fields), true)
	if err != nil {
		t.Fatal(err)
	}
	if err := cat.CreateNamespace(ctx, icetable.Identifier{"gold"}, nil); err != nil {
		t.Fatal(err)
	}
	// The table declares where its data goes, the way a managed table does.
	if _, err := cat.CreateTable(ctx, icetable.Identifier{"gold", "managed"}, schema,
		icecatalog.WithProperties(iceberg.Properties{
			"format-version":  "2",
			"write.data.path": dataPath,
		})); err != nil {
		t.Fatal(err)
	}
	target := contract.Target{Block: "b", Format: "iceberg", Catalog: "lake", Table: "gold.managed", Load: contract.Load{Mode: "append"}}
	if _, err := WriteIceberg(ctx, cat, target, f, nil); err != nil {
		t.Fatal(err)
	}

	tbl, err := cat.LoadTable(ctx, icetable.Identifier{"gold", "managed"})
	if err != nil {
		t.Fatal(err)
	}
	tasks, err := tbl.Scan().PlanFiles(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(tasks) == 0 {
		t.Fatal("the append committed no data files")
	}
	ids := map[string]int{}
	for _, fld := range tbl.Schema().Fields() {
		ids[fld.Name] = fld.ID
	}
	for _, task := range tasks {
		path := strings.TrimPrefix(task.File.FilePath(), "file://")
		if !strings.HasPrefix(path, dataPath+"/") {
			t.Fatalf("data file %s is not under the table's write.data.path %s", path, dataPath)
		}
		pf, err := file.OpenParquetFile(path, false)
		if err != nil {
			t.Fatal(err)
		}
		root := pf.MetaData().Schema.Root()
		for i := 0; i < root.NumFields(); i++ {
			col := root.Field(i)
			want, known := ids[col.Name()]
			if !known {
				t.Fatalf("file column %q is not a column of the table", col.Name())
			}
			if col.FieldID() != int32(want) {
				t.Fatalf("file column %q carries field id %d, table says %d", col.Name(), col.FieldID(), want)
			}
		}
		pf.Close()
	}
}
