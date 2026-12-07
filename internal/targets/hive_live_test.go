package targets

// The engine's write path against a real Hive Metastore.
//
// hive_live_test.go in internal/sources proves the catalog protocol: a table
// can be created, loaded and listed. This proves the part that matters to an
// ETL engine — that data written through the metastore comes back — by running
// the same three load modes the other catalogs are tested with, unchanged.
// Nothing here is Hive-specific except the catalog properties, which is the
// claim being made.
//
// Bring the metastore up first:
//
//	cd deploy/hive-test
//	docker-compose up -d postgres && ./seed.sh && docker-compose up -d metastore
//	ARTIO_HIVE_TEST_URI=thrift://127.0.0.1:9083 go test ./internal/targets/ -run Hive

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icecatalog "github.com/xogtatech/artio-ingest/third_party/iceberg-go/catalog"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	_ "github.com/xogtatech/artio-ingest/third_party/iceberg-go/catalog/hive"

	"github.com/xogtatech/artio-etl/internal/contract"
)

func hiveCatalog(t *testing.T) (icecatalog.Catalog, string) {
	t.Helper()
	uri := os.Getenv("ARTIO_HIVE_TEST_URI")
	if uri == "" {
		t.Skip("ARTIO_HIVE_TEST_URI is not set; see deploy/hive-test/README.md")
	}
	warehouse := os.Getenv("ARTIO_HIVE_TEST_WAREHOUSE")
	if warehouse == "" {
		abs, err := filepath.Abs("../../deploy/hive-test/warehouse")
		if err != nil {
			t.Fatal(err)
		}
		warehouse = "file://" + abs
	}
	ctx := context.Background()
	cat, err := icecatalog.Load(ctx, "lake", iceberg.Properties{
		"type": "hive", "uri": uri, "warehouse": warehouse,
	})
	if err != nil {
		t.Fatalf("open the metastore: %v", err)
	}

	// A namespace per run, so a failed run never poisons the next one and two
	// runs at once do not collide.
	ns := fmt.Sprintf("artio_write_%d", time.Now().UnixNano())
	if err := cat.CreateNamespace(ctx, icetable.Identifier{ns}, iceberg.Properties{}); err != nil &&
		!errors.Is(err, icecatalog.ErrNamespaceAlreadyExists) {
		t.Fatalf("create the namespace: %v", err)
	}
	t.Cleanup(func() {
		ctx := context.Background()
		for ids, err := range cat.ListTables(ctx, icetable.Identifier{ns}) {
			if err == nil {
				_ = cat.DropTable(ctx, ids)
			}
		}
		_ = cat.DropNamespace(ctx, icetable.Identifier{ns})
	})

	return cat, ns
}

func TestHiveMetastoreCarriesTheWritePath(t *testing.T) {
	ctx := context.Background()
	cat, ns := hiveCatalog(t)

	// Overwrite, twice: the second replaces the first.
	plain := contract.Target{Block: "b", Format: "iceberg", Catalog: "lake",
		Table: ns + ".summary", Load: contract.Load{Mode: "overwrite"}}
	if _, err := WriteIceberg(ctx, cat, plain, profileFrame(t, [][3]any{
		{int64(1), "Toronto", "d1"}, {int64(2), "Ottawa", "d1"}}), nil); err != nil {
		t.Fatalf("overwrite: %v", err)
	}
	if _, err := WriteIceberg(ctx, cat, plain, profileFrame(t, [][3]any{
		{int64(3), "Halifax", "d2"}}), nil); err != nil {
		t.Fatalf("overwrite again: %v", err)
	}
	if got := rowsOf(scan(t, cat, plain.Table)); len(got) != 1 || got[0]["cust_id"] != int64(3) {
		t.Fatalf("after overwrite: %v", got)
	}

	// Append: the commit has to land on top of the snapshot the metastore
	// already points at, which is the operation Hive's table lock guards.
	plain.Load.Mode = "append"
	if _, err := WriteIceberg(ctx, cat, plain, profileFrame(t, [][3]any{
		{int64(4), "Calgary", "d2"}}), nil); err != nil {
		t.Fatalf("append: %v", err)
	}
	if got := rowsOf(scan(t, cat, plain.Table)); len(got) != 2 {
		t.Fatalf("after append: %v", got)
	}

	// scd2, which is the demanding one: it reads the table back, computes a
	// delta against it, and commits a rewrite. A catalog that reports success
	// without moving the pointer fails here and passes everything above.
	scd := contract.Target{Block: "b", Format: "iceberg", Catalog: "lake",
		Table: ns + ".customer_dim", Load: contract.Load{
			Mode: "scd2", Keys: []string{"cust_id"},
			TrackedColumns: []string{"city"}, EffectiveFrom: "updated_ts",
		}}
	day1 := profileFrame(t, [][3]any{
		{int64(1), "Toronto", "2026-09-01"}, {int64(2), "Ottawa", "2026-09-01"}})
	if w, err := WriteIceberg(ctx, cat, scd, day1, nil); err != nil {
		t.Fatalf("day 1: %v", err)
	} else if w.Merge == nil || w.Merge.RowsWritten != 2 {
		t.Fatalf("day 1 merge %+v", w.Merge)
	}
	day2 := profileFrame(t, [][3]any{
		{int64(1), "Vancouver", "2026-09-02"}, {int64(2), "Ottawa", "2026-09-02"}})
	w, err := WriteIceberg(ctx, cat, scd, day2, nil)
	if err != nil {
		t.Fatalf("day 2: %v", err)
	}
	if w.Merge.RowsClosed != 1 || w.Merge.RowsUnchanged != 1 {
		t.Fatalf("day 2 merge: closed=%d unchanged=%d written=%d",
			w.Merge.RowsClosed, w.Merge.RowsUnchanged, w.Merge.RowsWritten)
	}

	byKey := map[int64][]map[string]any{}
	for _, r := range rowsOf(scan(t, cat, scd.Table)) {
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
		t.Fatalf("customer 1: %d open, %d closed", open, closed)
	}
}
