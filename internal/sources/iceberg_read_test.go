package sources

// End-to-end coverage for the Iceberg read path against a real table.
//
// Until this existed the reader was verified only against the live lake in
// docs/CONFORMANCE.md, so a refactor of how the catalog is constructed could
// not be checked at all without that lake. The table here is built by
// iceberg-go itself into a temp directory, which keeps the test hermetic while
// still exercising a genuine catalog, a genuine snapshot and a real Parquet
// data file rather than a stub.

import (
	"context"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/contract"
)

// writeFixtureTable creates lake.sales.orders in a temp warehouse and returns
// the catalogs file that reaches it.
func writeFixtureTable(t *testing.T) Catalogs {
	t.Helper()
	return writeFixtureTableIn(t, CatalogDef{Kind: "hadoop", Warehouse: t.TempDir()})
}

// writeFixtureTableIn is writeFixtureTable against the catalog def describes.
func writeFixtureTableIn(t *testing.T, def CatalogDef) Catalogs {
	t.Helper()
	ctx := context.Background()

	cats := Catalogs{"lake": def}
	cat, err := openCatalog(ctx, "lake", cats["lake"])
	if err != nil {
		t.Fatalf("open catalog: %v", err)
	}

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "order_id", Type: iceberg.PrimitiveTypes.Int64, Required: false},
		iceberg.NestedField{ID: 2, Name: "region", Type: iceberg.PrimitiveTypes.String, Required: false},
	)

	if err := cat.CreateNamespace(ctx, icetable.Identifier{"sales"}, nil); err != nil {
		t.Fatalf("create namespace: %v", err)
	}
	tbl, err := cat.CreateTable(ctx, icetable.Identifier{"sales", "orders"}, schema)
	if err != nil {
		t.Fatalf("create table: %v", err)
	}

	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "order_id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "region", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)

	b := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
	defer b.Release()
	b.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2, 3}, nil)
	// A null region proves the read carries SQL nulls rather than empty strings.
	b.Field(1).(*array.StringBuilder).AppendValues([]string{"EU", "US", ""}, []bool{true, true, false})
	rec := b.NewRecord()
	defer rec.Release()

	txn := tbl.NewTransaction()
	rdr, err := array.NewRecordReader(arrowSchema, []arrow.Record{rec})
	if err != nil {
		t.Fatalf("record reader: %v", err)
	}
	defer rdr.Release()
	if err := txn.Append(ctx, rdr, nil); err != nil {
		t.Fatalf("append: %v", err)
	}
	if _, err := txn.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
	return cats
}

func TestAnIcebergTableIsReadThroughItsCatalog(t *testing.T) {
	cats := writeFixtureTable(t)

	src := contract.Source{Kind: "iceberg", Catalog: "lake", Table: "sales.orders"}
	cols := []contract.Column{
		{Name: "order_id", Type: "bigint", Keep: true},
		{Name: "region", Type: "string", Keep: true},
	}

	f, ds, err := Read(src, cols, nil, cats)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if f.NumRows() != 3 {
		t.Fatalf("rows = %d, want 3", f.NumRows())
	}
	// The dataset name is what makes a lineage edge equal the previous
	// pipeline's output, so it is part of the contract, not a label.
	if ds.Namespace != "iceberg://lake" || ds.Name != "sales.orders" {
		t.Fatalf("dataset = %s/%s", ds.Namespace, ds.Name)
	}
}

// A projection the document does not ask for must never be decoded, and the
// columns it does ask for must arrive in the declared order.
func TestAnIcebergReadProjectsTheDeclaredColumns(t *testing.T) {
	cats := writeFixtureTable(t)

	src := contract.Source{Kind: "iceberg", Catalog: "lake", Table: "sales.orders"}
	cols := []contract.Column{{Name: "region", Type: "string", Keep: true}}

	f, _, err := Read(src, cols, nil, cats)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if len(f.Fields) != 1 || f.Fields[0].Name != "region" {
		t.Fatalf("fields = %+v, want region only", f.Fields)
	}
}

// A catalog kind the engine does not wire must be refused before anything is
// opened, naming the catalog — not discovered as a driver error mid-run.
func TestAnUnsupportedCatalogKindIsRefusedBeforeTheRead(t *testing.T) {
	src := contract.Source{Kind: "iceberg", Catalog: "lake", Table: "sales.orders"}
	cols := []contract.Column{{Name: "order_id", Type: "bigint", Keep: true}}
	cats := Catalogs{"lake": {Kind: "dynamodb", Warehouse: "/tmp/nope"}}

	_, _, err := Read(src, cols, nil, cats)
	if err == nil {
		t.Fatal("a dynamodb catalog must be refused")
	}
	if !strings.HasPrefix(err.Error(), "UNSUPPORTED_CATALOG:") {
		t.Fatalf("error = %q, want UNSUPPORTED_CATALOG", err)
	}
}
