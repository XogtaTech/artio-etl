package sources

import (
	"path/filepath"
	"testing"

	"github.com/xogtatech/artio-etl/internal/contract"
)

// The installed estate's catalog is a SQLite file on the target host, which
// artio-load commits the extract's files to (release/estate in artio-ingest).
// A pipeline reading those tables back opens the same file with the entry
// artio-load's own properties describe: uri, sql.driver, sql.dialect and the
// warehouse.
func sqliteCatalog(t *testing.T) CatalogDef {
	t.Helper()
	dir := t.TempDir()
	return CatalogDef{
		Kind:      "sql",
		Warehouse: filepath.Join(dir, "warehouse"),
		Access:    AccessReadWrite,
		Properties: map[string]string{
			"uri":         "file:" + filepath.Join(dir, "estate.db"),
			"sql.driver":  "sqlite",
			"sql.dialect": "sqlite",
		},
	}
}

func TestAnIcebergTableIsReadThroughASQLiteCatalog(t *testing.T) {
	cats := writeFixtureTableIn(t, sqliteCatalog(t))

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
	if !f.At(2, 1).Null {
		t.Fatalf("row 3's region = %v, want null", f.At(2, 1))
	}
	if ds.Namespace != "iceberg://lake" || ds.Name != "sales.orders" {
		t.Fatalf("dataset = %s/%s", ds.Namespace, ds.Name)
	}
}

// A sql entry is validated like any other kind: it is accepted, and its
// access is still read-only unless it says otherwise.
func TestASQLCatalogEntryValidates(t *testing.T) {
	def := CatalogDef{Kind: "sql", Properties: map[string]string{"uri": "file:/srv/target/catalog/estate.db"}}
	if err := def.Validate("lake"); err != nil {
		t.Fatalf("validate: %v", err)
	}
	if def.CanWrite() {
		t.Fatal("a sql entry without access readwrite must not be writable")
	}
}
