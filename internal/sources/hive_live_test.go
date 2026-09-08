package sources

import (
	"context"
	"os"
	"testing"

	"github.com/apache/iceberg-go"
	icecatalog "github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
)

// The metastore a bank already has — the test that will prove it when the
// dependency can talk to one.
//
// Hive is not in supportedCatalogKinds yet, and this records why rather than
// leaving the next person to rediscover it. The estate runs a metastore:
//
//	docker-compose -f deploy/blogstack/docker-compose.yml up -d hive-metastore minio
//	SNOOK_HIVE_TEST_URI=thrift://127.0.0.1:9083 go test ./internal/sources/ -run Hive
//
// Against it, nothing completes — and the first diagnosis of that was wrong,
// so it is written down properly here.
//
//	Hive 4.0.1  — "Invalid method name: 'get_table'". Real, and a genuine
//	              limitation: the client speaks the pre-3 metastore API that
//	              4.x removed.
//	Hive 3.1.3  — EOF on the first request, ListNamespaces included, with
//	              nothing in the metastore's log.
//
// The EOF was blamed on the dependency. It is not the dependency: artio-drd's
// own metastore client, which has talked to real metastores in anger, gets the
// identical EOF against the same container (see its probe_live_test.go). What
// the two have in common is the container — an x86 Hive image running under
// QEMU emulation on Apple Silicon.
//
// So the wiring above is one import and one map entry, the client is very
// likely fine for 3.x, and the open question is only whether it holds against
// a metastore that is actually serving. Point this at one and it answers.
//
// Skipped without the variable, and it needs the kind registered before it
// can pass.
func TestHiveMetastoreTakesAnIcebergTable(t *testing.T) {
	uri := os.Getenv("SNOOK_HIVE_TEST_URI")
	if uri == "" {
		t.Skip("SNOOK_HIVE_TEST_URI is not set; start the estate's hive-metastore first")
	}
	ctx := context.Background()
	def := CatalogDef{
		Kind: "hive", Warehouse: "s3://warehouse/hive", Access: AccessReadWrite,
		Properties: map[string]string{
			"uri":                  uri,
			"s3.endpoint":          "http://127.0.0.1:9000",
			"s3.access-key-id":     "minioadmin",
			"s3.secret-access-key": "minioadmin",
			"s3.region":            "us-east-1",
			"s3.path-style-access": "true",
		},
	}
	if err := def.Validate("lake"); err != nil {
		t.Skipf("hive is not a supported kind yet: %v", err)
	}
	cat, err := openCatalog(ctx, "lake", def)
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	ns := table.Identifier{"snook_probe"}
	_ = cat.CreateNamespace(ctx, ns, iceberg.Properties{})
	ident := table.Identifier{"snook_probe", "smoke"}
	_ = cat.DropTable(ctx, ident)

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "city", Type: iceberg.PrimitiveTypes.String},
	)
	if _, err := cat.CreateTable(ctx, ident, schema); err != nil {
		t.Fatalf("create a table in the metastore: %v", err)
	}
	t.Cleanup(func() { _ = cat.DropTable(context.Background(), ident) })

	loaded, err := cat.LoadTable(ctx, ident)
	if err != nil {
		t.Fatalf("load it back: %v", err)
	}
	if got := len(loaded.Schema().Fields()); got != 2 {
		t.Fatalf("schema came back with %d fields, want 2", got)
	}

	// It must also be visible by listing, which is how the metastore is
	// browsed by everything else in the estate.
	var found bool
	for ids, err := range cat.ListTables(ctx, ns) {
		if err != nil {
			t.Fatalf("list: %v", err)
		}
		if len(ids) == 2 && ids[1] == "smoke" {
			found = true
		}
	}
	if !found {
		t.Error("the table was created but does not list")
	}
	var _ icecatalog.Catalog = cat
}
