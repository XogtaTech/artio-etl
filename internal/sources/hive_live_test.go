package sources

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
	"github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"
)

// The metastore a bank already has — the test that will prove it when the
// dependency can talk to one.
//
// Hive is not in supportedCatalogKinds yet, and this records why rather than
// leaving the next person to rediscover it. Point it at artio-dr's test
// cluster, which has two metastores and has been run with data flowing:
//
//	cd artio-dr/docker/test
//	docker build -f Dockerfile.hadoop -t artio-test-hadoop:3.3.6 .
//	docker-compose up -d postgres primary-nn primary-dn
//	./seed-hms.sh && docker-compose --profile hms up -d primary-hms
//	ARTIO_HIVE_TEST_URI=thrift://127.0.0.1:9083 go test ./internal/sources/ -run Hive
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
// The EOF was blamed on the dependency twice, and it was neither time.
// artio-drd's own metastore client gets the identical EOF against the same
// container (see its probe_live_test.go), which is two independent clients
// failing the same way on one server. The server was the fault, and not
// merely because it was emulated: apache/hive publishes no arm64 image, and
// under x86 emulation HotSpot's safepoint arming aborts the JVM while
// `schematool -initSchema` hangs. The metastore never reached "Starting Hive
// Metastore Server"; the open port was Docker's proxy accepting and closing.
//
// artio-dr/docker/test had all of that solved already — Postgres rather than
// Derby, -XX:+UseMembar, and the schema cloned once with IS_RESUME so no
// container runs schematool. Use that cluster; do not build a second one.
//
// So the wiring above is one import and one map entry, the client is very
// likely fine for 3.x, and the open question is only whether it holds against
// a metastore that is actually serving. Point this at one and it answers.
//
// Skipped without the variable, and it needs the kind registered before it
// can pass.
func TestHiveMetastoreTakesAnIcebergTable(t *testing.T) {
	uri := os.Getenv("ARTIO_HIVE_TEST_URI")
	if uri == "" {
		t.Skip("ARTIO_HIVE_TEST_URI is not set; see deploy/hive-test/README.md")
	}
	ctx := context.Background()
	// The warehouse is a local directory, not an object store, and that is a
	// deliberate limit on what this test claims. The metastore creates a
	// database directory itself, so an s3:// warehouse would need hadoop-aws
	// inside the metastore container — a second emulated-JVM problem that
	// tests the container, not this code. What is under the warehouse is the
	// FileIO's business and is covered wherever S3 is covered; what is being
	// proven here is the catalog protocol.
	warehouse := os.Getenv("ARTIO_HIVE_TEST_WAREHOUSE")
	if warehouse == "" {
		// deploy/hive-test mounts this directory into the metastore at the
		// identical absolute path, so a location stored by one is readable by
		// the other.
		abs, err := filepath.Abs("../../deploy/hive-test/warehouse")
		if err != nil {
			t.Fatal(err)
		}
		warehouse = "file://" + abs
	}
	def := CatalogDef{
		Kind: "hive", Warehouse: warehouse, Access: AccessReadWrite,
		Properties: map[string]string{"uri": uri, "warehouse": warehouse},
	}
	if err := def.Validate("lake"); err != nil {
		t.Skipf("hive is not a supported kind yet: %v", err)
	}
	cat, err := openCatalog(ctx, "lake", def)
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	// A namespace per run. A fixed name survives in the metastore with the
	// location it was first created under, so a run against a different
	// warehouse inherits the old one and fails on a path this metastore
	// cannot see — which is a property of the leftover, not of the code.
	name := fmt.Sprintf("artio_probe_%d", time.Now().UnixNano())
	ns := table.Identifier{name}
	if err := cat.CreateNamespace(ctx, ns, iceberg.Properties{}); err != nil &&
		!errors.Is(err, icecatalog.ErrNamespaceAlreadyExists) {
		t.Fatalf("create the namespace: %v", err)
	}
	ident := table.Identifier{name, "smoke"}
	t.Cleanup(func() { _ = cat.DropNamespace(context.Background(), ns) })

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
