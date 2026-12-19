package sources

import (
	"context"
	"github.com/xogtatech/artio-ingest/artio-secrets"
	"strings"
	"testing"

	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"
)

// A catalogs file written before `access` existed must keep reading and must
// not acquire the right to write by omission. Read-only is the safe default,
// so it is the one an absent field means.
func TestACatalogIsReadOnlyUnlessItSaysOtherwise(t *testing.T) {
	for _, access := range []string{"", AccessRead} {
		def := CatalogDef{Kind: "rest", Access: access}
		if def.CanWrite() {
			t.Fatalf("access %q must not permit writes", access)
		}
	}
	if !(CatalogDef{Kind: "rest", Access: AccessReadWrite}).CanWrite() {
		t.Fatal("a catalog declaring readwrite must permit writes")
	}
}

func TestEverySupportedKindValidates(t *testing.T) {
	for _, kind := range []string{"hadoop", "iceberg-hadoop", "rest", "glue", "biglake", "polaris", "unity"} {
		if err := (CatalogDef{Kind: kind}).Validate("lake"); err != nil {
			t.Fatalf("kind %q: %v", kind, err)
		}
	}
}

// polaris and unity are the names the loader's catalog profiles use for two
// servers of the Iceberg REST protocol. They are rest by another name: same
// constructor, same properties, only the declared kind differs.
func TestPolarisAndUnityAreRESTByAnotherName(t *testing.T) {
	for _, alias := range []string{"polaris", "unity"} {
		def := CatalogDef{Kind: alias, Properties: map[string]string{"uri": "https://catalog.example/api/catalog"}}
		kind, ok := supportedCatalogKinds[def.Kind]
		if !ok || kind != supportedCatalogKinds["rest"] {
			t.Fatalf("%s resolves to %q, want %q", alias, kind, supportedCatalogKinds["rest"])
		}
		if got := catalogProps(kind, def)["type"]; got != "rest" {
			t.Fatalf("%s: type = %q, want rest", alias, got)
		}
	}
}

// Unity Catalog refuses a request carrying schema.name-mapping.default, so
// opening one has to turn the client's write of that property off — and
// opening anything else has to turn it back on, because it is a package
// variable and a run may open several catalogs in either order.
func TestOnlyUnitySuppressesTheDefaultNameMapping(t *testing.T) {
	was := icetable.SuppressDefaultNameMapping
	t.Cleanup(func() { icetable.SuppressDefaultNameMapping = was })
	for _, kind := range []string{"unity", "rest", "polaris", "glue", "hadoop", "iceberg-hadoop", "biglake"} {
		suppressNameMapping(kind)
		if want := kind == "unity"; icetable.SuppressDefaultNameMapping != want {
			t.Fatalf("kind %q: suppression is %v, want %v", kind, icetable.SuppressDefaultNameMapping, want)
		}
	}
	// A Unity open followed by any other must leave the mapping written.
	suppressNameMapping("unity")
	suppressNameMapping("glue")
	if icetable.SuppressDefaultNameMapping {
		t.Fatal("a catalog opened after Unity is still suppressing the name mapping")
	}
}

// Opening a catalog must not write the client's name-mapping switch when it
// already says what this catalog wants: a CDC stream reads it at every commit
// while the target's readers open the same catalog, and every live CDC suite
// failed under -race on that write. Run with -race; the reader below stands
// in for a commit.
func TestReopeningACatalogDoesNotWriteTheNameMappingSwitch(t *testing.T) {
	was := icetable.SuppressDefaultNameMapping
	t.Cleanup(func() { icetable.SuppressDefaultNameMapping = was })
	suppressNameMapping("hadoop")

	stop := make(chan struct{})
	done := make(chan bool)
	go func() {
		seen := false
		for {
			select {
			case <-stop:
				done <- seen
				return
			default:
				seen = seen || icetable.SuppressDefaultNameMapping
			}
		}
	}()
	for i := 0; i < 1000; i++ {
		suppressNameMapping("hadoop")
		suppressNameMapping("glue")
	}
	close(stop)
	if <-done {
		t.Fatal("a hadoop or glue open suppressed the name mapping")
	}
}

// dynamodb is in the dependency but not wired here, so it must be refused
// rather than reaching a constructor nothing has exercised. (hive and sql were
// in the same position until a deployment made each testable.)
func TestAnUnsupportedKindIsRefusedByName(t *testing.T) {
	err := (CatalogDef{Kind: "dynamodb"}).Validate("lake")
	if err == nil {
		t.Fatal("dynamodb must be refused")
	}
	for _, want := range []string{"UNSUPPORTED_CATALOG", `"lake"`, `"dynamodb"`} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error %q missing %s", err, want)
		}
	}
}

func TestAnUnknownAccessLevelIsRefused(t *testing.T) {
	err := (CatalogDef{Kind: "rest", Access: "write"}).Validate("lake")
	if err == nil {
		t.Fatal(`access "write" must be refused; it is read or readwrite`)
	}
	if !strings.Contains(err.Error(), "UNSUPPORTED_CATALOG") {
		t.Fatalf("unexpected error: %v", err)
	}
}

// catalog.Load writes back into the property map it is given. Handing it the
// parsed catalogs file directly would let one block's read edit the
// configuration the next block reads.
func TestBuildingCatalogPropertiesDoesNotMutateTheEntry(t *testing.T) {
	def := CatalogDef{
		Kind:       "rest",
		Warehouse:  "s3://lake/warehouse",
		Properties: map[string]string{"uri": "https://polaris.internal/api/catalog"},
	}
	props := catalogProps("rest", def)
	props["credential"] = "written-back-by-load"

	if _, leaked := def.Properties["credential"]; leaked {
		t.Fatal("catalogProps aliased the entry's map; a write leaked into the parsed file")
	}
	if len(def.Properties) != 1 {
		t.Fatalf("entry properties changed: %v", def.Properties)
	}
}

// The kind an operator declared decides the catalog, never the scheme its
// address happens to use — a REST catalog is reached over https, and inferring
// from that would pick a catalog by spelling.
func TestTheDeclaredKindDecidesTheCatalogNotTheURIScheme(t *testing.T) {
	def := CatalogDef{
		Kind:       "glue",
		Properties: map[string]string{"uri": "https://glue.eu-west-1.amazonaws.com"},
	}
	if got := catalogProps("glue", def)["type"]; got != "glue" {
		t.Fatalf("type = %q, want glue", got)
	}
}

func TestTheWarehouseReachesTheCatalogProperties(t *testing.T) {
	def := CatalogDef{Kind: "hadoop", Warehouse: "/tmp/warehouse"}
	if got := catalogProps("hadoop", def)["warehouse"]; got != "/tmp/warehouse" {
		t.Fatalf("warehouse = %q", got)
	}
}

// An empty warehouse must not be forwarded as an empty string: a REST catalog
// takes its warehouse from the server, and an explicit "" is not the same as
// asking for the default.
func TestAnAbsentWarehouseIsNotForwarded(t *testing.T) {
	def := CatalogDef{Kind: "rest", Properties: map[string]string{"uri": "https://x/api"}}
	if _, present := catalogProps("rest", def)["warehouse"]; present {
		t.Fatal("an unset warehouse must not appear in the properties")
	}
}

// Cloud FileIO configuration travels in the same map as catalog auth, because
// iceberg-go reads both from one place. Losing the s3.* keys would leave a
// catalog that resolves tables it cannot then read.
func TestFileIOConfigurationSurvivesIntoTheProperties(t *testing.T) {
	def := CatalogDef{
		Kind:      "glue",
		Warehouse: "s3://lake/warehouse",
		Properties: map[string]string{
			"s3.region":        "eu-west-1",
			"s3.access-key-id": "AKIA",
			"glue.region":      "eu-west-1",
		},
	}
	props := catalogProps("glue", def)
	for k, want := range def.Properties {
		if props[k] != want {
			t.Fatalf("property %q = %q, want %q", k, props[k], want)
		}
	}
}

func TestCatalogPropertiesResolveFromReferences(t *testing.T) {
	secretFile(t, "LAKE_KEY", "minioadmin")
	cats := Catalogs{"lake": {Kind: "rest", Warehouse: "s3://warehouse/",
		Properties:    map[string]string{"uri": "http://localhost:8182"},
		PropertiesRef: map[string]string{"s3.secret-access-key": "env:LAKE_KEY"}}}
	if err := cats.Resolve(context.Background(), secrets.FromEnv()); err != nil {
		t.Fatal(err)
	}
	if cats["lake"].Properties["s3.secret-access-key"] != "minioadmin" || cats["lake"].Properties["uri"] != "http://localhost:8182" {
		t.Fatalf("resolved: %+v", cats["lake"].Properties)
	}
	bad := Catalogs{"lake": {Kind: "rest", PropertiesRef: map[string]string{"token": "env:NO_SUCH_VARIABLE_HERE"}}}
	if err := bad.Resolve(context.Background(), secrets.FromEnv()); err == nil || !strings.Contains(err.Error(), "CATALOG_SECRET") {
		t.Fatalf("unresolved reference accepted: %v", err)
	}
}
