package sources

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// A REST catalog that answers /v1/config with the given endpoints list. A nil
// list is a config with no "endpoints" key at all, which is what most
// catalogs return and what the spec permits.
func fakeRESTCatalog(t *testing.T, endpoints []string) string {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/config", func(w http.ResponseWriter, _ *http.Request) {
		body := map[string]any{"defaults": map[string]string{}, "overrides": map[string]string{}}
		if endpoints != nil {
			body["endpoints"] = endpoints
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(body)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	return srv.URL
}

func openWritable(t *testing.T, endpoints []string) error {
	t.Helper()
	cats := Catalogs{"lake": {
		Kind: "rest", Access: AccessReadWrite,
		Properties: map[string]string{"uri": fakeRESTCatalog(t, endpoints)},
	}}
	_, _, err := cats.OpenForWrite(context.Background(), "lake")

	return err
}

// The case this exists for: Fabric's OneLake publishes exactly this list.
// Without the check the declaration stands until the first commit, so a run
// reads, joins and transforms before failing on something knowable at open.
func TestACatalogPublishingOnlyReadEndpointsIsRefusedAtOpen(t *testing.T) {
	err := openWritable(t, []string{
		"GET /v1/{prefix}/namespaces",
		"GET /v1/{prefix}/namespaces/{namespace}",
		"HEAD /v1/{prefix}/namespaces/{namespace}",
		"GET /v1/{prefix}/namespaces/{namespace}/tables",
		"GET /v1/{prefix}/namespaces/{namespace}/tables/{table}",
		"HEAD /v1/{prefix}/namespaces/{namespace}/tables/{table}",
	})
	if err == nil {
		t.Fatal("a catalog that publishes no write endpoint must be refused")
	}
	for _, want := range []string{"CATALOG_READ_ONLY", `"lake"`, "publishes only read endpoints"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q is missing %q", err, want)
		}
	}
}

// Silence is not a refusal. The field is optional, and most catalogs omit it;
// treating absence as "no writes" would refuse every catalog we can write to.
func TestACatalogThatPublishesNoListIsLeftToItsDeclaration(t *testing.T) {
	if err := openWritable(t, nil); err != nil {
		t.Fatalf("a config with no endpoints list must not be refused: %v", err)
	}
	if err := openWritable(t, []string{}); err != nil {
		t.Fatalf("an empty endpoints list must not be refused: %v", err)
	}
}

// One write endpoint anywhere in the list is enough.
func TestACatalogPublishingAWriteEndpointIsAccepted(t *testing.T) {
	if err := openWritable(t, []string{
		"GET /v1/{prefix}/namespaces",
		"POST /v1/{prefix}/namespaces/{namespace}/tables/{table}",
	}); err != nil {
		t.Fatalf("a catalog publishing a write must be accepted: %v", err)
	}
}

// A list this cannot parse says nothing, and nothing is not "no". Refusing on
// a shape we failed to understand would turn a server quirk into an outage.
func TestAnUnparseableListDrawsNoConclusion(t *testing.T) {
	if err := openWritable(t, []string{"GET /v1/{prefix}/namespaces", "nonsense"}); err != nil {
		t.Fatalf("an unparseable entry must not be refused: %v", err)
	}
}

// The check is about writing. A read-only declaration never reaches it, and a
// catalog opened for reading is not asked the question at all.
func TestReadingIsNeverRefusedByTheEndpointsList(t *testing.T) {
	cats := Catalogs{"lake": {
		Kind: "rest",
		Properties: map[string]string{"uri": fakeRESTCatalog(t, []string{
			"GET /v1/{prefix}/namespaces",
		})},
	}}
	if _, err := openCatalog(context.Background(), "lake", cats["lake"]); err != nil {
		t.Fatalf("opening for read must not consult the list: %v", err)
	}
}
