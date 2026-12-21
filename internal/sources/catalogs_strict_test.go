package sources

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
)

// The catalog entry keys are the shared schema (testdata/config).
func TestCatalogKeysAreTheSharedSchema(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "testdata", "config", "config-keys.json"))
	if err != nil {
		t.Fatal(err)
	}
	var k struct {
		Catalogs struct {
			EntryKeys         []string            `json:"entry_keys"`
			Access            []string            `json:"access"`
			Egress            []string            `json:"egress"`
			CheckedProperties map[string][]string `json:"checked_properties"`
		} `json:"catalogs"`
	}
	if err := json.Unmarshal(raw, &k); err != nil {
		t.Fatal(err)
	}
	keys := append([]string(nil), CatalogEntryKeys...)
	sort.Strings(keys)
	sort.Strings(k.Catalogs.EntryKeys)
	sort.Strings(k.Catalogs.Access)
	sort.Strings(k.Catalogs.Egress)
	if !reflect.DeepEqual(keys, k.Catalogs.EntryKeys) || !reflect.DeepEqual(k.Catalogs.Access, []string{AccessRead, AccessReadWrite}) ||
		!reflect.DeepEqual(k.Catalogs.Egress, []string{"permitted", "protected"}) ||
		!reflect.DeepEqual(k.Catalogs.CheckedProperties, map[string][]string{RESTSkipVerify: {"true", "false"}}) {
		t.Fatalf("catalog keys differ from the shared schema: %+v", k.Catalogs)
	}
}

func TestTheCatalogsFileIsStrict(t *testing.T) {
	for _, c := range []struct{ body, want string }{
		{`{"lake": {"kind": "rest", "acces": "readwrite"}}`, `catalogs entry "lake": unknown key "acces"`},
		{`{"lake": {"kind": "rest", "access": "write"}}`, `catalogs entry "lake": access "write"`},
		{`{"lake": {"kind": "rest", "egress": "yes"}}`, `catalogs entry "lake": egress "yes"`},
		{`{"lake": {"kind": "rest", "properties": {"rest.tls.skip-verify": "on"}}}`, `"on"; it is true or false`},
		{`{"lake": {"kind": "rest", "warehouse": 1}}`, `catalogs entry "lake"`},
		{`{"lake": {"kind": "rest", "propertiesRef": {"rest.tls.skip-verify": "env:SKIP"}}}`, `is a setting, not a secret`},
		{`not json`, `MALFORMED_CATALOGS`},
		{``, `MALFORMED_CATALOGS`},
		{`null`, `MALFORMED_CATALOGS`},
		{`{"lake": null}`, `catalogs entry "lake" is not an object`},
	} {
		_, err := ParseCatalogs([]byte(c.body))
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v, want %q", c.body, err, c.want)
		}
	}
	cats, err := ParseCatalogs([]byte(`{"lake": {"kind": "rest", "warehouse": "s3://l/w", "access": "readwrite",
	  "properties": {"uri": "https://c", "rest.tls.skip-verify": "TRUE", "s3.region": "eu-west-1"},
	  "propertiesRef": {"credential": "env:C"}, "landing": "/srv/landing", "also": ["dr"], "egress": "permitted"},
	  "dr": {"kind": "hadoop", "warehouse": "/srv/dr"}}`))
	if err != nil || len(cats) != 2 || cats["lake"].Egress != "permitted" || cats["lake"].Access != AccessReadWrite {
		t.Fatalf("%v %+v", err, cats)
	}
}
