package sources

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
)

// The catalogs file is Artio's own configuration and is read strictly: a key
// not listed here is refused, naming the entry and the key. The lists are
// artio-ingest's docs/CONFIG-FILES.md, kept as data in
// testdata/config/config-keys.json, which the tests compare these with.

// CatalogEntryKeys are the keys of one catalog. landing and also belong to
// artio-run and are accepted and ignored here; egress is acted on
// (internal/egress).
var CatalogEntryKeys = []string{"kind", "warehouse", "access", "properties", "propertiesRef", "landing", "also", "egress"}

// ParseCatalogs reads a catalogs file strictly: a catalog's name to its
// entry.
func ParseCatalogs(raw []byte) (Catalogs, error) {
	var entries map[string]json.RawMessage
	if err := json.Unmarshal(raw, &entries); err != nil {
		return nil, fmt.Errorf("MALFORMED_CATALOGS: %v", err)
	}
	if entries == nil {
		return nil, fmt.Errorf("MALFORMED_CATALOGS: the catalogs file is not an object of catalogs")
	}
	names := make([]string, 0, len(entries))
	for n := range entries {
		names = append(names, n)
	}
	sort.Strings(names)
	cats := Catalogs{}
	for _, name := range names {
		where := fmt.Sprintf("catalogs entry %q", name)
		var keys map[string]json.RawMessage
		if err := json.Unmarshal(entries[name], &keys); err != nil {
			return nil, fmt.Errorf("MALFORMED_CATALOGS: %s: %v", where, err)
		}
		if keys == nil {
			return nil, fmt.Errorf("MALFORMED_CATALOGS: %s is not an object", where)
		}
		ks := make([]string, 0, len(keys))
		for k := range keys {
			ks = append(ks, k)
		}
		sort.Strings(ks)
		for _, k := range ks {
			known := false
			for _, a := range CatalogEntryKeys {
				known = known || a == k
			}
			if !known {
				return nil, fmt.Errorf("MALFORMED_CATALOGS: %s: unknown key %q; the keys are %s", where, k, strings.Join(CatalogEntryKeys, ", "))
			}
		}
		var def struct {
			CatalogDef
			Landing json.RawMessage `json:"landing,omitempty"`
			Also    json.RawMessage `json:"also,omitempty"`
		}
		dec := json.NewDecoder(bytes.NewReader(entries[name]))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&def); err != nil {
			return nil, fmt.Errorf("MALFORMED_CATALOGS: %s: %v", where, err)
		}
		switch def.Access {
		case "", AccessRead, AccessReadWrite:
		default:
			return nil, fmt.Errorf("MALFORMED_CATALOGS: %s: access %q; it is %s or %s", where, def.Access, AccessRead, AccessReadWrite)
		}
		switch def.Egress {
		case "", "protected", "permitted":
		default:
			return nil, fmt.Errorf("MALFORMED_CATALOGS: %s: egress %q; it is protected or permitted", where, def.Egress)
		}
		if _, err := def.TLSSkipVerify(name); err != nil {
			return nil, err
		}
		cats[name] = def.CatalogDef
	}
	return cats, nil
}
