package contract

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
)

// The connections file is Artio's own configuration and is read strictly:
// a key not listed here is refused, naming the entry and the key, so a
// misspelled tls or egress is an error and never a setting quietly left out.
// The lists are artio-ingest's docs/CONFIG-FILES.md, kept as data in
// testdata/config/config-keys.json (a copy of artio-ingest's
// docs/config-keys.json), which the tests compare these tables with.

// ConnectionsFileKeys are the top-level keys of a connections file.
var ConnectionsFileKeys = []string{"connections"}

// ConnectionEntryKeys are the keys of one connection.
var ConnectionEntryKeys = []string{"url", "urlRef", "driver", "properties", "propertiesRef", "basePath", "egress"}

// DriverProperties are the closed property lists of the drivers Artio
// implements itself, checked in properties and propertiesRef. Any other
// driver, or none, takes its own client settings as given.
var DriverProperties = map[string][]string{
	"kafka": {"brokers", "tls", "tls_ca", "sasl_mechanism", "username", "password", "transaction_timeout", "delivery_timeout"},
	"file":  {"file_mode"},
	"sftp":  {"user", "password", "private_key", "private_key_passphrase", "known_hosts", "file_mode"},
}

// ParseConnections reads a connections file strictly.
func ParseConnections(raw []byte) (*Connections, error) {
	var top map[string]json.RawMessage
	if err := json.Unmarshal(raw, &top); err != nil {
		return nil, errAt("MALFORMED_CONNECTIONS", "", "%v", err)
	}
	if top == nil {
		return nil, errAt("MALFORMED_CONNECTIONS", "", "the connections file is not an object")
	}
	if err := onlyKeys("the connections file", top, ConnectionsFileKeys); err != nil {
		return nil, err
	}
	var entries map[string]json.RawMessage
	if body, ok := top["connections"]; ok {
		if err := json.Unmarshal(body, &entries); err != nil {
			return nil, errAt("MALFORMED_CONNECTIONS", "/connections", "%v", err)
		}
	}
	c := Connections{Connections: map[string]Connection{}}
	for _, name := range sortedKeys(entries) {
		where := fmt.Sprintf("connections entry %q", name)
		var keys map[string]json.RawMessage
		if err := json.Unmarshal(entries[name], &keys); err != nil {
			return nil, errAt("MALFORMED_CONNECTIONS", "/connections/"+name, "%s: %v", where, err)
		}
		if keys == nil {
			return nil, errAt("MALFORMED_CONNECTIONS", "/connections/"+name, "%s is not an object", where)
		}
		if err := onlyKeys(where, keys, ConnectionEntryKeys); err != nil {
			return nil, err
		}
		dec := json.NewDecoder(bytes.NewReader(entries[name]))
		dec.DisallowUnknownFields()
		var conn Connection
		if err := dec.Decode(&conn); err != nil {
			return nil, errAt("MALFORMED_CONNECTIONS", "/connections/"+name, "%s: %v", where, err)
		}
		switch conn.Egress {
		case "", "protected", "permitted":
		default:
			return nil, errAt("MALFORMED_CONNECTIONS", "/connections/"+name+"/egress",
				"%s: egress %q; it is protected or permitted", where, conn.Egress)
		}
		driver := strings.ToLower(strings.TrimSpace(conn.Driver))
		if allowed, closed := DriverProperties[driver]; closed {
			for _, set := range []struct {
				field string
				m     map[string]string
			}{{"properties", conn.Properties}, {"propertiesRef", conn.PropertiesRef}} {
				for _, k := range sortedKeys(set.m) {
					if !inList(allowed, k) {
						return nil, errAt("MALFORMED_CONNECTIONS", "/connections/"+name+"/"+set.field,
							"%s: unknown %s key %q for driver %q; it takes %s", where, set.field, k, driver, strings.Join(allowed, ", "))
					}
				}
			}
		}
		c.Connections[name] = conn
	}
	return &c, nil
}

func onlyKeys[V any](where string, m map[string]V, allowed []string) error {
	for _, k := range sortedKeys(m) {
		if !inList(allowed, k) {
			return errAt("MALFORMED_CONNECTIONS", "", "%s: unknown key %q; the keys are %s", where, k, strings.Join(allowed, ", "))
		}
	}
	return nil
}

func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func inList(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}
