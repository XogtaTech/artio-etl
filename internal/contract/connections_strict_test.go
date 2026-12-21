package contract

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
)

type configKeys struct {
	Connections struct {
		FileKeys         []string            `json:"file_keys"`
		EntryKeys        []string            `json:"entry_keys"`
		Egress           []string            `json:"egress"`
		DriverProperties map[string][]string `json:"driver_properties"`
	} `json:"connections"`
}

func sortedCopy(s []string) []string {
	out := append([]string(nil), s...)
	sort.Strings(out)
	return out
}

// The tables here are the shared schema (artio-ingest docs/config-keys.json,
// copied to testdata/config): the connections file accepts exactly the keys
// artio-run and artio-ingest-api accept.
func TestConnectionKeysAreTheSharedSchema(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "testdata", "config", "config-keys.json"))
	if err != nil {
		t.Fatal(err)
	}
	var k configKeys
	if err := json.Unmarshal(raw, &k); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(sortedCopy(k.Connections.FileKeys), sortedCopy(ConnectionsFileKeys)) ||
		!reflect.DeepEqual(sortedCopy(k.Connections.EntryKeys), sortedCopy(ConnectionEntryKeys)) ||
		!reflect.DeepEqual(sortedCopy(k.Connections.Egress), []string{"permitted", "protected"}) {
		t.Fatalf("connections keys differ from the shared schema: %+v", k.Connections)
	}
	if len(k.Connections.DriverProperties) != len(DriverProperties) {
		t.Fatalf("drivers %v vs %v", k.Connections.DriverProperties, DriverProperties)
	}
	for d, props := range k.Connections.DriverProperties {
		if !reflect.DeepEqual(sortedCopy(props), sortedCopy(DriverProperties[d])) {
			t.Errorf("driver %s: %v vs %v", d, props, DriverProperties[d])
		}
	}
}

// Every key outside the schema is refused, naming the entry and the key.
func TestTheConnectionsFileIsStrict(t *testing.T) {
	for _, c := range []struct{ body, want string }{
		{`{"connections": {}, "conections": {}}`, `the connections file: unknown key "conections"`},
		{`{"connections": {"events": {"driver": "kafka", "egres": "permitted"}}}`, `connections entry "events": unknown key "egres"`},
		{`{"connections": {"events": {"driver": "kafka", "egress": "Permitted"}}}`, `connections entry "events": egress "Permitted"`},
		{`{"connections": {"events": {"driver": "kafka", "properties": {"tsl": "true"}}}}`, `connections entry "events": unknown properties key "tsl" for driver "kafka"`},
		{`{"connections": {"events": {"driver": " Kafka ", "propertiesRef": {"user": "env:U"}}}}`, `connections entry "events": unknown propertiesRef key "user" for driver "kafka"`},
		{`{"connections": {"out": {"driver": "file", "basePath": "/srv", "properties": {"mode": "0640"}}}}`, `unknown properties key "mode" for driver "file"`},
		{`{"connections": {"drop": {"driver": "sftp", "properties": {"knownhosts": "x"}}}}`, `unknown properties key "knownhosts" for driver "sftp"`},
		{`{"connections": {"db": {"url": "postgres://h/d", "properties": {"user": 1}}}}`, `connections entry "db"`},
		{`not json`, `MALFORMED_CONNECTIONS`},
		{``, `MALFORMED_CONNECTIONS`},
		{`null`, `MALFORMED_CONNECTIONS`},
		{`{"connections": {"db": null}}`, `connections entry "db" is not an object`},
		{`{"connections": null, "x": 1}`, `unknown key "x"`},
	} {
		_, err := ParseConnections([]byte(c.body))
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v, want %q", c.body, err, c.want)
		}
	}
	conns, err := ParseConnections([]byte(`{"connections": {
	  "events": {"driver": "kafka", "url": "kafka://b:9092", "properties": {"brokers": "b:9092", "tls": "true", "username": "artio"},
	             "propertiesRef": {"password": "env:P"}, "egress": "permitted"},
	  "out": {"driver": "file", "basePath": "/srv/out", "properties": {"file_mode": "0640"}},
	  "drop": {"driver": "sftp", "url": "sftp://h", "properties": {"user": "u", "known_hosts": "k"}},
	  "db": {"urlRef": "env:DB_URL", "properties": {"sslmode": "verify-full", "anything": "goes"}},
	  "lake": {"driver": "org.postgresql.Driver", "properties": {"ssl": "true"}}
	}}`))
	if err != nil || len(conns.Connections) != 5 || conns.Connections["events"].Egress != "permitted" {
		t.Fatalf("%v %+v", err, conns)
	}
}
