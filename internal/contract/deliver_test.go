package contract

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/xeipuuv/gojsonschema"
)

const deliverDoc = `{
  "version": "%VERSION%",
  "pipeline": {
    "name": "chargebacks_out",
    "blocks": [{
      "name": "out",
      "source": {"kind": "iceberg", "catalog": "lake", "table": "raw.card_txn"},
      "columns": [
        {"name": "txn_id", "type": "bigint", "keep": true},
        {"name": "card_number", "type": "string", "keep": true,
         "reveal": {"protection": "vault-token", "purpose": "chargeback", "class": "pci"}}
      ]
    }],
    "targets": [%TARGETS%]
  }
}`

func deliverDocument(version string, targets ...string) string {
	return strings.NewReplacer("%VERSION%", version, "%TARGETS%", strings.Join(targets, ",")).Replace(deliverDoc)
}

// The four forms the contract documents, exactly as written there.
var goodDeliveries = []string{
	`{"block": "out", "deliver": {"connection": "settlement_pg", "kind": "database", "table": "settlement.chargebacks", "mode": "append"}}`,
	`{"block": "out", "deliver": {"connection": "settlement_files", "kind": "file", "path": "chargebacks/${business_date}.csv", "format": "csv", "mode": "create"}}`,
	`{"block": "out", "deliver": {"connection": "settlement_files", "kind": "file", "path": "x.txt", "format": "fixed-width", "widths": {"txn_id": 12, "card_number": 19}, "mode": "replace"}}`,
	`{"block": "out", "deliver": {"connection": "settlement_kafka", "kind": "kafka", "topic": "chargebacks", "key": "txn_id"}}`,
	`{"block": "out", "deliver": {"connection": "settlement_files", "kind": "file", "path": "y.parquet", "format": "parquet", "mode": "create"}}`,
	`{"block": "out", "deliver": {"connection": "settlement_mssql", "kind": "database", "table": "chargebacks", "mode": "replace"}}`,
}

func TestEveryDeliveryFormParses(t *testing.T) {
	d, err := Parse([]byte(deliverDocument("1.13", goodDeliveries...)))
	if err != nil {
		t.Fatal(err)
	}
	if !d.Pipeline.Targets[0].IsDelivery() || d.Pipeline.Targets[0].Label() != "deliver:settlement_pg/settlement.chargebacks" {
		t.Fatalf("%+v", d.Pipeline.Targets[0])
	}
	if got := d.Pipeline.Targets[2].Deliver.Widths["card_number"]; got != 19 {
		t.Fatalf("widths: %d", got)
	}
}

func TestBadDeliveriesAreRefused(t *testing.T) {
	for _, c := range []struct{ name, version, target, want string }{
		{"needs 1.13", "1.12", goodDeliveries[0], "version 1.13"},
		{"unknown kind", "1.13", `{"block": "out", "deliver": {"connection": "c", "kind": "s3", "path": "x"}}`, "kind"},
		{"connection is a url", "1.13", `{"block": "out", "deliver": {"connection": "postgres://h/db", "kind": "database", "table": "t", "mode": "append"}}`, "never a URL"},
		{"no connection", "1.13", `{"block": "out", "deliver": {"kind": "database", "table": "t", "mode": "append"}}`, "connection"},
		{"table form beside deliver", "1.13", `{"block": "out", "format": "csv", "table": "x", "deliver": {"connection": "c", "kind": "database", "table": "t", "mode": "append"}}`, "belong inside deliver"},
		{"load beside deliver", "1.13", `{"block": "out", "load": {"mode": "append"}, "deliver": {"connection": "c", "kind": "database", "table": "t", "mode": "append"}}`, "no load"},
		{"quality on a delivery", "1.13", `{"block": "out", "quality": {"onFailure": "fail"}, "deliver": {"connection": "c", "kind": "database", "table": "t", "mode": "append"}}`, "dead letter"},
		{"database mode", "1.13", `{"block": "out", "deliver": {"connection": "c", "kind": "database", "table": "t", "mode": "overwrite"}}`, "append or replace"},
		{"database table quoted", "1.13", `{"block": "out", "deliver": {"connection": "c", "kind": "database", "table": "\"t\"; drop", "mode": "append"}}`, "plain identifiers"},
		{"database with a path", "1.13", `{"block": "out", "deliver": {"connection": "c", "kind": "database", "table": "t", "mode": "append", "path": "x"}}`, "no path"},
		{"file absolute", "1.13", `{"block": "out", "deliver": {"connection": "c", "kind": "file", "path": "/etc/x.csv", "format": "csv", "mode": "create"}}`, "absolute"},
		{"file dotdot", "1.13", `{"block": "out", "deliver": {"connection": "c", "kind": "file", "path": "a/../../x.csv", "format": "csv", "mode": "create"}}`, ".."},
		{"file format", "1.13", `{"block": "out", "deliver": {"connection": "c", "kind": "file", "path": "x.json", "format": "jsonl", "mode": "create"}}`, "csv, fixed-width or parquet"},
		{"file mode", "1.13", `{"block": "out", "deliver": {"connection": "c", "kind": "file", "path": "x.csv", "format": "csv", "mode": "append"}}`, "create"},
		{"fixed without widths", "1.13", `{"block": "out", "deliver": {"connection": "c", "kind": "file", "path": "x.txt", "format": "fixed-width", "mode": "create"}}`, "width of every column"},
		{"fixed zero width", "1.13", `{"block": "out", "deliver": {"connection": "c", "kind": "file", "path": "x.txt", "format": "fixed-width", "widths": {"txn_id": 0}, "mode": "create"}}`, "between 1"},
		{"csv with widths", "1.13", `{"block": "out", "deliver": {"connection": "c", "kind": "file", "path": "x.csv", "format": "csv", "widths": {"txn_id": 3}, "mode": "create"}}`, "fixed-width"},
		{"kafka topic", "1.13", `{"block": "out", "deliver": {"connection": "c", "kind": "kafka", "topic": "a b"}}`, "topic"},
		{"kafka mode", "1.13", `{"block": "out", "deliver": {"connection": "c", "kind": "kafka", "topic": "t", "mode": "replace"}}`, "appends"},
		{"kafka with a table", "1.13", `{"block": "out", "deliver": {"connection": "c", "kind": "kafka", "topic": "t", "table": "x"}}`, "no table"},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, err := Parse([]byte(deliverDocument(c.version, c.target)))
			var ce *Error
			if !errors.As(err, &ce) {
				t.Fatalf("want a typed error, got %v", err)
			}
			if !strings.Contains(err.Error(), c.want) {
				t.Fatalf("%v does not mention %q", err, c.want)
			}
			if !strings.HasPrefix(ce.Pointer, "/pipeline/targets/0") {
				t.Fatalf("pointer %s", ce.Pointer)
			}
		})
	}
}

func TestOneDestinationTakesOneDelivery(t *testing.T) {
	_, err := Parse([]byte(deliverDocument("1.13", goodDeliveries[0], goodDeliveries[0])))
	if err == nil || !strings.Contains(err.Error(), "one delivery per run") {
		t.Fatalf("%v", err)
	}
	// The same table on two connections is two destinations.
	other := strings.Replace(goodDeliveries[0], "settlement_pg", "other_pg", 1)
	if _, err := Parse([]byte(deliverDocument("1.13", goodDeliveries[0], other))); err != nil {
		t.Fatal(err)
	}
}

func TestATableTargetStillNeedsItsLoad(t *testing.T) {
	_, err := Parse([]byte(deliverDocument("1.13", `{"block": "out", "table": "x"}`)))
	if err == nil || !strings.Contains(err.Error(), "load mode") {
		t.Fatalf("%v", err)
	}
}

func TestTheConnectionsFileCarriesEgress(t *testing.T) {
	path := filepath.Join(t.TempDir(), "c.json")
	raw := `{"connections": {"settlement_files": {"driver": "file", "basePath": "/srv/out", "egress": "permitted"}}}`
	if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := LoadConnections(path)
	if err != nil {
		t.Fatal(err)
	}
	if c.Connections["settlement_files"].Egress != "permitted" {
		t.Fatalf("%+v", c.Connections["settlement_files"])
	}
	b, _ := json.Marshal(c.Connections["settlement_files"])
	if !strings.Contains(string(b), `"egress":"permitted"`) {
		t.Fatalf("%s", b)
	}
}

// The shared schema says what the contract says: the documented forms are
// valid, and the shapes the contract refuses are refused there too.
func TestTheSchemaDescribesDeliveries(t *testing.T) {
	raw, err := os.ReadFile("../../schemas/pipeline.schema.json")
	if err != nil {
		t.Fatal(err)
	}
	var whole struct {
		Defs map[string]json.RawMessage `json:"$defs"`
	}
	if err := json.Unmarshal(raw, &whole); err != nil {
		t.Fatal(err)
	}
	defs := map[string]json.RawMessage{}
	for _, n := range []string{"connectionRef", "deliver", "deliverDatabase", "deliverFile", "deliverKafka"} {
		if whole.Defs[n] == nil {
			t.Fatalf("the schema has no %s", n)
		}
		defs[n] = whole.Defs[n]
	}
	sch, _ := json.Marshal(map[string]any{"$ref": "#/$defs/deliver", "$defs": defs})
	check := func(instance string, want bool) {
		t.Helper()
		res, err := gojsonschema.Validate(gojsonschema.NewBytesLoader(sch), gojsonschema.NewStringLoader(instance))
		if err != nil {
			t.Fatal(err)
		}
		if res.Valid() != want {
			t.Errorf("%s: valid=%v, want %v (%v)", instance, res.Valid(), want, res.Errors())
		}
	}
	for _, g := range goodDeliveries {
		var tgt struct {
			Deliver json.RawMessage `json:"deliver"`
		}
		if err := json.Unmarshal([]byte(g), &tgt); err != nil {
			t.Fatal(err)
		}
		check(string(tgt.Deliver), true)
	}
	for _, bad := range []string{
		`{"connection": "c", "kind": "database", "table": "t", "mode": "overwrite"}`,
		`{"connection": "c", "kind": "database", "table": "t"}`,
		`{"connection": "c", "kind": "file", "path": "../x.csv", "format": "csv", "mode": "create"}`,
		`{"connection": "c", "kind": "file", "path": "/x.csv", "format": "csv", "mode": "create"}`,
		`{"connection": "c", "kind": "file", "path": "x.txt", "format": "fixed-width", "mode": "create"}`,
		`{"connection": "c", "kind": "file", "path": "x.csv", "format": "csv", "widths": {"a": 1}, "mode": "create"}`,
		`{"connection": "c", "kind": "kafka", "topic": "t", "mode": "replace"}`,
		`{"connection": "c", "kind": "kafka", "topic": "t", "table": "x"}`,
		`{"connection": "postgres://h/db", "kind": "database", "table": "t", "mode": "append"}`,
		`{"connection": "c", "kind": "s3"}`,
	} {
		check(bad, false)
	}
}
