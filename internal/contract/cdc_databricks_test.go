package contract

import (
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/xeipuuv/gojsonschema"
)

func TestDatabricksSourceFields(t *testing.T) {
	mk := func(s Source) *Document {
		s.Kind, s.Connection = "cdc", "dbx"
		if s.Table == "" {
			s.Table = "main.sales.orders"
		}
		return &Document{Version: "1.9", Pipeline: Pipeline{Name: "p",
			Blocks:  []Block{{Name: "b", Source: s, Columns: []Column{{Name: "id", Type: "bigint", Keep: true}}}},
			Targets: []Target{{Block: "b", Format: "iceberg", Catalog: "c", Table: "t", Load: Load{Mode: "cdc", Keys: []string{"id"}, OperationColumn: "_cdc_op", Operations: &Operations{Delete: []string{"D"}}}}}}}
	}
	for name, s := range map[string]Source{
		"defaults":      {Driver: "databricks"},
		"poll":          {Driver: "databricks", PollInterval: "30s"},
		"a minute":      {Driver: "databricks", PollInterval: "1m", OnNewColumn: "ignore"},
		"quoted-style":  {Driver: "databricks", Table: "my-cat.s1.orders_2"},
		"replay a time": {Driver: "databricks", Snapshot: "never", StartAt: &StartAt{Timestamp: "2026-11-01T00:00:00Z"}},
	} {
		d := mk(s)
		if err := d.Validate(); err != nil {
			t.Errorf("%s: %v", name, err)
		}
		if err := d.Validate(); err != nil { // idempotent
			t.Errorf("%s again: %v", name, err)
		}
	}
	for name, s := range map[string]Source{
		"two-part name":    {Driver: "databricks", Table: "sales.orders"},
		"one-part name":    {Driver: "databricks", Table: "orders"},
		"four-part name":   {Driver: "databricks", Table: "a.b.c.d"},
		"empty part":       {Driver: "databricks", Table: "main..orders"},
		"poll under 1s":    {Driver: "databricks", PollInterval: "500ms"},
		"bad poll":         {Driver: "databricks", PollInterval: "soon"},
		"capture inst":     {Driver: "databricks", CaptureInstance: "x"},
		"a slot":           {Driver: "databricks", Slot: "s"},
		"a topic":          {Driver: "databricks", Topic: "t"},
		"poll on mysql":    {Driver: "mysql", Table: "db.t", PollInterval: "5s"},
		"three-part mssql": {Driver: "sqlserver", Table: "a.b.c"},
	} {
		if err := mk(s).Validate(); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	err := mk(Source{Driver: "databricks", Table: "sales.orders"}).Validate()
	if err == nil || !strings.Contains(err.Error(), "catalog.schema.table") {
		t.Errorf("the refusal does not name the fix: %v", err)
	}
}

func TestSchemaHasTheDatabricksSource(t *testing.T) {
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
	defs := map[string]json.RawMessage{"connectionRef": whole.Defs["connectionRef"], "cdcSource": whole.Defs["cdcSource"]}
	sch, _ := json.Marshal(map[string]any{"$ref": "#/$defs/cdcSource", "$defs": defs})
	check := func(instance string) bool {
		res, err := gojsonschema.Validate(gojsonschema.NewBytesLoader(sch), gojsonschema.NewStringLoader(instance))
		if err != nil {
			t.Fatal(err)
		}
		return res.Valid()
	}
	for _, ok := range []string{
		`{"kind":"cdc","connection":"dbx","driver":"databricks","table":"main.sales.orders"}`,
		`{"kind":"cdc","connection":"dbx","driver":"databricks","table":"main.sales.orders","pollInterval":"30s","onNewColumn":"add"}`,
	} {
		if !check(ok) {
			t.Errorf("rejected: %s", ok)
		}
	}
	for _, bad := range []string{
		`{"kind":"cdc","connection":"dbx","driver":"databricks","table":"sales.orders"}`,
		`{"kind":"cdc","connection":"dbx","driver":"databricks","table":"a.b.c.d"}`,
		`{"kind":"cdc","connection":"dbx","driver":"databricks","table":"main.sales.orders","captureInstance":"x"}`,
		`{"kind":"cdc","connection":"pg","driver":"postgres","table":"public.a.b","publication":"p","slot":"s"}`,
		`{"kind":"cdc","connection":"my","driver":"mysql","table":"db.t","pollInterval":"5s"}`,
	} {
		if check(bad) {
			t.Errorf("accepted: %s", bad)
		}
	}
}
