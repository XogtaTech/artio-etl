package contract

import (
	"encoding/json"
	"os"
	"testing"

	"github.com/xeipuuv/gojsonschema"
)

// The changetable driver's fields are accepted for that driver and refused for
// every other, and each layout's required fields are enforced, by the Go
// validation and by the JSON schema alike.
func TestChangeTableSourceFields(t *testing.T) {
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
	schema, _ := json.Marshal(map[string]any{"$ref": "#/$defs/cdcSource", "$defs": map[string]json.RawMessage{
		"connectionRef": whole.Defs["connectionRef"], "cdcSource": whole.Defs["cdcSource"]}})

	generic := `"table":"APP.ORDERS","layout":"generic","changeTable":"APP.ORDERS_J","opColumn":"op","seqColumn":"seq","ops":{"insert":["I"],"update":["U"],"delete":["D"]}`
	cases := []struct {
		name, src string
		ok        bool
	}{
		{"db2-sqlrep, everything looked up", `"driver":"changetable","table":"APP.ORDERS","layout":"db2-sqlrep"`, true},
		{"db2-sqlrep with a CD table and a prefix", `"driver":"changetable","table":"APP.ORDERS","layout":"db2-sqlrep","changeTable":"ASN.CDORDERS","beforePrefix":"X","pollInterval":"250ms"`, true},
		{"generic", `"driver":"changetable",` + generic, true},
		{"generic with a tx column, a prefix, a base table", `"driver":"changetable",` + generic + `,"txColumn":"tx","beforePrefix":"x_","baseTable":"APP.ORDERS_V","tsColumn":"ts","orderColumn":"ord"`, true},
		{"generic with separate before rows", `"driver":"changetable",` + generic[:len(generic)-len(`"delete":["D"]}`)] + `"delete":["D"],"updateBefore":["B"]},"beforeRow":true`, true},
		{"no layout", `"driver":"changetable","table":"APP.ORDERS"`, false},
		{"an unknown layout", `"driver":"changetable","table":"APP.ORDERS","layout":"debezium"`, false},
		{"generic without a change table", `"driver":"changetable","table":"APP.ORDERS","layout":"generic","opColumn":"op","seqColumn":"seq","ops":{"insert":["I"],"update":["U"],"delete":["D"]}`, false},
		{"generic without ops", `"driver":"changetable","table":"APP.ORDERS","layout":"generic","changeTable":"J","opColumn":"op","seqColumn":"seq"`, false},
		{"generic without a sequence", `"driver":"changetable","table":"APP.ORDERS","layout":"generic","changeTable":"J","opColumn":"op","ops":{"insert":["I"],"update":["U"],"delete":["D"]}`, false},
		{"beforeRow without its codes", `"driver":"changetable",` + generic + `,"beforeRow":true`, false},
		{"beforeRow and beforePrefix", `"driver":"changetable",` + generic[:len(generic)-len(`"delete":["D"]}`)] + `"delete":["D"],"updateBefore":["B"]},"beforeRow":true,"beforePrefix":"x_"`, false},
		{"one code twice", `"driver":"changetable","table":"APP.ORDERS","layout":"generic","changeTable":"J","opColumn":"op","seqColumn":"seq","ops":{"insert":["I"],"update":["I"],"delete":["D"]}`, false},
		{"a quote in a name", `"driver":"changetable",` + generic + `,"txColumn":"a\"b"`, false},
		{"a sub-50ms poll", `"driver":"changetable","table":"APP.ORDERS","layout":"db2-sqlrep","pollInterval":"10ms"`, false},
		{"a capture instance", `"driver":"changetable","table":"APP.ORDERS","layout":"db2-sqlrep","captureInstance":"x"`, false},
		{"changeTable on postgres", `"driver":"postgres","table":"public.orders","publication":"p","slot":"s","changeTable":"j"`, false},
		{"layout on sqlserver", `"driver":"sqlserver","table":"dbo.orders","layout":"generic"`, false},
		{"ops on mysql", `"driver":"mysql","table":"shop.orders","ops":{"insert":["I"]}`, false},
		{"beforeRow on kafka", `"driver":"kafka","topic":"orders","beforeRow":true`, false},
	}
	for _, c := range cases {
		src := `{"kind":"cdc","connection":"c",` + c.src + `}`
		res, err := gojsonschema.Validate(gojsonschema.NewBytesLoader(schema), gojsonschema.NewStringLoader(src))
		if err != nil {
			t.Fatal(err)
		}
		// The schema carries the shape; some refusals (a code listed twice, a
		// name with a quote, beforeRow without its codes) are Go-only checks.
		goOnly := map[string]bool{"one code twice": true, "a quote in a name": true, "beforeRow without its codes": true, "beforeRow and beforePrefix": true, "a sub-50ms poll": true}
		if !goOnly[c.name] && res.Valid() != c.ok {
			t.Errorf("schema: %s: valid=%v, want %v (%v)", c.name, res.Valid(), c.ok, res.Errors())
		}
		doc := `{"version":"1.9","pipeline":{"name":"p","blocks":[{"name":"orders","source":` + src + `,"columns":[{"name":"id","type":"bigint","keep":true}]}],"joins":[],
 "targets":[{"block":"orders","catalog":"lake","table":"db.orders","format":"iceberg",
  "load":{"mode":"cdc","keys":["id"],"operationColumn":"_cdc_op","sequenceColumn":"_cdc_seq","operations":{"insert":["I"],"update":["U"],"delete":["D"]},"deleteMode":"hard"}}]}}`
		_, perr := Parse([]byte(doc))
		if (perr == nil) != c.ok {
			t.Errorf("go: %s: err=%v, want ok=%v", c.name, perr, c.ok)
		}
	}
}
