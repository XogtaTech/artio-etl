package contract

import (
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/xeipuuv/gojsonschema"
)

// The oracle driver's fields are validated in Go and in the JSON schema alike.
func TestOracleFieldsBelongToTheOracleDriver(t *testing.T) {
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

	cases := []struct {
		src string
		ok  bool
		// goOnly: the schema leaves it to the Go validator (a duration's value,
		// a field the shared enum lets through).
		goOnly bool
	}{
		{`"driver":"oracle","table":"APP.ORDERS"`, true, false},
		{`"driver":"oracle","table":"APP.ORDERS","pdb":"FREEPDB1","pollInterval":"250ms"`, true, false},
		{`"driver":"oracle","table":"APP.ORDERS","snapshot":"never","startAt":{"lsn":"2149537"}`, true, false},
		{`"driver":"oracle","table":"APP.ORDERS","pdb":"1bad"`, false, false},
		{`"driver":"oracle","table":"APP.ORDERS","pdb":"a b"`, false, false},
		{`"driver":"oracle","table":"APP.ORDERS","heartbeatInterval":"30s"`, true, false},
		{`"driver":"oracle","table":"APP.ORDERS","heartbeatInterval":"0"`, true, false},
		{`"driver":"oracle","table":"APP.ORDERS","heartbeatInterval":"100ms"`, false, true},
		{`"driver":"oracle","table":"APP.ORDERS","heartbeatInterval":"soon"`, false, true},
		{`"driver":"postgres","table":"public.orders","publication":"p","slot":"s","heartbeatInterval":"30s"`, false, false},
		{`"driver":"oracle","table":"APP.ORDERS","pollInterval":"10ms"`, false, true},
		{`"driver":"oracle","table":"APP.ORDERS","pollInterval":"soon"`, false, true},
		{`"driver":"oracle","table":"APP.ORDERS","captureInstance":"x"`, false, true},
		{`"driver":"oracle","table":"APP.ORDERS","publication":"p","slot":"s"`, false, false},
		{`"driver":"oracle","table":"ORDERS"`, false, false},
		{`"driver":"sqlserver","table":"dbo.orders","pdb":"FREEPDB1"`, false, false},
		{`"driver":"postgres","table":"public.orders","publication":"p","slot":"s","pdb":"FREEPDB1"`, false, false},
		{`"driver":"mysql","table":"shop.orders","pdb":"FREEPDB1"`, false, false},
	}
	for _, c := range cases {
		src := `{"kind":"cdc","connection":"c",` + c.src + `}`
		// The schema checks the shape; "ORDERS" with no schema is the Go
		// validator's rule (the schema says a table is a string).
		res, err := gojsonschema.Validate(gojsonschema.NewBytesLoader(schema), gojsonschema.NewStringLoader(src))
		if err != nil {
			t.Fatal(err)
		}
		if !c.goOnly && !strings.Contains(c.src, `"table":"ORDERS"`) && res.Valid() != c.ok {
			t.Errorf("schema: %s: valid=%v, want %v (%v)", c.src, res.Valid(), c.ok, res.Errors())
		}
		doc := strings.Replace(cdcDoc, `{"kind":"cdc","connection":"pg","driver":"postgres","table":"public.orders","publication":"pub","slot":"s"}`, src, 1)
		_, perr := Parse([]byte(doc))
		if (perr == nil) != c.ok {
			t.Errorf("go: %s: err=%v, want ok=%v", c.src, perr, c.ok)
		}
	}
}
