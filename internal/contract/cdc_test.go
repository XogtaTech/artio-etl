package contract

import (
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/xeipuuv/gojsonschema"
)

const cdcDoc = `{"version":"1.9","pipeline":{"name":"p","blocks":[{"name":"orders",
 "source":{"kind":"cdc","connection":"pg","driver":"postgres","table":"public.orders","publication":"pub","slot":"s"},
 "columns":[{"name":"id","type":"bigint","keep":true}]}],"joins":[],
 "targets":[{"block":"orders","catalog":"lake","table":"db.orders","format":"iceberg",
  "load":{"mode":"cdc","keys":["id"],"operationColumn":"_cdc_op","sequenceColumn":"_cdc_seq",
   "operations":{"insert":["I"],"update":["U"],"delete":["D"]},"deleteMode":"hard"}}]}}`

func TestACdcDocumentParsesAndMatchesTheSharedSchema(t *testing.T) {
	doc, err := Parse([]byte(cdcDoc))
	if err != nil {
		t.Fatal(err)
	}
	if !doc.HasCDC() || !doc.Pipeline.Blocks[0].IsCDC() {
		t.Error("not recognised as cdc")
	}
	// The schema as a whole holds a lookahead pattern Go's regexp cannot
	// compile, so the cdc parts are checked as their own definitions.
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
	var d struct {
		Pipeline struct {
			Blocks []struct {
				Source json.RawMessage `json:"source"`
			} `json:"blocks"`
			Targets []struct {
				Load json.RawMessage `json:"load"`
			} `json:"targets"`
		} `json:"pipeline"`
	}
	_ = json.Unmarshal([]byte(cdcDoc), &d)
	for name, instance := range map[string]json.RawMessage{"cdcSource": d.Pipeline.Blocks[0].Source, "loadCdc": d.Pipeline.Targets[0].Load} {
		defs := map[string]json.RawMessage{"connectionRef": whole.Defs["connectionRef"], "operationCodes": whole.Defs["operationCodes"], name: whole.Defs[name]}
		sch, _ := json.Marshal(map[string]any{"$ref": "#/$defs/" + name, "$defs": defs})
		res, err := gojsonschema.Validate(gojsonschema.NewBytesLoader(sch), gojsonschema.NewBytesLoader(instance))
		if err != nil {
			t.Fatal(err)
		}
		if !res.Valid() {
			t.Errorf("the schema rejects the %s: %v", name, res.Errors())
		}
	}
}

func TestCdcRefusals(t *testing.T) {
	cases := []struct {
		name, from, to, code string
	}{
		{"needs 1.9", `"version":"1.9"`, `"version":"1.8"`, "UNDECLARED_FEATURE"},
		{"no driver", `"driver":"postgres",`, ``, "MISSING_DRIVER"},
		{"table without schema", `"public.orders"`, `"orders"`, "MISSING_TABLE"},
		{"no publication", `"publication":"pub",`, ``, "MISSING_PUBLICATION"},
		{"no slot", `,"slot":"s"`, ``, "MISSING_SLOT"},
		{"bad snapshot mode", `"slot":"s"`, `"slot":"s","snapshot":"sometimes"`, "UNSUPPORTED_SNAPSHOT"},
		{"startAt with a snapshot", `"slot":"s"`, `"slot":"s","startAt":{"lsn":"0/1"}`, "INVALID_START_AT"},
		{"filters", `"keep":true}]}],"joins"`, `"keep":true}],"filters":["id > 1"]}],"joins"`, "CDC_UNSUPPORTED_BLOCK"},
		{"batch load mode", `"mode":"cdc"`, `"mode":"append"`, "CDC_TARGET"},
		{"cdc load without delete codes", `"operations":{"insert":["I"],"update":["U"],"delete":["D"]}`, `"operations":{"insert":["I"],"update":["U"],"delete":[]}`, "MISSING_OPERATIONS"},
		{"cdc load without keys", `"keys":["id"],`, ``, "MISSING_MERGE_KEYS"},
		{"a join over a cdc block", `"joins":[]`,
			`"joins":[{"name":"j","left":"orders","right":"orders","type":"inner","using":["id"]}]`, "CDC_STREAM_JOIN"},
		{"a batch block beside it", `"joins":[]`, `"joins":[]`, ""},
	}
	for _, c := range cases {
		raw := strings.Replace(cdcDoc, c.from, c.to, 1)
		if c.name == "a batch block beside it" {
			raw = strings.Replace(cdcDoc, `"blocks":[`, `"blocks":[{"name":"b","source":{"kind":"file","format":"csv","path":"x"},"columns":[{"name":"a","type":"string"}]},`, 1)
			c.code = "CDC_MIXED_DOCUMENT"
		}
		_, err := Parse([]byte(raw))
		if err == nil {
			t.Errorf("%s: accepted", c.name)
			continue
		}
		if e, ok := err.(*Error); !ok || e.Code != c.code {
			t.Errorf("%s: %v, want %s", c.name, err, c.code)
		}
	}
}

// TestDriverFieldsBelongToTheirDriver: each driver's fields are accepted for
// that driver and refused for every other, by the Go validation and by the
// JSON schema alike, so a UI that validates against the schema and an engine
// that validates in Go agree.
func TestDriverFieldsBelongToTheirDriver(t *testing.T) {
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

	// base is a valid source for each driver; extra is added to it.
	base := map[string]string{
		"postgres":  `"table":"public.orders","publication":"pub","slot":"s"`,
		"mysql":     `"table":"shop.orders"`,
		"mongodb":   `"table":"shop.orders"`,
		"sqlserver": `"table":"dbo.orders"`,
		"kafka":     `"topic":"orders"`,
	}
	cases := []struct {
		driver, extra string
		ok            bool
	}{
		{"mysql", `"serverId":77`, true},
		{"mongodb", `"fullDocument":"required"`, true},
		{"sqlserver", `"captureInstance":"dbo_orders","pollInterval":"250ms"`, true},
		{"kafka", `"format":"json","onBadRecord":"skip","consumerGroup":"g"`, true},
		{"kafka", `"snapshot":"never","startAt":{"position":"latest"}`, true},
		{"mysql", `"snapshot":"never","startAt":{"gtid":"3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"}`, true},
		{"postgres", `"serverId":77`, false},
		{"mongodb", `"serverId":77`, false},
		{"postgres", `"fullDocument":"required"`, false},
		{"mysql", `"fullDocument":"required"`, false},
		{"postgres", `"captureInstance":"x"`, false},
		{"kafka", `"pollInterval":"1s"`, false},
		{"mysql", `"topic":"orders"`, false},
		{"sqlserver", `"consumerGroup":"g"`, false},
		{"mysql", `"publication":"p"`, false},
		{"mongodb", `"slot":"s"`, false},
		{"kafka", `"publication":"p"`, false},
		{"postgres", `"snapshot":"never","startAt":{"position":"latest"}`, false},
		{"postgres", `"snapshot":"never","startAt":{"gtid":"x"}`, false},
		{"kafka", `"startAt":{"lsn":"0/1"}`, false},
	}
	for _, c := range cases {
		src := `{"kind":"cdc","connection":"c","driver":"` + c.driver + `",` + base[c.driver] + `,` + c.extra + `}`
		res, err := gojsonschema.Validate(gojsonschema.NewBytesLoader(schema), gojsonschema.NewStringLoader(src))
		if err != nil {
			t.Fatal(err)
		}
		if res.Valid() != c.ok {
			t.Errorf("schema: %s %s: valid=%v, want %v (%v)", c.driver, c.extra, res.Valid(), c.ok, res.Errors())
		}
		doc := strings.Replace(cdcDoc, `{"kind":"cdc","connection":"pg","driver":"postgres","table":"public.orders","publication":"pub","slot":"s"}`, src, 1)
		if c.driver == "kafka" {
			doc = strings.Replace(doc, `"keep":true}]}]`, `"keep":true}]}]`, 1)
		}
		_, perr := Parse([]byte(doc))
		if (perr == nil) != c.ok {
			t.Errorf("go: %s %s: err=%v, want ok=%v", c.driver, c.extra, perr, c.ok)
		}
	}
}

// A cdc target's quality rules would not be applied (a change stream has no
// whole dataset for them), so the document is refused rather than accepted
// with them silently ignored, as a cdc block's own quality is.
func TestACdcTargetRefusesQuality(t *testing.T) {
	doc := strings.Replace(cdcDoc, `"format":"iceberg",`,
		`"format":"iceberg","quality":{"deadLetter":{"table":"db.dl"},"columns":[{"column":"id","notNull":true}]},`, 1)
	_, err := Parse([]byte(doc))
	if err == nil || !strings.Contains(err.Error(), "CDC_TARGET at /pipeline/targets/0/quality") {
		t.Fatalf("%v", err)
	}
}
