package runner

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

// A source's warnings (mainframeconv's Config.Warnings, carried on the
// stream) go into the result, named by block, and are said on stderr: a
// setting the customer chose is allowed, never silent.
func TestSourceWarningsAreRecordedOnTheResult(t *testing.T) {
	res := &Result{Pipeline: "p"}
	var stderr bytes.Buffer
	const w = "s3_endpoint http://store.example:9000 is plain http: object data travels unencrypted and the store's identity is not verified"
	recordSourceWarnings(res, "df_txn", []string{w}, &stderr)
	recordSourceWarnings(res, "df_other", nil, &stderr)
	if len(res.Warnings) != 1 || res.Warnings[0] != (SourceWarning{Block: "df_txn", Warning: w}) {
		t.Fatalf("warnings: %+v", res.Warnings)
	}
	if stderr.String() != "warning: block df_txn: "+w+"\n" {
		t.Fatalf("stderr: %q", stderr.String())
	}
	raw, err := json.Marshal(res)
	if err != nil || !strings.Contains(string(raw), `"warnings":[{"block":"df_txn","warning":"s3_endpoint http://store.example:9000 is plain http`) {
		t.Fatalf("json: %s", raw)
	}
}

// A run with no warnings has no warnings key at all.
func TestARunWithoutWarningsOmitsTheField(t *testing.T) {
	root, doc := skipFixture(t)
	o := skipOptions(root)
	o.SkipBadRecords = 5
	res, err := Run(doc, o)
	if err != nil || res.Status != "succeeded" {
		t.Fatalf("status %s, err %v", res.Status, err)
	}
	raw, err := json.Marshal(res)
	if err != nil || len(res.Warnings) != 0 || strings.Contains(string(raw), `"warnings"`) {
		t.Fatalf("%s %v", raw, err)
	}
}
