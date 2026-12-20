package runner

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/sources"
)

// skipFixture writes a 300-record EBCDIC file with records 11 and 65
// (1-based) damaged: an invalid COMP-3 nibble in CUST_ID, and a non-digit in
// TXN_ID. It returns the root holding landing/, repo/ and the document.
func skipFixture(t *testing.T) (root string, doc *contract.Document) {
	t.Helper()
	root = t.TempDir()
	bin := filepath.Join(root, "ebcdicgen")
	if out, err := exec.Command("go", "build", "-o", bin, "github.com/xogtatech/artio-etl/cmd/ebcdicgen").CombinedOutput(); err != nil {
		t.Skipf("cannot build the generator: %s", out)
	}
	land := filepath.Join(root, "landing")
	for _, d := range []string{land, filepath.Join(root, "repo", "layouts"), filepath.Join(root, "repo", "docs")} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if out, err := exec.Command(bin, "-rows", "300", "-out", filepath.Join(land, "txn.dat"), // nosemgrep: go.lang.security.audit.dangerous-exec-command.dangerous-exec-command -- test code
		"-copybook", filepath.Join(root, "repo", "layouts", "txn.cpy")).CombinedOutput(); err != nil {
		t.Fatalf("%s", out)
	}
	raw, err := os.ReadFile(filepath.Join(land, "txn.dat"))
	if err != nil {
		t.Fatal(err)
	}
	const recLen = 164
	raw[10*recLen+22] = 0xAB
	raw[64*recLen+3] = 0xFA
	if err := os.WriteFile(filepath.Join(land, "txn.dat"), raw, 0o644); err != nil {
		t.Fatal(err)
	}
	docPath := filepath.Join(root, "repo", "docs", "ebcdic.pipeline.json")
	if err := os.WriteFile(docPath, []byte(strings.Replace(ebcdicDoc, "%s", "", 1)), 0o644); err != nil {
		t.Fatal(err)
	}
	doc, err = contract.LoadDocument(docPath)
	if err != nil {
		t.Fatal(err)
	}
	return root, doc
}

func skipOptions(root string) Options {
	return Options{
		Connections: &contract.Connections{Connections: map[string]contract.Connection{"landing": {BasePath: filepath.Join(root, "landing")}}},
		Catalogs:    sources.Catalogs{"out": {Kind: "hadoop", Warehouse: filepath.Join(root, "out"), Access: "readwrite"}},
		Warehouse:   filepath.Join(root, "landed"), Format: "parquet", Ctx: context.Background(),
	}
}

// Without the opt-in the first bad record fails the run, as before.
func TestABadEBCDICRecordFailsTheRunByDefault(t *testing.T) {
	root, doc := skipFixture(t)
	res, err := Run(doc, skipOptions(root))
	if err == nil || res.Status == "succeeded" || !strings.Contains(err.Error(), "record 11") {
		t.Fatalf("status %s, err %v", res.Status, err)
	}
	if len(res.SkippedRecords) != 0 {
		t.Fatalf("a failed run reported skips: %+v", res.SkippedRecords)
	}
}

// With a bound the run succeeds on the good records; the result carries the
// count apart from the rows read.
func TestSkippedEBCDICRecordsAreCountedOnTheResult(t *testing.T) {
	root, doc := skipFixture(t)
	opts := skipOptions(root)
	opts.SkipBadRecords = 5
	res, err := Run(doc, opts)
	if err != nil || res.Status != "succeeded" {
		t.Fatalf("status %s, err %v, %+v", res.Status, err, res.Failure)
	}
	if res.RowsRead["df_txn"] != 298 || res.Nodes["df_txn"] != 298 {
		t.Fatalf("rows read %v nodes %v: want the 298 decoded rows", res.RowsRead, res.Nodes)
	}
	want := SkippedRecords{Block: "df_txn", Count: 2, FirstRecord: 11}
	if len(res.SkippedRecords) != 1 {
		t.Fatalf("skipped: %+v", res.SkippedRecords)
	}
	got := res.SkippedRecords[0]
	if got.Block != want.Block || got.Count != want.Count || got.FirstRecord != want.FirstRecord || got.Reason == "" {
		t.Fatalf("skipped %+v, want %+v with a reason", got, want)
	}
	rows := 0
	for _, w := range res.Targets {
		rows += w.RowCount
	}
	if rows != 298 {
		t.Fatalf("rows written %d", rows)
	}
	raw, err := json.Marshal(res)
	if err != nil || !strings.Contains(string(raw), `"skippedRecords":[{"block":"df_txn","count":2,"firstRecord":11,"reason":`) {
		t.Fatalf("json: %s", raw)
	}
}

// A run past its bound fails and says which record started it.
func TestTooManySkippedEBCDICRecordsFailTheRun(t *testing.T) {
	root, doc := skipFixture(t)
	opts := skipOptions(root)
	opts.SkipBadRecords = 1
	res, err := Run(doc, opts)
	if err == nil || res.Status == "succeeded" || !strings.Contains(err.Error(), "more than the 1 allowed") {
		t.Fatalf("status %s, err %v", res.Status, err)
	}
}

// A run that skipped nothing has no skippedRecords key at all.
func TestARunWithNothingSkippedOmitsTheField(t *testing.T) {
	raw, err := json.Marshal(&Result{Pipeline: "p"})
	if err != nil || strings.Contains(string(raw), "skippedRecords") {
		t.Fatalf("%s %v", raw, err)
	}
}
