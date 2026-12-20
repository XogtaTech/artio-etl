package main

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

const skipDoc = `{
  "version": "1.7",
  "pipeline": {
    "name": "ebcdic_skip",
    "blocks": [{
      "name": "df_txn",
      "source": {"kind": "file", "connection": "landing", "format": "ebcdic", "path": "txn.dat",
                 "layout": {"kind": "copybook", "ref": "layouts/txn.cpy"}},
      "columns": [{"name": "TXN_ID", "type": "bigint", "keep": true, "alias": "txn_id"}]
    }],
    "targets": [{"block": "df_txn", "format": "iceberg", "catalog": "out", "table": "out.txn",
                 "load": {"mode": "overwrite", "strategy": "table"}}]
  }
}`

// `run --skip-bad-records` prints the count, writes it to the detail file of
// --manifest-dir, and without the flag the same file fails the run.
func TestRunPrintsTheSkippedRecordCount(t *testing.T) {
	cli := buildCLI(t)
	root := t.TempDir()
	gen := filepath.Join(root, "ebcdicgen")
	if out, err := exec.Command("go", "build", "-o", gen, "github.com/xogtatech/artio-etl/cmd/ebcdicgen").CombinedOutput(); err != nil {
		t.Skipf("cannot build the generator: %s", out)
	}
	for _, d := range []string{"landing", "repo/layouts", "repo/docs"} {
		if err := os.MkdirAll(filepath.Join(root, d), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	dat := filepath.Join(root, "landing", "txn.dat")
	if out, err := exec.Command(gen, "-rows", "100", "-out", dat, "-copybook", filepath.Join(root, "repo/layouts/txn.cpy")).CombinedOutput(); err != nil { // nosemgrep: go.lang.security.audit.dangerous-exec-command.dangerous-exec-command -- test code
		t.Fatalf("%s", out)
	}
	raw, _ := os.ReadFile(dat)
	raw[39*164+3] = 0xFA // record 40
	if err := os.WriteFile(dat, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	write := func(name, body string) string {
		p := filepath.Join(root, name)
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		return p
	}
	doc := write("repo/docs/skip.pipeline.json", skipDoc)
	conns := write("connections.json", `{"connections":{"landing":{"basePath":"`+filepath.Join(root, "landing")+`"}}}`)
	cats := write("catalogs.json", `{"out":{"kind":"hadoop","warehouse":"`+filepath.Join(root, "out")+`","access":"readwrite"}}`)
	args := []string{"run", "--file", doc, "--connections-file", conns, "--catalogs-file", cats,
		"--warehouse", filepath.Join(root, "landed"), "--format", "parquet"}

	if out, err := exec.Command(cli, args...).CombinedOutput(); err == nil || !strings.Contains(string(out), "record 40") { // nosemgrep: go.lang.security.audit.dangerous-exec-command.dangerous-exec-command -- test code
		t.Fatalf("without the flag: %v\n%s", err, out)
	}

	out, err := exec.Command(cli, append(args, "--skip-bad-records", "3", "--manifest-dir", filepath.Join(root, "m"))...).Output() // nosemgrep: go.lang.security.audit.dangerous-exec-command.dangerous-exec-command -- test code
	if err != nil {
		t.Fatalf("run: %v\n%s", err, out)
	}
	var res struct {
		Status         string
		RowsRead       map[string]int64
		SkippedRecords []struct {
			Block       string
			Count       int64
			FirstRecord int64
			Reason      string
		}
	}
	if err := json.Unmarshal(out, &res); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if res.Status != "succeeded" || res.RowsRead["df_txn"] != 99 || len(res.SkippedRecords) != 1 ||
		res.SkippedRecords[0].Count != 1 || res.SkippedRecords[0].FirstRecord != 40 || res.SkippedRecords[0].Reason == "" {
		t.Fatalf("printed result: %s", out)
	}
	files, _ := filepath.Glob(filepath.Join(root, "m", "*.detail.json"))
	if len(files) != 1 {
		t.Fatalf("detail files: %v", files)
	}
	detail, _ := os.ReadFile(files[0])
	if !strings.Contains(string(detail), `"skippedRecords"`) || !strings.Contains(string(detail), `"firstRecord": 40`) {
		t.Fatalf("detail: %s", detail)
	}
	// the shared manifest schema forbids extra keys, so it must not carry it
	plain, _ := filepath.Glob(filepath.Join(root, "m", "*.json"))
	for _, f := range plain {
		if strings.HasSuffix(f, ".detail.json") {
			continue
		}
		b, _ := os.ReadFile(f)
		if strings.Contains(string(b), "skippedRecords") {
			t.Fatalf("manifest carries a key its schema forbids: %s", b)
		}
	}
}
