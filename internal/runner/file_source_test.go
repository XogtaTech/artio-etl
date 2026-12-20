package runner

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/xogtatech/artio-etl/internal/plan"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/sources"
)

const ebcdicDoc = `{
  "version": "1.7",
  "pipeline": {
    "name": "ebcdic_file_source",
    "blocks": [{
      "name": "df_txn",
      "source": {"kind": "file", "connection": "landing", "format": "ebcdic", "path": "txn.dat",
                 "layout": {"kind": "copybook", "ref": "layouts/txn.cpy"}%s},
      "columns": [
        {"name": "TXN_ID", "type": "bigint", "keep": true, "alias": "txn_id"},
        {"name": "TXN_DATE", "type": "int", "keep": true, "alias": "txn_date_d",
         "transform": {"fn": "to_date", "args": [{"kind": "literal", "value": "yyyyMMdd"}]}},
        {"name": "AMOUNT", "type": "decimal(11,2)", "keep": true, "alias": "amount_d",
         "transform": {"fn": "cast", "args": [{"kind": "literal", "value": "decimal(18,2)"}]}}
      ]
    }],
    "targets": [{"block": "df_txn", "format": "iceberg", "catalog": "out", "table": "out.txn_decoded",
                 "load": {"mode": "overwrite", "strategy": "table"}}]
  }
}`

// A file source passes the capability check only for an ebcdic file read
// through a copybook, and the refusal names what was asked for.
func TestCheckAcceptsAnEBCDICFileSourceAndRefusesTheOthers(t *testing.T) {
	doc, err := contract.Parse([]byte(strings.Replace(ebcdicDoc, "%s", "", 1)))
	if err != nil {
		t.Fatal(err)
	}
	if err := plan.Check(doc); err != nil {
		t.Fatalf("an ebcdic copybook file: %v", err)
	}
	doc.Pipeline.Blocks[0].Source.Format = "fixed"
	doc.Pipeline.Blocks[0].Source.FileLayout.Kind = "file-layout"
	err = plan.Check(doc)
	if err == nil || !strings.Contains(err.Error(), `file format "fixed"`) {
		t.Fatalf("fixed: %v", err)
	}
	doc.Pipeline.Blocks[0].Source.Format = "ebcdic"
	if err = plan.Check(doc); err == nil || !strings.Contains(err.Error(), `layout kind "file-layout"`) {
		t.Fatalf("file-layout: %v", err)
	}
	doc.Pipeline.Blocks[0].Source.FileLayout.Kind = "copybook"
	doc.Pipeline.Blocks[0].Source.Options = map[string]any{"on_record_error": "skip"}
	if err = plan.Check(doc); err == nil || !strings.Contains(err.Error(), `"on_record_error"`) {
		t.Fatalf("skip: %v", err)
	}
}

// The single-stage EBCDIC document runs end to end: the file is decoded in
// process, the block's date and decimal casts apply, and the target is written.
func TestAnEBCDICFileSourceRunsThroughTheEngine(t *testing.T) {
	root := t.TempDir()
	bin := filepath.Join(root, "ebcdicgen")
	if out, err := exec.Command("go", "build", "-o", bin, "github.com/xogtatech/artio-etl/cmd/ebcdicgen").CombinedOutput(); err != nil {
		t.Skipf("cannot build the generator: %s", out)
	}
	land := filepath.Join(root, "landing")
	if err := os.MkdirAll(filepath.Join(root, "repo", "layouts"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(root, "repo", "docs"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(land, 0o755); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command(bin, "-rows", "300", "-out", filepath.Join(land, "txn.dat"), // nosemgrep: go.lang.security.audit.dangerous-exec-command.dangerous-exec-command -- test code
		"-copybook", filepath.Join(root, "repo", "layouts", "txn.cpy")).CombinedOutput(); err != nil {
		t.Fatalf("%s", out)
	}
	// the document sits in repo/docs; its ref, layouts/txn.cpy, is under repo
	docPath := filepath.Join(root, "repo", "docs", "ebcdic.pipeline.json")
	if err := os.WriteFile(docPath, []byte(strings.Replace(ebcdicDoc, "%s", "", 1)), 0o644); err != nil {
		t.Fatal(err)
	}
	doc, err := contract.LoadDocument(docPath)
	if err != nil {
		t.Fatal(err)
	}
	res, err := Run(doc, Options{
		Connections: &contract.Connections{Connections: map[string]contract.Connection{"landing": {BasePath: land}}},
		Catalogs:    sources.Catalogs{"out": {Kind: "hadoop", Warehouse: filepath.Join(root, "out"), Access: "readwrite"}},
		Warehouse:   filepath.Join(root, "landed"), Format: "parquet", Ctx: context.Background(), SourceReaders: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != "succeeded" {
		t.Fatalf("%s: %+v", res.Status, res.Failure)
	}
	if res.RowsRead["df_txn"] != 300 {
		t.Fatalf("rows read %v", res.RowsRead)
	}
	rows := 0
	for _, w := range res.Targets {
		rows += w.RowCount
	}
	if rows != 300 {
		t.Fatalf("rows written %d", rows)
	}
}
