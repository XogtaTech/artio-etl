package main

import (
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func buildCLI(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "artio-etl")
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	return bin
}

// Every document under examples/ is one the shared schema accepts, so each must
// get past decoding and structural validation. `validate` also asks whether this
// engine can run the document, and the examples include ones that need the
// PySpark engine (a file source, a cdc load on an Iceberg target); for those the
// only acceptable answer is that routing refusal, never a parse or contract
// error. The file source's `layout` object once failed every such document at
// decoding.
func TestExamplesValidateAndLineageRuns(t *testing.T) {
	bin := buildCLI(t)
	docs, err := filepath.Glob(filepath.Join("..", "..", "examples", "*.pipeline.json"))
	if err != nil || len(docs) == 0 {
		t.Fatalf("no examples found: %v", err)
	}
	for _, d := range docs {
		out, err := exec.Command(bin, "validate", "--file", d).CombinedOutput() // nosemgrep: go.lang.security.audit.dangerous-exec-command.dangerous-exec-command -- test code
		text := string(out)
		if err == nil {
			continue
		}
		if !strings.Contains(text, "this engine cannot honour") || !strings.Contains(text, "run this pipeline on the PySpark engine") {
			t.Errorf("validate %s: %v\n%s", filepath.Base(d), err, text)
		}
	}
	if out, err := exec.Command(bin, "lineage", "--dir", filepath.Join("..", "..", "examples")).CombinedOutput(); err != nil { // nosemgrep: go.lang.security.audit.dangerous-exec-command.dangerous-exec-command -- test code
		t.Errorf("lineage --dir examples: %v\n%s", err, out)
	}
}
