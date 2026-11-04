package cdc

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The error catalogue in docs/CDC.md is generated from Catalogue, between two
// markers, and this test fails when the two disagree, so the document cannot
// drift from errors.go again. To rewrite the block after changing a code or a
// meaning:
//
//	SNOOK_REGEN_CDC_DOC=1 go test ./internal/cdc -run TestDocCatalogueMatches
const (
	docBegin = "<!-- cdc-codes:begin (generated from internal/cdc/errors.go; see errors_doc_test.go) -->"
	docEnd   = "<!-- cdc-codes:end -->"
)

// catalogueBlock is the text that belongs between the markers.
func catalogueBlock() string {
	var b strings.Builder
	fmt.Fprintf(&b, "%d codes.\n\n| code | meaning |\n|---|---|\n", len(Catalogue))
	for _, c := range Catalogue {
		fmt.Fprintf(&b, "| `%s` | %s |\n", c.Code, strings.ReplaceAll(c.Meaning, "|", `\|`))
	}
	return b.String()
}

func TestDocCatalogueMatches(t *testing.T) {
	path := filepath.Join("..", "..", "docs", "CDC.md")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	doc := string(raw)
	i, j := strings.Index(doc, docBegin), strings.Index(doc, docEnd)
	if i < 0 || j < i {
		t.Fatalf("docs/CDC.md has no %q ... %q block around the error catalogue", docBegin, docEnd)
	}
	have := doc[i+len(docBegin)+1 : j]
	want := catalogueBlock()
	if have == want {
		return
	}
	if os.Getenv("SNOOK_REGEN_CDC_DOC") != "" {
		out := doc[:i+len(docBegin)+1] + want + doc[j:]
		if err := os.WriteFile(path, []byte(out), 0o644); err != nil {
			t.Fatal(err)
		}
		t.Logf("rewrote the catalogue block of docs/CDC.md (%d codes)", len(Catalogue))
		return
	}
	hl, wl := strings.Split(have, "\n"), strings.Split(want, "\n")
	for k := 0; k < max(len(hl), len(wl)); k++ {
		var h, w string
		if k < len(hl) {
			h = hl[k]
		}
		if k < len(wl) {
			w = wl[k]
		}
		if h != w {
			t.Fatalf("docs/CDC.md's error catalogue differs from internal/cdc/errors.go at line %d of the block:\n doc: %s\ncode: %s\n"+
				"regenerate with: SNOOK_REGEN_CDC_DOC=1 go test ./internal/cdc -run TestDocCatalogueMatches", k+1, h, w)
		}
	}
}
