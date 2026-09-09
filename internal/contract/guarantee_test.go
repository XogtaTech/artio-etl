package contract

import (
	"strings"
	"testing"
)

// A guarantee this engine cannot answer for is refused at parse time.
//
// This is the part that makes the rest worth having. A misspelled guarantee
// that is quietly ignored is worse than no guarantee at all: the author
// believes the table is protected, the document says so to the next reader,
// and nothing checks anything. So an unknown name stops the document.
func TestAnUnknownGuaranteeIsRefusedRatherThanIgnored(t *testing.T) {
	for _, name := range []string{"exact_numbers", "replayble", "no-delete-file", "idempotent"} {
		err := validateGuarantees("/pipeline/targets/0/guarantees", []string{name})
		if err == nil {
			t.Errorf("guarantee %q was accepted; a name nothing checks is worse than none", name)
			continue
		}
		if !strings.Contains(err.Error(), name) {
			t.Errorf("the refusal for %q does not name it: %v", name, err)
		}
		// The refusal has to say what was available, or the author is left
		// guessing at a vocabulary they cannot see.
		for _, known := range Guarantees() {
			if !strings.Contains(err.Error(), known) {
				t.Errorf("the refusal for %q does not offer %q", name, known)
			}
		}
	}
}

func TestTheKnownGuaranteesAreAccepted(t *testing.T) {
	if err := validateGuarantees("/x", Guarantees()); err != nil {
		t.Fatalf("the engine's own vocabulary was refused: %v", err)
	}
}

// Asked for twice is a mistake worth naming: the author edited one line and
// meant to edit two.
func TestADuplicateGuaranteeIsRefused(t *testing.T) {
	err := validateGuarantees("/x", []string{GuaranteeReplayable, GuaranteeReplayable})
	if err == nil {
		t.Fatal("the same guarantee twice was accepted")
	}
}

// A whole document, through the parser, so the field is reachable from JSON
// and not only from Go.
func TestADocumentMayAskForGuarantees(t *testing.T) {
	raw := []byte(`{"version":"1.8","pipeline":{"name":"p",
	  "blocks":[{"name":"orders","source":{"kind":"iceberg","catalog":"c","table":"t"},
	             "columns":[{"name":"id","type":"string","keep":true}]}],
	  "targets":[{"block":"orders","table":"out","format":"iceberg",
	              "load":{"mode":"overwrite"},
	              "guarantees":["exact-numbers","replayable"]}]}}`)
	doc, err := Parse(raw)
	if err != nil {
		t.Fatalf("a 1.8 document asking for guarantees was refused: %v", err)
	}
	if got := doc.Pipeline.Targets[0].Guarantees; len(got) != 2 {
		t.Fatalf("guarantees = %v, want the two the document asked for", got)
	}
}

// And a bad name fails the document rather than the run.
func TestADocumentWithAnUnknownGuaranteeIsRefused(t *testing.T) {
	raw := []byte(`{"version":"1.8","pipeline":{"name":"p",
	  "blocks":[{"name":"orders","source":{"kind":"iceberg","catalog":"c","table":"t"},
	             "columns":[{"name":"id","type":"string","keep":true}]}],
	  "targets":[{"block":"orders","table":"out","format":"iceberg",
	              "load":{"mode":"overwrite"},"guarantees":["fast"]}]}}`)
	if _, err := Parse(raw); err == nil {
		t.Fatal("a document asking for a guarantee nothing checks was accepted")
	}
}
