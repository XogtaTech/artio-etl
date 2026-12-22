package egress

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

// B-02, read as the engine reads it: the identifiers of a predicate are the
// columns predicate.Compile makes of it, not words left over after a regular
// expression strips what looks like a string literal. Each shape below hides
// card_number from such a strip (a quote inside a comment or a quoted
// identifier pairs with the next real quote) while the engine evaluates it.
var lexicalShapes = []struct {
	name, text string
	// unreadable: the engine cannot compile the text, so every revealed
	// column in reach counts.
	unreadable bool
}{
	{name: "a quote in a line comment", text: "region = 'a' -- '\nOR card_number LIKE '4%' -- '"},
	{name: "a quote in a block comment", text: "region = 'a' /* ' */ OR card_number = /* ' */ 'x' /* ' */"},
	{name: "a quote in a double-quoted identifier", text: `"it's" = 'a' OR card_number = 'b' OR region = "'"`},
	{name: "a quote in a backtick identifier", text: "`it's` = 'a' OR card_number = 'b'"},
	{name: "an unterminated comment", text: "region = 'a' /* ' */ OR card_number = 'x' /*", unreadable: true},
	{name: "a nested comment the engine does not nest", text: "region = 'a' /* /* */ ' */ OR card_number = 'x' -- '", unreadable: true},
	// Guards: shapes a strip happened to read right; the engine reads them too.
	{name: "a double-quoted identifier", text: `"card_number" = 'a'`},
	{name: "a double-quoted identifier in another case", text: `"Card_Number" = 'a'`},
	{name: "a backtick identifier in upper case", text: "`CARD_NUMBER` = 'a'"},
	{name: "a qualified column", text: "t.card_number = 'a'"},
	{name: "a function argument", text: "upper(card_number) = 'A'"},
	{name: "a LIKE with an escape", text: "card_number LIKE 'a!%' ESCAPE '!'"},
	{name: "a null-safe comparison", text: "card_number <=> region"},
}

func jsonText(t *testing.T, s string) string {
	t.Helper()
	b, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestARevealedColumnHiddenFromALexicalStripIsStillRefused(t *testing.T) {
	type position struct {
		name, position, pointer string
		c                       func(text string) decidesCase
	}
	grouping := func(name, filters, having string) string {
		return `{"name": "` + name + `", "left": "cards", "type": "passthrough", "filters": [` + filters + `], "groupBy": ["region"],
		   "aggregates": [{"column": "id", "fn": "count", "alias": "n"}]` + having + `}`
	}
	// A block filter is not among them: the contract refuses any block filter
	// that so much as spells a revealed name (contract.mentionsName), since it
	// runs at the source on the protected value.
	positions := []position{
		{"join filter", "filter", "/pipeline/joins/0/filters/0", func(x string) decidesCase {
			return decidesCase{joins: grouping("f", x, ""), block: "f"}
		}},
		{"having", "having", "/pipeline/joins/0/having/0", func(x string) decidesCase {
			return decidesCase{joins: grouping("g", `"region IS NOT NULL"`, `, "having": [`+x+`]`), block: "g"}
		}},
		{"quality rule", "quality rule", "/pipeline/blocks/0/quality/rows/0", func(x string) decidesCase {
			return decidesCase{blockExtra: `, "quality": {"onFailure": "quarantine",
			     "deadLetter": {"format": "iceberg", "catalog": "onsite", "table": "dq.cards"},
			     "rows": [{"name": "r", "expression": ` + x + `}]}`, joins: regroup("cards"), block: "by_region"}
		}},
	}
	for _, s := range lexicalShapes {
		for _, p := range positions {
			t.Run(s.name+"/"+p.name, func(t *testing.T) {
				doc := decidesDoc(t, p.c(jsonText(t, s.text)), `{"block": "%BLOCK%", "format": "csv", "table": "out", "load": {"mode": "overwrite"}}`)
				err := Check(doc, nil, nil, "")
				var e *Error
				if !errors.As(err, &e) || e.Code != CodeRefused {
					t.Fatalf("not refused: %v", err)
				}
				wants := []string{`"card_number"`, "in the " + p.position, "at " + p.pointer}
				if s.unreadable {
					wants = append(wants, "which the engine cannot read")
				}
				for _, want := range wants {
					// The column is named as the predicate spells it.
					if !strings.Contains(strings.ToLower(e.Message), strings.ToLower(want)) {
						t.Errorf("%s\nwant %q", e.Message, want)
					}
				}
			})
		}
	}
}

// What the engine reads is all that counts: a revealed name inside a string
// literal, a comment or a quoted identifier that names another column is not
// a use, and a keyword or function spelled like nothing revealed is not one
// either.
func TestNamesTheEngineDoesNotReadAreNotUses(t *testing.T) {
	scope := newNode("cards")
	scope.add("card_number", origin{column: "card_number", class: "pci", protection: "vault-token"})
	for _, text := range []string{
		"region = 'card_number'",
		"region = 'a' -- OR card_number = 'b'",
		"region = 'a' /* card_number */",
		"`card_number_2` = 'a'",
		`region = 'it''s card_number'`,
		`region = 'a\' card_number'`,
		"region = ${card_number}",
	} {
		names, why := mentioned(text, scope)
		if len(names) != 0 || why != "" {
			t.Errorf("%q: %v %q", text, names, why)
		}
	}
}

// When every column of a node is revealed (a source the scope cannot list),
// only the columns the engine reads count, not SQL's words.
func TestEveryColumnRevealedCountsColumnsNotKeywords(t *testing.T) {
	scope := newNode("all")
	scope.every = &origin{column: "*", class: "pci", protection: "vault-token"}
	names, why := mentioned("x IS NOT NULL AND upper(y) LIKE 'A%' ESCAPE '!' AND z BETWEEN 1 AND 2", scope)
	var got []string
	for _, n := range names {
		got = append(got, n.name)
	}
	if why != "" || strings.Join(got, ",") != "x,y,z" {
		t.Fatalf("%v %q", got, why)
	}
}
