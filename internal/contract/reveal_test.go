package contract

import (
	"errors"
	"strings"
	"testing"
)

const revealDoc = `{
  "version": "%VERSION%",
  "pipeline": {
    "name": "reveal_cards",
    "blocks": [{
      "name": "df_cards",
      "source": {"kind": "iceberg", "catalog": "lake", "table": "raw.card_txn"},
      %FILTERS%
      "columns": [
        {"name": "customer_id", "type": "bigint", "keep": true},
        {"name": "card_number", "type": "string", "keep": true,
         "reveal": %CARD%},
        {"name": "email", "type": "string", "keep": true,
         "reveal": %EMAIL%}
      ]
    }],
    "targets": [{"block": "df_cards", "table": "out", "load": {"mode": "overwrite"}}]
  }
}`

const (
	okCard  = `{"protection": "vault-token", "purpose": "chargeback", "class": "pci"}`
	okEmail = `{"protection": "encrypt", "purpose": "chargeback", "class": "pii", "subjectColumn": "customer_id", "subjectType": "customer"}`
)

func revealDocument(version, filters, card, email string) string {
	r := strings.NewReplacer("%VERSION%", version, "%FILTERS%", filters, "%CARD%", card, "%EMAIL%", email)
	return r.Replace(revealDoc)
}

func TestARevealDocumentParses(t *testing.T) {
	d, err := Parse([]byte(revealDocument("1.12", "", okCard, okEmail)))
	if err != nil {
		t.Fatal(err)
	}
	b := d.Pipeline.Blocks[0]
	if !d.HasReveal() || !b.Reveals() {
		t.Fatal("the document does not report its reveal")
	}
	if got := b.RevealLabel(b.Columns[1]); got != "raw.card_txn.card_number" {
		t.Errorf("default label %q", got)
	}
	b.Source.Table = ""
	if got := b.RevealLabel(b.Columns[1]); got != "df_cards.card_number" {
		t.Errorf("label without a table %q", got)
	}
	b.Columns[1].Reveal.Column = "cards.pan"
	if got := b.RevealLabel(b.Columns[1]); got != "cards.pan" {
		t.Errorf("declared label %q", got)
	}
}

func TestARevealIsRefusedWhereItCannotBeHonoured(t *testing.T) {
	cases := []struct {
		name, version, filters, card, email, want string
	}{
		{"needs 1.12", "1.11", "", okCard, okEmail, "version 1.12"},
		{"pseudonymize is one-way", "1.12", "", `{"protection": "pseudonymize", "purpose": "x", "class": "pii"}`, okEmail, "irreversible"},
		{"mask is one-way", "1.12", "", `{"protection": "mask", "purpose": "x", "class": "pii"}`, okEmail, "irreversible"},
		{"fpe is not served", "1.12", "", `{"protection": "fpe", "purpose": "x", "class": "pii"}`, okEmail, "fpe"},
		{"bad purpose", "1.12", "", `{"protection": "vault-token", "purpose": "Charge Back", "class": "pci"}`, okEmail, "purpose"},
		{"missing class", "1.12", "", `{"protection": "vault-token", "purpose": "x"}`, okEmail, "class"},
		{"token with subject", "1.12", "", `{"protection": "vault-token", "purpose": "x", "class": "pci", "subjectColumn": "customer_id"}`, okEmail, "carries no subject"},
		{"encrypt without subject", "1.12", "", okCard, `{"protection": "encrypt", "purpose": "x", "class": "pii", "subjectType": "customer"}`, "subject"},
		{"encrypt without type", "1.12", "", okCard, `{"protection": "encrypt", "purpose": "x", "class": "pii", "subjectColumn": "customer_id"}`, "subject type"},
		{"undeclared subject", "1.12", "", okCard, `{"protection": "encrypt", "purpose": "x", "class": "pii", "subjectColumn": "nobody", "subjectType": "c"}`, "not a declared column"},
		{"revealed subject", "1.12", "", okCard, `{"protection": "encrypt", "purpose": "x", "class": "pii", "subjectColumn": "card_number", "subjectType": "c"}`, "itself revealed"},
		{"block filter on a revealed column", "1.12", `"filters": ["CARD_NUMBER = '4111'"],`, okCard, okEmail, "filter"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := Parse([]byte(revealDocument(c.version, c.filters, c.card, c.email)))
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("err %v, want it to mention %q", err, c.want)
			}
		})
	}
}

func TestARevealedColumnIsAString(t *testing.T) {
	doc := strings.Replace(revealDocument("1.12", "", okCard, okEmail),
		`"card_number", "type": "string"`, `"card_number", "type": "bigint"`, 1)
	_, err := Parse([]byte(doc))
	var ce *Error
	if !errors.As(err, &ce) || ce.Code != "REVEAL_INVALID" || !strings.HasSuffix(ce.Pointer, "/type") {
		t.Fatalf("err %v", err)
	}
}

func TestABlockFilterOnAnotherColumnIsKept(t *testing.T) {
	if _, err := Parse([]byte(revealDocument("1.12", `"filters": ["customer_id > 3"],`, okCard, okEmail))); err != nil {
		t.Fatal(err)
	}
}
