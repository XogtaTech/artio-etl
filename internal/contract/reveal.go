package contract

import (
	"fmt"
	"regexp"
	"strings"
)

// Reveal reads a protected column back to its clear value where the block
// reads it (contract 1.12): a card number tokenised by Artio Custody
// (vault-token) or a value sealed under its subject's key by Artio Keyring
// (encrypt). The vault decides, under a grant naming the caller's workload
// identity, the purpose, the column and the class; the engine only asks, and
// a refusal fails the run.
//
// The document carries no endpoint, credential or key. Those come from the
// environment (ARTIO_VAULT_URI, ARTIO_KEYRING_URI, ARTIO_REVEAL_TOKEN_FILE),
// so a pipeline that reveals is as safe to commit as one that does not. The
// design is ADR 0004 in artio-ingest, "the reverse path".
type Reveal struct {
	// Protection is how the value was protected: vault-token or encrypt.
	// pseudonymize and mask are irreversible by design, and fpe is not served
	// yet, so none of them is accepted.
	Protection string `json:"protection"`
	// Purpose is the declared reason, checked by the vault against the grant
	// and recorded on its audit line.
	Purpose string `json:"purpose"`
	// Class is the column's data class (pci, pii, phi).
	Class string `json:"class"`
	// Column is the column as the grant names it, <dataset>.<column>. Empty
	// means the default: see Label.
	Column string `json:"column,omitempty"`
	// SubjectColumn and SubjectType belong to encrypt: the declared column
	// carrying the subject each value was sealed under, and the namespace the
	// extract used. The subject sent is SubjectType + ":" + value.
	SubjectColumn string `json:"subjectColumn,omitempty"`
	SubjectType   string `json:"subjectType,omitempty"`
}

// The protections a document may ask to reveal.
const (
	RevealVaultToken = "vault-token"
	RevealEncrypt    = "encrypt"
)

var (
	revealPurpose     = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)
	revealClass       = regexp.MustCompile(`^[a-z][a-z0-9-]{0,31}$`)
	revealSubjectType = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
)

// RevealLabel is the column name a reveal request carries: the declared
// column, or <source table>.<name> when the block's source has a table, or
// <block name>.<name> when it has none. The PySpark engine uses the same rule,
// so one grant serves a document on either engine.
func (b Block) RevealLabel(c Column) string {
	if c.Reveal != nil && c.Reveal.Column != "" {
		return c.Reveal.Column
	}
	if t := strings.TrimSpace(b.Source.Table); t != "" {
		return t + "." + c.Name
	}
	return b.Name + "." + c.Name
}

// Reveals reports whether any column of the block is revealed.
func (b Block) Reveals() bool {
	for _, c := range b.Columns {
		if c.Reveal != nil {
			return true
		}
	}
	return false
}

// HasReveal reports whether any block of the document reveals a column.
func (d *Document) HasReveal() bool {
	for _, b := range d.Pipeline.Blocks {
		if b.Reveals() {
			return true
		}
	}
	return false
}

func (b Block) validateReveal(ptr, version string) error {
	var revealed []string
	for j, c := range b.Columns {
		if c.Reveal == nil {
			continue
		}
		rptr := fmt.Sprintf("%s/columns/%d/reveal", ptr, j)
		r := c.Reveal
		if versionBefore(version, "1.12") {
			return errAt("UNDECLARED_FEATURE", rptr,
				"a column's reveal needs version 1.12; this document declares %s", version)
		}
		if b.Source.Kind == "cdc" {
			return errAt("REVEAL_INVALID", rptr,
				"a cdc block cannot reveal: a change stream would re-ask the vault for every change, unbounded")
		}
		switch r.Protection {
		case RevealVaultToken, RevealEncrypt:
		case "pseudonymize", "mask":
			return errAt("REVEAL_INVALID", rptr+"/protection",
				"%s is irreversible by design; there is no clear value to reveal", r.Protection)
		case "fpe":
			return errAt("REVEAL_INVALID", rptr+"/protection",
				"fpe is reversed by Artio Custody with the deployment's key, which is not served yet; "+
					"the engine will not hold the key itself")
		default:
			return errAt("REVEAL_INVALID", rptr+"/protection",
				"%q is not a protection; reveal takes vault-token or encrypt", r.Protection)
		}
		if !revealPurpose.MatchString(r.Purpose) {
			return errAt("REVEAL_INVALID", rptr+"/purpose",
				"a purpose is a short lower-case name (%s), not %q", revealPurpose, r.Purpose)
		}
		if !revealClass.MatchString(r.Class) {
			return errAt("REVEAL_INVALID", rptr+"/class",
				"a class is a short lower-case name such as pci or pii, not %q", r.Class)
		}
		if len(r.Column) > 256 {
			return errAt("REVEAL_INVALID", rptr+"/column", "a column label is at most 256 characters")
		}
		if !strings.EqualFold(strings.TrimSpace(c.Type), "string") {
			return errAt("REVEAL_INVALID", fmt.Sprintf("%s/columns/%d/type", ptr, j),
				"a revealed column is a string (tokens and ciphertexts are text, and so is what they reveal); %q is declared %q",
				c.Name, c.Type)
		}
		switch r.Protection {
		case RevealEncrypt:
			if r.SubjectColumn == "" {
				return errAt("REVEAL_INVALID", rptr+"/subjectColumn",
					"encrypt is opened under the subject's key; name the column carrying the subject")
			}
			if !revealSubjectType.MatchString(r.SubjectType) {
				return errAt("REVEAL_INVALID", rptr+"/subjectType",
					"encrypt needs the subject type the extract used (the contract's subject_type)")
			}
			found := false
			for _, o := range b.Columns {
				if o.Name == r.SubjectColumn {
					found = true
					if o.Reveal != nil {
						return errAt("REVEAL_INVALID", rptr+"/subjectColumn",
							"the subject column %q is itself revealed; a subject is read as stored", o.Name)
					}
				}
			}
			if !found {
				return errAt("REVEAL_INVALID", rptr+"/subjectColumn",
					"%q is not a declared column of this block", r.SubjectColumn)
			}
		case RevealVaultToken:
			if r.SubjectColumn != "" || r.SubjectType != "" {
				return errAt("REVEAL_INVALID", rptr,
					"a vault token carries no subject; subjectColumn and subjectType belong to encrypt")
			}
		}
		revealed = append(revealed, c.Name)
	}
	if len(revealed) == 0 {
		return nil
	}
	// A block filter is pushed to the source, where the column still holds
	// tokens: a predicate on the clear value would compare it with a token and
	// silently read the wrong rows. Filter on a revealed column downstream, in
	// a passthrough, where the value is clear.
	for j, f := range b.Filters {
		for _, name := range revealed {
			if mentionsName(f, name) {
				return errAt("REVEAL_INVALID", fmt.Sprintf("%s/filters/%d", ptr, j),
					"this filter names the revealed column %q, and a block filter is applied at the source, "+
						"to the protected value; filter it in a passthrough instead", name)
			}
		}
	}
	return nil
}

// mentionsName reports whether text refers to the identifier name, matched
// case-insensitively at identifier boundaries. It errs towards yes: a string
// literal containing the name also counts, which refuses a document rather
// than letting a predicate on a token through.
func mentionsName(text, name string) bool {
	re := regexp.MustCompile(`(?i)(^|[^A-Za-z0-9_])` + regexp.QuoteMeta(name) + `($|[^A-Za-z0-9_])`)
	return re.MatchString(text)
}
