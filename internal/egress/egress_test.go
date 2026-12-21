package egress

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	secrets "github.com/xogtatech/artio-ingest/artio-secrets"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/sources"
)

type conformance struct {
	Connections []struct {
		Name      string               `json:"name"`
		Kind      string               `json:"kind"`
		Entry     *contract.Connection `json:"entry"`
		RunEgress string               `json:"runEgress"`
		Clear     string               `json:"clear"`
	} `json:"connections"`
	Catalogs []struct {
		Name      string              `json:"name"`
		Entry     *sources.CatalogDef `json:"entry"`
		RunEgress string              `json:"runEgress"`
		Clear     string              `json:"clear"`
	} `json:"catalogs"`
}

func loadConformance(t *testing.T) conformance {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "testdata", "egress", "conformance.json"))
	if err != nil {
		t.Fatal(err)
	}
	// @ABS@ is an absolute directory on this host, written with forward
	// slashes so it needs no JSON escaping (a drive path on Windows).
	raw = []byte(strings.ReplaceAll(string(raw), "@ABS@", strings.TrimSuffix(filepath.ToSlash(t.TempDir()), "/")))
	var c conformance
	if err := json.Unmarshal(raw, &c); err != nil {
		t.Fatal(err)
	}
	if len(c.Connections) == 0 || len(c.Catalogs) == 0 {
		t.Fatal("no cases")
	}
	return c
}

// The case list artio-run runs too: the same entries get the same answer.
func TestConnectionsConformance(t *testing.T) {
	for _, c := range loadConformance(t).Connections {
		t.Run(c.Name, func(t *testing.T) {
			conns := &contract.Connections{Connections: map[string]contract.Connection{}}
			if c.Entry != nil {
				conns.Connections["dest"] = *c.Entry
			}
			d := &contract.Deliver{Connection: "dest", Kind: c.Kind}
			policy, source, err := ForConnection(conns, d, c.RunEgress)
			got := "refused"
			if err == nil && policy == Permitted {
				got = "allowed"
			}
			if got != c.Clear {
				t.Fatalf("clear values %s, want %s (policy %q from %q, err %v)", got, c.Clear, policy, source, err)
			}
			if err != nil {
				var e *Error
				if !errors.As(err, &e) || e.Code != CodeInvalid {
					t.Fatalf("err %v is not %s", err, CodeInvalid)
				}
			}
		})
	}
}

// The case list the PySpark engine runs too, for lake tables.
func TestCatalogsConformance(t *testing.T) {
	for _, c := range loadConformance(t).Catalogs {
		t.Run(c.Name, func(t *testing.T) {
			cats := sources.Catalogs{}
			if c.Entry != nil {
				cats["lake"] = *c.Entry
			}
			policy, source, err := ForCatalog(cats, "lake", c.RunEgress)
			got := "refused"
			if err == nil && policy == Permitted {
				got = "allowed"
			}
			if got != c.Clear {
				t.Fatalf("clear values %s, want %s (policy %q from %q, err %v)", got, c.Clear, policy, source, err)
			}
		})
	}
}

// A url resolved from a reference is never read as the destination's base:
// what is on premises is what the file states.
func TestAResolvedURLIsNotTheBase(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "c.json")
	t.Setenv("OUT_URL_FILE", filepath.Join(dir, "u"))
	if err := os.WriteFile(filepath.Join(dir, "u"), []byte("file:///srv/out"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(`{"connections":{"out":{"driver":"file","urlRef":"env:OUT_URL"}}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	conns, err := contract.LoadConnections(path)
	if err != nil {
		t.Fatal(err)
	}
	d := &contract.Deliver{Connection: "out", Kind: "file"}
	before, _, _ := ForConnection(conns, d, "")
	if err := conns.Resolve(context.Background(), secrets.FromEnv()); err != nil {
		t.Fatal(err)
	}
	if conns.Connections["out"].URL != "file:///srv/out" {
		t.Fatalf("url %q", conns.Connections["out"].URL)
	}
	after, _, _ := ForConnection(conns, d, "")
	if before != Protected || after != Protected || conns.Connections["out"].LiteralURL() != "" {
		t.Fatalf("before %s, after %s", before, after)
	}
}

func parse(t *testing.T, body string) *contract.Document {
	t.Helper()
	doc, err := contract.Parse([]byte(body))
	if err != nil {
		t.Fatal(err)
	}
	return doc
}

const trackDoc = `{
  "version": "1.13",
  "pipeline": {
    "name": "track",
    "blocks": [
      {"name": "cards", "source": {"kind": "iceberg", "catalog": "lake", "table": "raw.cards"},
       "columns": [
         {"name": "id", "type": "bigint", "keep": true},
         {"name": "region", "type": "string", "keep": true},
         {"name": "card_number", "type": "string", "keep": true,
          "reveal": {"protection": "vault-token", "purpose": "chargeback", "class": "pci"}},
         {"name": "card_number", "type": "string", "keep": true, "alias": "card_upper",
          "transform": {"fn": "upper"}},
         {"name": "region", "type": "string", "keep": true, "alias": "tagged",
          "transform": {"fn": "concat", "args": [{"kind": "column", "value": "card_number"}]}},
         {"name": "id", "type": "bigint", "keep": true, "alias": "rank",
          "transform": {"fn": "row_number", "window": {"orderBy": [{"column": "card_number"}]}}}
       ]},
      {"name": "accounts", "source": {"kind": "iceberg", "catalog": "lake", "table": "raw.accounts"},
       "columns": [{"name": "id", "type": "bigint", "keep": true}, {"name": "owner", "type": "string", "keep": true}]}
    ],
    "joins": [
      {"name": "joined", "left": "accounts", "right": "cards", "type": "inner", "using": ["id"],
       "aliases": [{"column": "card_number", "as": "pan"}]},
      {"name": "kept", "left": "accounts", "right": "cards", "type": "semi", "using": ["id"]},
      {"name": "grouped", "left": "cards", "type": "passthrough", "filters": ["id > 0"], "groupBy": ["region"],
       "aggregates": [{"column": "card_number", "fn": "count"}, {"column": "id", "fn": "sum"}]},
      {"name": "by_card", "left": "cards", "type": "passthrough", "filters": ["id > 0"], "groupBy": ["card_number"],
       "aggregates": [{"column": "id", "fn": "count"}]}
    ],
    "targets": [{"block": "accounts", "format": "csv", "table": "a", "load": {"mode": "overwrite"}}]
  }
}`

func names(cols []Column) string {
	var out []string
	for _, c := range cols {
		out = append(out, c.Name)
	}
	return strings.Join(out, ",")
}

// Revealed columns are followed through transforms, joins, aliases and
// groupings to the nodes a target reads.
func TestRevealedColumnsAreFollowedThroughThePlan(t *testing.T) {
	nodes := Revealed(parse(t, trackDoc))
	for node, want := range map[string]string{
		// card_upper reads the revealed source column; tagged takes it as an
		// argument; a rank ordered by it carries no value of it.
		"cards":    "card_number,card_upper,tagged",
		"accounts": "",
		// Both sides pass through; the alias keeps both names.
		"joined": "card_number,card_upper,tagged,pan",
		// A semi join's output is its left side.
		"kept": "",
		// count(card_number) is a column computed from it: counted.
		"grouped": "count_card_number",
		"by_card": "card_number",
	} {
		if got := names(nodes.Columns(node)); got != want {
			t.Errorf("%s: %q, want %q", node, got, want)
		}
	}
	for _, c := range nodes.Columns("cards") {
		if c.Name == "tagged" && c.String() != `"tagged" (pci, revealed from vault-token, computed from "card_number")` {
			t.Errorf("%s", c)
		}
	}
}

// A USING key revealed on the right leaves the join with the left side's
// value, which equals it: the key counts as revealed.
func TestARevealedUsingKeyOnTheRightIsRevealed(t *testing.T) {
	doc := parse(t, `{"version": "1.13", "pipeline": {"name": "k",
	  "blocks": [
	    {"name": "l", "source": {"kind": "iceberg", "catalog": "lake", "table": "a"},
	     "columns": [{"name": "pan", "type": "string", "keep": true}, {"name": "n", "type": "bigint", "keep": true}]},
	    {"name": "r", "source": {"kind": "iceberg", "catalog": "lake", "table": "b"},
	     "columns": [{"name": "pan", "type": "string", "keep": true,
	       "reveal": {"protection": "vault-token", "purpose": "p", "class": "pci"}}]}],
	  "joins": [{"name": "j", "left": "l", "right": "r", "type": "left", "using": ["pan"]}],
	  "targets": [{"block": "l", "format": "csv", "table": "a", "load": {"mode": "overwrite"}}]}}`)
	if got := names(Revealed(doc).Columns("j")); got != "pan" {
		t.Fatalf("%q", got)
	}
}

const targetsDoc = `{
  "version": "1.13",
  "pipeline": {
    "name": "dest",
    "blocks": [
      {"name": "cards", "source": {"kind": "iceberg", "catalog": "lake", "table": "raw.cards"},
       "columns": [
         {"name": "id", "type": "bigint", "keep": true},
         {"name": "card_number", "type": "string", "keep": true,
          "reveal": {"protection": "vault-token", "purpose": "chargeback", "class": "pci"}}]},
      {"name": "plain", "source": {"kind": "iceberg", "catalog": "lake", "table": "raw.cards"},
       "columns": [{"name": "id", "type": "bigint", "keep": true}]}
    ],
    "joins": [{"name": "counts", "left": "cards", "type": "passthrough", "filters": ["id > 0"], "groupBy": ["id"],
               "aggregates": [{"column": "id", "fn": "count"}]}],
    "targets": [%TARGETS%]
  }
}`

func targets(t *testing.T, ts ...string) *contract.Document {
	t.Helper()
	return parse(t, strings.Replace(targetsDoc, "%TARGETS%", strings.Join(ts, ","), 1))
}

// A target that receives no revealed column is not held to the rule, even in
// a document that reveals.
func TestOnlyTargetsReceivingRevealedColumnsAreChecked(t *testing.T) {
	doc := targets(t,
		`{"block": "plain", "format": "csv", "table": "plain_out", "load": {"mode": "overwrite"}}`,
		`{"block": "counts", "format": "iceberg", "catalog": "lake", "table": "gold.counts", "load": {"mode": "overwrite"}}`)
	if err := Check(doc, nil, nil, ""); err != nil {
		t.Fatal(err)
	}
}

// A lake table, landed or in a catalog, and a dead letter receive revealed
// columns only from a catalog stated permitted.
func TestLakeTablesAreProtectedUnlessTheirCatalogIsPermitted(t *testing.T) {
	cats := sources.Catalogs{
		"lake":   {Kind: "hadoop", Warehouse: "/srv/lake"},
		"onsite": {Kind: "hadoop", Warehouse: "/srv/onsite", Egress: "permitted"},
	}
	for _, c := range []struct {
		name, target, want string
	}{
		{"landed", `{"block": "cards", "format": "csv", "table": "out", "load": {"mode": "overwrite"}}`,
			`/pipeline/targets/0: egress in reverse: landed table out under --warehouse is protected`},
		{"iceberg, unstated", `{"block": "cards", "format": "iceberg", "catalog": "lake", "table": "gold.cards", "load": {"mode": "overwrite"}}`,
			`/pipeline/targets/0: egress in reverse: iceberg table gold.cards in catalog lake is protected (from the default, as catalogs entry "lake" does not state it is on premises)`},
		{"iceberg, unknown", `{"block": "cards", "format": "iceberg", "catalog": "nowhere", "table": "gold.cards", "load": {"mode": "overwrite"}}`,
			`catalog "nowhere" is not in the catalogs file`},
		{"iceberg, permitted", `{"block": "cards", "format": "iceberg", "catalog": "onsite", "table": "gold.cards", "load": {"mode": "overwrite"}}`, ""},
		{"dead letter in the lake", `{"block": "cards", "format": "iceberg", "catalog": "onsite", "table": "gold.cards", "load": {"mode": "overwrite"},
		  "quality": {"deadLetter": {"format": "iceberg", "catalog": "lake", "table": "dq.cards"}, "columns": [{"column": "id", "kind": "notNull"}]}}`,
			`/pipeline/targets/0/quality/deadLetter: egress in reverse: dead letter table dq.cards in catalog lake is protected`},
		{"landed dead letter", `{"block": "cards", "format": "iceberg", "catalog": "onsite", "table": "gold.cards", "load": {"mode": "overwrite"},
		  "quality": {"deadLetter": {"table": "dq.cards"}, "columns": [{"column": "id", "kind": "notNull"}]}}`,
			`dead letter table dq.cards under --warehouse is protected`},
	} {
		t.Run(c.name, func(t *testing.T) {
			err := Check(targets(t, c.target), nil, cats, "")
			if c.want == "" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			var e *Error
			if !errors.As(err, &e) || e.Code != CodeRefused {
				t.Fatalf("err %v", err)
			}
			if got := e.Pointer + ": " + e.Message; !strings.Contains(got, c.want) || !strings.Contains(got, `"card_number" (pci, revealed from vault-token)`) {
				t.Fatalf("%s\nwant %s", got, c.want)
			}
		})
	}
	// --egress protected tightens the permitted catalog.
	doc := targets(t, `{"block": "cards", "format": "iceberg", "catalog": "onsite", "table": "gold.cards", "load": {"mode": "overwrite"}}`)
	if err := Check(doc, nil, cats, "protected"); err == nil || !strings.Contains(err.Error(), "(from the run's --egress)") {
		t.Fatalf("err %v", err)
	}
	if err := Check(doc, nil, cats, "loose"); err == nil || err.(*Error).Code != CodeInvalid {
		t.Fatalf("err %v", err)
	}
	bad := sources.Catalogs{"onsite": {Kind: "hadoop", Egress: "yes"}}
	if err := Check(doc, nil, bad, ""); err == nil || err.(*Error).Code != CodeInvalid || err.(*Error).Pointer != "/pipeline/targets/0" {
		t.Fatalf("err %v", err)
	}
}

// A block's quality gate dead-letters its own rows, revealed columns and all.
func TestABlockDeadLetterIsADestination(t *testing.T) {
	doc := parse(t, `{"version": "1.13", "pipeline": {"name": "g",
	  "blocks": [{"name": "cards", "source": {"kind": "iceberg", "catalog": "lake", "table": "raw.cards"},
	    "columns": [{"name": "card_number", "type": "string", "keep": true,
	      "reveal": {"protection": "vault-token", "purpose": "p", "class": "pci"}}],
	    "quality": {"deadLetter": {"table": "dq.cards"}, "columns": [{"column": "card_number", "kind": "notNull"}]}}],
	  "targets": [{"block": "cards", "deliver": {"connection": "out", "kind": "file", "path": "c.csv", "format": "csv", "mode": "create"}}]}}`)
	conns := &contract.Connections{Connections: map[string]contract.Connection{"out": {Driver: "file", BasePath: "/srv/out"}}}
	err := Check(doc, conns, nil, "")
	var e *Error
	if !errors.As(err, &e) || e.Pointer != "/pipeline/blocks/0/quality/deadLetter" {
		t.Fatalf("err %v", err)
	}
}

// Without a connections file, no entry can state a delivery permitted.
func TestADeliveryWithoutItsEntryIsProtected(t *testing.T) {
	doc := targets(t, `{"block": "cards", "deliver": {"connection": "out", "kind": "file", "path": "c.csv", "format": "csv", "mode": "create"}}`)
	err := Check(doc, nil, nil, "")
	if err == nil || !strings.Contains(err.Error(), `file c.csv on connection out is protected (from the default, as connection "out" is not in the connections file)`) {
		t.Fatalf("err %v", err)
	}
}

// A document that reveals nothing is not checked at all, whatever the run's
// egress says.
func TestADocumentThatRevealsNothingIsNotChecked(t *testing.T) {
	doc := parse(t, strings.Replace(strings.Replace(targetsDoc, `,
          "reveal": {"protection": "vault-token", "purpose": "chargeback", "class": "pci"}`, "", 1),
		"%TARGETS%", `{"block": "cards", "format": "csv", "table": "out", "load": {"mode": "overwrite"}}`, 1))
	if doc.HasReveal() {
		t.Fatal("fixture still reveals")
	}
	if err := Check(doc, nil, nil, "anything"); err != nil {
		t.Fatal(err)
	}
}

// A generator over a revealed column reveals every column it generates;
// inline's columns are named after struct fields the document does not
// declare, so every column of the block counts.
func TestAGeneratorOverARevealedColumnRevealsWhatItGenerates(t *testing.T) {
	block := func(g *contract.Generator) *contract.Document {
		return &contract.Document{Pipeline: contract.Pipeline{Blocks: []contract.Block{{
			Name: "b",
			Columns: []contract.Column{
				{Name: "id", Type: "bigint", Keep: true},
				{Name: "pan", Type: "string", Keep: true, Reveal: &contract.Reveal{Protection: "vault-token", Class: "pci"}},
				{Name: "pan", Type: "array<string>", Keep: true, Alias: "parts", Transform: &contract.Transform{Fn: "split"}},
			},
			Generator: g,
		}}}}
	}
	if got := names(Revealed(block(&contract.Generator{Fn: "posexplode", Column: "parts", As: []string{"i", "part"}})).Columns("b")); got != "pan,parts,i,part" {
		t.Fatalf("%q", got)
	}
	if got := names(Revealed(block(&contract.Generator{Fn: "explode", Column: "parts"})).Columns("b")); got != "pan,parts,col,key,value" {
		t.Fatalf("%q", got)
	}
	cols := Revealed(block(&contract.Generator{Fn: "inline", Column: "parts"})).Columns("b")
	if len(cols) != 1 || !cols[0].Every || cols[0].String() != `every column of "b" (pci, revealed from vault-token in "pan", expanded by a generator whose columns cannot be named)` {
		t.Fatalf("%+v", cols)
	}
	// A generator over a plain column reveals nothing new.
	if got := names(Revealed(block(&contract.Generator{Fn: "inline", Column: "id"})).Columns("b")); got != "pan,parts" {
		t.Fatalf("%q", got)
	}
}

// A network share is never a local directory, on any OS: whichever way its
// separators lean, and in Windows' long-path and device forms.
func TestANetworkShareIsNotALocalDirectory(t *testing.T) {
	for _, p := range []string{
		`\\server\share`, `\\server\share\out`, `//server/share`, `//server/share/out`,
		`\\?\UNC\server\share\out`, `//?/UNC/server/share`, `\\.\UNC\server\share`,
		`\/server/share`, `/\server\share`,
	} {
		if LocalDir(p) {
			t.Errorf("%q is taken for a local directory", p)
		}
		conns := &contract.Connections{Connections: map[string]contract.Connection{
			"share": {Driver: "file", BasePath: p},
		}}
		policy, why, err := ForConnection(conns, &contract.Deliver{Connection: "share", Kind: "file"}, "")
		if err != nil || policy != Protected || !strings.Contains(why, "is not a local directory") {
			t.Errorf("basePath %q: %s (%s, %v)", p, policy, why, err)
		}
	}
	// A file url naming a share is one too.
	conns, err := contract.ParseConnections([]byte(`{"connections":{"share":{"driver":"file","url":"file:////server/share/out"}}}`))
	if err != nil {
		t.Fatal(err)
	}
	if policy, why, _ := ForConnection(conns, &contract.Deliver{Connection: "share", Kind: "file"}, ""); policy != Protected {
		t.Errorf("file:////server/share/out: %s (%s)", policy, why)
	}
	local := "/srv/out"
	if runtime.GOOS == "windows" {
		local = `C:\srv\out`
	}
	if !LocalDir(local) {
		t.Errorf("%q is not taken for a local directory", local)
	}
}
