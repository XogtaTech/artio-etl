package egress

import (
	"errors"
	"strings"
	"testing"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/sources"
)

// The blocks every case below starts from: cards reveals card_number (and
// card, an alias of a second revealed read), accounts reveals nothing.
const decidesBlocks = `
      {"name": "cards", "source": {"kind": "iceberg", "catalog": "lake", "table": "raw.cards"},
       "columns": [
         {"name": "id", "type": "bigint", "keep": true},
         {"name": "region", "type": "string", "keep": true},
         {"name": "card_number", "type": "string", "keep": true,
          "reveal": {"protection": "vault-token", "purpose": "chargeback", "class": "pci"}},
         {"name": "holder", "type": "string", "keep": true, "alias": "card",
          "reveal": {"protection": "vault-token", "purpose": "chargeback", "class": "pii"}},
         {"name": "card_number", "type": "string", "keep": true, "alias": "card_lower",
          "transform": {"fn": "lower"}}%EXTRA%
       ]%BLOCKEXTRA%},
      {"name": "accounts", "source": {"kind": "iceberg", "catalog": "lake", "table": "raw.accounts"},
       "columns": [{"name": "id", "type": "bigint", "keep": true}, {"name": "region", "type": "string", "keep": true},
                   {"name": "card_number", "type": "string", "keep": true}]}`

type decidesCase struct {
	name string
	// extra columns of cards, extra fields of cards, joins, the block the
	// target reads, and the position and column the refusal must name.
	extra, blockExtra, joins, block string
	column, position, pointer       string
}

func decidesDoc(t *testing.T, c decidesCase, target string) *contract.Document {
	t.Helper()
	blocks := strings.NewReplacer("%EXTRA%", c.extra, "%BLOCKEXTRA%", c.blockExtra).Replace(decidesBlocks)
	body := `{"version": "1.13", "pipeline": {"name": "oracle", "blocks": [` + blocks + `],
	  "joins": [` + c.joins + `],
	  "targets": [` + strings.ReplaceAll(target, "%BLOCK%", c.block) + `]}}`
	return parse(t, body)
}

// One grouping that drops every revealed column: what it delivers carries no
// clear value, so only a decision can leak one.
const byRegion = `{"name": "by_region", "left": "%IN%", "type": "passthrough", "filters": ["region IS NOT NULL"], "groupBy": ["region"],
   "aggregates": [{"column": "region", "fn": "count", "alias": "n"}]}`

func regroup(in string) string { return strings.ReplaceAll(byRegion, "%IN%", in) }

var decidesCases = []decidesCase{
	{name: "filter", joins: `{"name": "f", "left": "cards", "type": "passthrough", "filters": ["card_number LIKE '4111%'"],
	   "groupBy": ["region"], "aggregates": [{"column": "id", "fn": "count", "alias": "n"}]}`,
		block: "f", column: "card_number", position: "filter", pointer: "/pipeline/joins/0/filters/0"},
	{name: "filter on an alias", joins: `{"name": "f", "left": "cards", "type": "passthrough", "filters": ["card = 'Ada'"],
	   "groupBy": ["region"], "aggregates": [{"column": "id", "fn": "count", "alias": "n"}]}`,
		block: "f", column: "card", position: "filter", pointer: "/pipeline/joins/0/filters/0"},
	{name: "filter on a computed column", joins: `{"name": "f", "left": "cards", "type": "passthrough", "filters": ["card_lower = '4111'"],
	   "groupBy": ["region"], "aggregates": [{"column": "id", "fn": "count", "alias": "n"}]}`,
		block: "f", column: "card_lower", position: "filter", pointer: "/pipeline/joins/0/filters/0"},
	{name: "having", joins: `{"name": "g", "left": "cards", "type": "passthrough", "filters": ["region IS NOT NULL"], "groupBy": ["region"],
	   "aggregates": [{"column": "card_number", "fn": "max", "alias": "top"}, {"column": "id", "fn": "count", "alias": "n"}],
	   "having": ["top > '5'"]}, ` + regroup("g"),
		block: "by_region", column: "top", position: "having", pointer: "/pipeline/joins/0/having/0"},
	{name: "group by", joins: `{"name": "g", "left": "cards", "type": "passthrough", "filters": ["region IS NOT NULL"], "groupBy": ["card_number"],
	   "aggregates": [{"column": "id", "fn": "count", "alias": "n"}]},
	  {"name": "sizes", "left": "g", "type": "passthrough", "filters": ["n >= 0"], "groupBy": ["n"], "aggregates": [{"column": "n", "fn": "count", "alias": "groups"}]}`,
		block: "sizes", column: "card_number", position: "group by", pointer: "/pipeline/joins/0/groupBy/0"},
	{name: "distinct", joins: `{"name": "g", "left": "cards", "type": "passthrough", "filters": ["region IS NOT NULL"], "groupBy": ["region"],
	   "aggregates": [{"column": "card_number", "fn": "count", "alias": "distinct_cards", "distinct": true}]}, ` + regroup("g"),
		block: "by_region", column: "card_number", position: "distinct", pointer: "/pipeline/joins/0/aggregates/0"},
	{name: "semi join key", joins: `{"name": "k", "left": "accounts", "right": "cards", "type": "semi", "using": ["card_number"]}`,
		block: "k", column: "card_number", position: "join key", pointer: "/pipeline/joins/0/using/0"},
	{name: "anti join key", joins: `{"name": "k", "left": "accounts", "right": "cards", "type": "anti", "using": ["card_number"]}`,
		block: "k", column: "card_number", position: "join key", pointer: "/pipeline/joins/0/using/0"},
	{name: "inner join key", joins: `{"name": "k", "left": "accounts", "right": "cards", "type": "inner", "using": ["card_number"]}, ` + regroup("k"),
		block: "by_region", column: "card_number", position: "join key", pointer: "/pipeline/joins/0/using/0"},
	{name: "window order", extra: `,
         {"name": "id", "type": "bigint", "keep": true, "alias": "rank",
          "transform": {"fn": "row_number", "window": {"orderBy": [{"column": "card_number"}]}}}`,
		joins: regroup("cards"), block: "by_region", column: "card_number", position: "window orderBy", pointer: "/pipeline/blocks/0/columns/5/transform/window/orderBy/0"},
	{name: "window partition", extra: `,
         {"name": "id", "type": "bigint", "keep": true, "alias": "per_card",
          "transform": {"fn": "count", "window": {"partitionBy": ["card"]}}}`,
		joins: regroup("cards"), block: "by_region", column: "card", position: "window partitionBy", pointer: "/pipeline/blocks/0/columns/5/transform/window/partitionBy/0"},
	{name: "generator", extra: `,
         {"name": "card_number", "type": "array<string>", "keep": true, "alias": "parts", "transform": {"fn": "split"}}`,
		blockExtra: `, "generator": {"fn": "explode", "column": "parts", "as": ["part"], "dropInput": true}`,
		joins:      regroup("cards"),
		block:      "by_region", column: "parts", position: "generator", pointer: "/pipeline/blocks/0/generator/column"},
	{name: "quality gate", blockExtra: `, "quality": {"onFailure": "quarantine",
	     "deadLetter": {"format": "iceberg", "catalog": "onsite", "table": "dq.cards"},
	     "rows": [{"name": "visa", "expression": "card_number LIKE '4%'"}]}`,
		joins: regroup("cards"), block: "by_region", column: "card_number", position: "quality rule", pointer: "/pipeline/blocks/0/quality/rows/0"},
	{name: "a filter downstream of a decision", joins: `{"name": "k", "left": "accounts", "right": "cards", "type": "semi", "using": ["card_number"]},
	  {"name": "later", "left": "k", "type": "passthrough", "filters": ["id > 0"]}`,
		block: "later", column: "card_number", position: "join key", pointer: "/pipeline/joins/0/using/0"},
	{name: "a guard counting a decided node", joins: `{"name": "k", "left": "accounts", "right": "cards", "type": "semi", "using": ["card_number"]}`,
		block: "accounts", column: "card_number", position: "when guard", pointer: "/pipeline/targets/0/when"},
}

// B-02: a revealed column that decides which rows a protected destination
// receives, how many, or in what order is an oracle on the clear value even
// when the destination receives no revealed column. It is refused, naming the
// column and the position; a permitted destination is unaffected.
func TestARevealedColumnThatDecidesRowsIsRefusedForAProtectedDestination(t *testing.T) {
	cats := sources.Catalogs{
		"lake":   {Kind: "hadoop", Warehouse: "/srv/lake"},
		"onsite": {Kind: "hadoop", Warehouse: "/srv/onsite", Egress: "permitted"},
	}
	conns := &contract.Connections{Connections: map[string]contract.Connection{
		"db": {Driver: "postgres", Egress: "protected"},
	}}
	when := ""
	for _, c := range decidesCases {
		t.Run(c.name, func(t *testing.T) {
			if c.name == "a guard counting a decided node" {
				when = `, "when": {"kind": "rowCount", "dataframe": "k", "operator": "greaterThan", "value": 0}`
			} else {
				when = ""
			}
			for _, protected := range []string{
				`{"block": "%BLOCK%", "format": "iceberg", "catalog": "lake", "table": "gold.out", "load": {"mode": "overwrite"}` + when + `}`,
				`{"block": "%BLOCK%", "format": "csv", "table": "out", "load": {"mode": "overwrite"}` + when + `}`,
				`{"block": "%BLOCK%", "deliver": {"connection": "db", "kind": "database", "table": "out", "mode": "append"}` + when + `}`,
			} {
				doc := decidesDoc(t, c, protected)
				// The destination receives no revealed column: the column
				// rule alone does not refuse it.
				if cols := Revealed(doc).Columns(c.block); len(cols) != 0 {
					t.Fatalf("fixture delivers revealed columns %s", names(cols))
				}
				err := Check(doc, conns, cats, "")
				var e *Error
				if !errors.As(err, &e) || e.Code != CodeRefused {
					t.Fatalf("not refused: %v", err)
				}
				if e.Pointer != "/pipeline/targets/0" {
					t.Errorf("pointer %q", e.Pointer)
				}
				for _, want := range []string{"is protected", `"` + c.column + `"`, "in the " + c.position, "at " + c.pointer} {
					if !strings.Contains(e.Message, want) {
						t.Errorf("%s\nwant %q", e.Message, want)
					}
				}
			}
			permitted := decidesDoc(t, c, `{"block": "%BLOCK%", "format": "iceberg", "catalog": "onsite", "table": "gold.out", "load": {"mode": "overwrite"}`+when+`}`)
			if err := Check(permitted, conns, cats, ""); err != nil {
				t.Fatalf("permitted destination refused: %v", err)
			}
			decisions, err := Decide(permitted, conns, cats, "")
			if err != nil || len(decisions) == 0 || len(decisions[0].DecidedBy) == 0 {
				t.Fatalf("decision does not record the use: %+v %v", decisions, err)
			}
		})
	}
}

// Filters, keys and orderings on columns that are not revealed decide
// nothing about a clear value.
func TestPlainColumnsInDecidingPositionsAreNotRefused(t *testing.T) {
	c := decidesCase{joins: `{"name": "k", "left": "accounts", "right": "cards", "type": "semi", "using": ["id"], "filters": ["region = 'card_number'"]},
	  {"name": "g", "left": "k", "type": "passthrough", "filters": ["region IS NOT NULL"], "groupBy": ["region"], "aggregates": [{"column": "id", "fn": "count", "distinct": true, "alias": "n"}],
	   "having": ["n > 1"]}`, extra: `,
         {"name": "id", "type": "bigint", "keep": true, "alias": "rank",
          "transform": {"fn": "row_number", "window": {"partitionBy": ["region"], "orderBy": [{"column": "id"}]}}}`,
		block: "g"}
	doc := decidesDoc(t, c, `{"block": "%BLOCK%", "format": "csv", "table": "out", "load": {"mode": "overwrite"}}`)
	if err := Check(doc, nil, nil, ""); err != nil {
		t.Fatal(err)
	}
}
