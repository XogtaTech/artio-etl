package sources

import (
	"strings"
	"testing"

	"github.com/xogtatech/artio-etl/internal/contract"
)

// A column name this engine will not interpolate is an error.
//
// It used to be `/* rejected */ NULL`, which is valid SQL: the read succeeded,
// that column came back null for every row, and a document with a mistyped or
// exotic name produced a run that looked like it had worked. The table name
// beside it in the same FROM clause already errored; the columns did not.
func TestAnUnusableColumnNameIsAnErrorNotANullColumn(t *testing.T) {
	for _, name := range []string{
		`amount"`,
		"amount'",
		"amount;",
		"count(*)",
		"amount`",
		"two words",
		"",
	} {
		if _, err := quoteIdent(name); err == nil {
			t.Errorf("quoteIdent(%q) was accepted", name)
		}
	}
}

func TestAnOrdinaryColumnNamePassesThrough(t *testing.T) {
	for _, name := range []string{"amount", "amount_cents", "AMOUNT", "a1", "_x"} {
		got, err := quoteIdent(name)
		if err != nil || got != name {
			t.Errorf("quoteIdent(%q) = %q, %v", name, got, err)
		}
	}
}

// And the error reaches the caller rather than becoming a column of nulls in
// the generated SELECT.
func TestABadColumnNameStopsTheQueryBeingBuilt(t *testing.T) {
	_, _, err := buildQueryWithFilters(
		contract.Source{Kind: "jdbc", Connection: "pg", Mode: "table", Table: "sales.orders"},
		[]contract.Column{{Name: "order_id", Keep: true}, {Name: "count(*)", Keep: true}},
		contract.Connection{}, nil, "postgres", 0,
	)
	if err == nil {
		t.Fatal("a query naming an unusable column must not be built")
	}
	if !strings.Contains(err.Error(), "UNSUPPORTED_SOURCE") {
		t.Errorf("error = %v", err)
	}
	if strings.Contains(err.Error(), "NULL") {
		t.Errorf("the old substitution is still in play: %v", err)
	}
}
