package sources

import (
	"testing"

	"github.com/xogtatech/artio-etl/internal/contract"
)

func TestAFilterOnAnAliasBindsTheSourceColumn(t *testing.T) {
	cols := []contract.Column{
		{Name: "CUSTOMER_ID", Type: "bigint", Keep: true, Alias: "customer_id"},
		{Name: "is_current", Type: "boolean", Keep: true},
	}
	// The planner pushes a join clause in the exposed name; the table has
	// only the source name, case and all.
	expr, err := compileFilters([]string{"customer_id IN (1, 2)", "is_current = true"}, cols)
	if err != nil {
		t.Fatal(err)
	}
	if got := expr.String(); !contains(got, "CUSTOMER_ID") || contains(got, "customer_id") {
		t.Fatalf("the expression must reference the source column: %s", got)
	}
}

func contains(s, sub string) bool {
	return len(sub) == 0 || (len(s) >= len(sub) && indexOf(s, sub) >= 0)
}

func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}
