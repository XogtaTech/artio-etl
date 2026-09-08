package sources

import "testing"

// The table a document names reaches a FROM clause. Columns have always gone
// through quoteIdent; the table went in raw. A name that could close the
// identifier is refused rather than interpolated.
func TestTableNamesThatCouldCloseTheClauseAreRefused(t *testing.T) {
	for _, bad := range []string{
		`customers; DROP TABLE audit`,
		`customers" UNION SELECT 1 --`,
		"customers`",
		"customers WHERE 1=1",
		"(SELECT 1)",
		"",
		"schema..table",
	} {
		if _, err := safeTable(bad); err == nil {
			t.Errorf("safeTable(%q) was accepted", bad)
		}
	}
	for _, ok := range []string{"customers", "retail.customers", "RAW.Customer_Profile"} {
		if got, err := safeTable(ok); err != nil || got != ok {
			t.Errorf("safeTable(%q) = %q, %v", ok, got, err)
		}
	}
}
