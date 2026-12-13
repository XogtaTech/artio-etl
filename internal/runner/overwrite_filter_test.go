package runner

import (
	"testing"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/guards"
)

func TestATargetsOverwriteFilterIsExpandedFromTheParameters(t *testing.T) {
	doc := &contract.Document{}
	doc.Pipeline.Targets = []contract.Target{{Block: "summary", Table: "gold.customer_txn_summary",
		Load: contract.Load{Mode: "overwrite", OverwriteFilter: "business_date = '${business_date}'"}}}
	out, err := expandDocument(doc, guards.Params{"business_date": "2026-09-02"})
	if err != nil {
		t.Fatal(err)
	}
	if got := out.Pipeline.Targets[0].Load.OverwriteFilter; got != "business_date = '2026-09-02'" {
		t.Fatalf("%q", got)
	}
	if doc.Pipeline.Targets[0].Load.OverwriteFilter != "business_date = '${business_date}'" {
		t.Fatal("the caller's document must be left as written")
	}
	if _, err := expandDocument(doc, guards.Params{}); err == nil {
		t.Fatal("a placeholder with no parameter is an error")
	}
}

// The PySpark engine takes the placeholder bare and quotes it by its declared
// type; this engine took only the quoted form. Both now give the same filter,
// so one document runs on both engines.
func TestABareOverwriteFilterPlaceholderIsQuotedByItsType(t *testing.T) {
	doc := &contract.Document{}
	doc.Pipeline.Parameters = []contract.Parameter{{Name: "business_date", Type: "date"}, {Name: "day_no", Type: "int"}}
	doc.Pipeline.Targets = []contract.Target{{Block: "summary", Table: "gold.customer_txn_summary",
		Load: contract.Load{Mode: "overwrite", OverwriteFilter: "business_date = ${business_date} AND day_no = ${day_no}"}}}
	out, err := expandDocument(doc, guards.Params{"business_date": "2026-09-02", "day_no": "3"})
	if err != nil {
		t.Fatal(err)
	}
	if got := out.Pipeline.Targets[0].Load.OverwriteFilter; got != "business_date = '2026-09-02' AND day_no = 3" {
		t.Fatalf("%q", got)
	}
}
