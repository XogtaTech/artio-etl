package runner

import (
	"testing"

	"github.com/xogtatech/snook-etl/internal/contract"
	"github.com/xogtatech/snook-etl/internal/guards"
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
