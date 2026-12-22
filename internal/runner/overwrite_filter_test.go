package runner

import (
	"testing"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/guards"
	"github.com/xogtatech/artio-etl/internal/predicate"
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

// A parameter cannot widen an overwrite: a value that closes the string it
// sits in, or escapes the closing quote with a backslash, used to turn
// `business_date = '${business_date}'` into a filter that matched every row,
// and the overwrite then deleted every other day of the customer's table.
func TestAParameterCannotWidenAnOverwrite(t *testing.T) {
	for _, c := range []struct{ filter, typ, value string }{
		{"business_date = '${business_date}'", "string", "x' OR TRUE OR business_date = '"},
		{"business_date = '${business_date}'", "string", `x\' OR TRUE --`},
		{"business_date = ${business_date}", "string", `\' OR TRUE --`},
		{"business_date = ${business_date}", "date", "2026-12-01' OR business_date IS NOT NULL OR business_date = '"},
		{"business_date = ${business_date}", "", "'2026-12-01' OR TRUE"},
	} {
		doc := &contract.Document{}
		doc.Pipeline.Parameters = []contract.Parameter{{Name: "business_date", Type: c.typ}}
		doc.Pipeline.Targets = []contract.Target{{Block: "summary", Table: "gold.customer_txn_summary",
			Load: contract.Load{Mode: "overwrite", OverwriteFilter: c.filter}}}
		out, err := expandDocument(doc, guards.Params{"business_date": c.value})
		if err != nil {
			continue // refused before anything is written
		}
		filter := out.Pipeline.Targets[0].Load.OverwriteFilter
		e, err := predicate.Compile(filter)
		if err != nil {
			continue // unreadable: the overwrite never runs
		}
		other := []frame.Value{frame.Str("1999-01-01")}
		if ok, err := e.Eval(other, map[string]int{"business_date": 0}); err != nil || ok {
			t.Errorf("%q with %q gave %q, which overwrites another day", c.filter, c.value, filter)
		}
	}
}
