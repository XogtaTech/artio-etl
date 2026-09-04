package runner

import (
	"testing"

	"github.com/xogtatech/snook-etl/internal/contract"
	"github.com/xogtatech/snook-etl/internal/guards"
)

func TestEffectiveDateIsAlwaysAParameter(t *testing.T) {
	def := "2020-01-01"
	eu := "eu"
	declared := []contract.Parameter{{Name: "effective_date", Default: &def}, {Name: "region", Default: &eu}}
	// Nobody said: the built-in outranks the document's default.
	p := withDefaults(declared, guards.Params{BuiltinEffectiveDate: "2026-09-08"}, nil)
	if p["effective_date"] != "2026-09-08" || p["region"] != "eu" {
		t.Fatalf("%v", p)
	}
	// Supplied at launch: wins over both.
	p = withDefaults(declared, guards.Params{BuiltinEffectiveDate: "2026-09-08"}, guards.Params{"effective_date": "2026-09-07"})
	if p["effective_date"] != "2026-09-07" {
		t.Fatalf("%v", p)
	}
	// A pipeline that never declared it can still name it.
	x, err := guards.Expand("txn_date = date '${effective_date}'", p)
	if err != nil || x != "txn_date = date '2026-09-07'" {
		t.Fatalf("%q %v", x, err)
	}
	if d, err := NormalizeDate("20260908"); err != nil || d != "2026-09-08" {
		t.Fatalf("%q %v", d, err)
	}
	if _, err := NormalizeDate("next tuesday"); err == nil {
		t.Fatal("a non-date must be refused")
	}
}

func TestJoinFiltersAndHavingAreExpanded(t *testing.T) {
	doc := &contract.Document{}
	doc.Pipeline.Joins = []contract.Join{{Name: "j", Filters: []string{"d = '${effective_date}'"}, Having: []string{"n > ${min}"}}}
	out, err := expandDocument(doc, guards.Params{"effective_date": "2026-09-08", "min": "3"})
	if err != nil {
		t.Fatal(err)
	}
	if out.Pipeline.Joins[0].Filters[0] != "d = '2026-09-08'" || out.Pipeline.Joins[0].Having[0] != "n > 3" {
		t.Fatalf("%+v", out.Pipeline.Joins[0])
	}
	if doc.Pipeline.Joins[0].Filters[0] != "d = '${effective_date}'" {
		t.Fatal("the caller's document must be left as written")
	}
	if _, err := expandDocument(doc, guards.Params{"effective_date": "2026-09-08"}); err == nil {
		t.Fatal("a placeholder with no parameter is an error")
	}
}
