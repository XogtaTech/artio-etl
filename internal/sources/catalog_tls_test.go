package sources

import (
	"strings"
	"testing"
)

// rest.tls.skip-verify is the customer's choice for its own catalog: true is
// allowed and listed, absent or false verifies, anything else is refused.
func TestRESTSkipVerify(t *testing.T) {
	cats := Catalogs{
		"plain":  {Kind: "rest"},
		"off":    {Kind: "rest", Properties: map[string]string{RESTSkipVerify: "False"}},
		"skip":   {Kind: "rest", Properties: map[string]string{RESTSkipVerify: "TRUE"}},
		"typo":   {Kind: "rest", Properties: map[string]string{RESTSkipVerify: "ture"}},
		"number": {Kind: "rest", Properties: map[string]string{RESTSkipVerify: "1"}},
	}
	got, err := cats.Unverified([]string{"plain", "off", "skip", "skip", "missing"})
	if err != nil || len(got) != 1 || got[0].Catalog != "skip" || got[0].TLS != "unverified" || !strings.Contains(got[0].Note, "not verified") {
		t.Fatalf("%+v %v", got, err)
	}
	for _, n := range []string{"typo", "number"} {
		if _, err := cats.Unverified([]string{n}); err == nil || !strings.Contains(err.Error(), "UNSUPPORTED_CATALOG") ||
			!strings.Contains(err.Error(), `"`+cats[n].Properties[RESTSkipVerify]+`"`) {
			t.Errorf("%s: %v", n, err)
		}
		if err := cats[n].Validate(n); err == nil {
			t.Errorf("%s: Validate accepted it", n)
		}
	}
	if err := cats["skip"].Validate("skip"); err != nil {
		t.Fatal(err)
	}
}
