package guards

import (
	"strings"
	"testing"
)

func TestExpandSubstitutesDeclaredParameters(t *testing.T) {
	got, err := Expand("UPDATED_TS >= '${since}' AND region = '${region}'", Params{"since": "2026-09-02", "region": "EU"})
	if err != nil || got != "UPDATED_TS >= '2026-09-02' AND region = 'EU'" {
		t.Fatalf("got %q, %v", got, err)
	}
}

func TestExpandRefusesMissingParameters(t *testing.T) {
	_, err := Expand("UPDATED_TS >= '${since}'", Params{})
	if err == nil || !strings.Contains(err.Error(), "MISSING_PARAMETER") || !strings.Contains(err.Error(), "since") {
		t.Fatalf("err = %v", err)
	}
}

func TestExpandLeavesPlainTextAlone(t *testing.T) {
	got, err := Expand("amount > 100", nil)
	if err != nil || got != "amount > 100" {
		t.Fatalf("got %q, %v", got, err)
	}
}

// The PySpark engine renders a bare placeholder as a typed literal and refuses
// one inside quotes; this engine took only the quoted form. Both spellings now
// give the same predicate here, so one document runs on both engines.
func TestExpandFilterAcceptsBothQuotingStyles(t *testing.T) {
	params := Params{"business_date": "2026-12-01", "region": "O'Hare", "day_no": "7", "ts": "2026-12-01 10:00:00", "flag": "true"}
	types := map[string]string{"business_date": "date", "region": "string", "day_no": "int", "ts": "timestamp", "flag": "boolean"}
	for in, want := range map[string]string{
		"business_date = ${business_date}":                  "business_date = '2026-12-01'",
		"business_date = '${business_date}'":                "business_date = '2026-12-01'",
		"region = ${region} AND day_no = ${day_no}":         "region = 'O''Hare' AND day_no = 7",
		"ts >= ${ts} AND flag = ${flag}":                    "ts >= '2026-12-01 10:00:00' AND flag = true",
		"note = 'it''s ${day_no}' AND d = ${business_date}": "note = 'it''s 7' AND d = '2026-12-01'",
		"undeclared = ${other}":                             "undeclared = x",
	} {
		got, err := ExpandFilter(in, merge(params, Params{"other": "x"}), types)
		if err != nil || got != want {
			t.Errorf("ExpandFilter(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
	if _, err := ExpandFilter("d = ${missing}", params, types); err == nil || !strings.Contains(err.Error(), "MISSING_PARAMETER") {
		t.Fatalf("err = %v", err)
	}
}

func merge(a, b Params) Params {
	out := Params{}
	for k, v := range a {
		out[k] = v
	}
	for k, v := range b {
		out[k] = v
	}

	return out
}
