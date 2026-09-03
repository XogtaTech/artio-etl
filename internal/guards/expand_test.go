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
