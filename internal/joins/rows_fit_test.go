package joins

import (
	"math"
	"strings"
	"testing"
)

// The hash tables and the probe's index pairs hold row positions as int32, so
// a side past MaxInt32 rows is refused before a position can wrap.
func TestRowsFitRefusesASidePastInt32(t *testing.T) {
	if err := rowsFit(math.MaxInt32, "right"); err != nil {
		t.Fatalf("rowsFit(MaxInt32) = %v, want nil", err)
	}
	err := rowsFit(math.MaxInt32+1, "left")
	if err == nil || !strings.Contains(err.Error(), "JOIN_FAILED") || !strings.Contains(err.Error(), "left side") {
		t.Fatalf("rowsFit(MaxInt32+1) = %v, want a JOIN_FAILED refusal naming the left side", err)
	}
}
