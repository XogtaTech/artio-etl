package transforms

import (
	"testing"

	"github.com/xogtatech/snook-etl/internal/frame"
)

// A mainframe PIC 9(8) date is an integer. Spark reads it with a pattern after
// casting it to string, so to_date(20260315, 'yyyyMMdd') is a date; without a
// pattern the number is not a date and is still refused.
func TestToDateReadsAnIntegerWithAPatternAsItsDigits(t *testing.T) {
	got := apply(t, "to_date", frame.Int(20260315), lit("yyyyMMdd"))
	if got.Null || got.Kind != frame.KindDate || got.T.UTC().Format("2006-01-02") != "2026-03-15" {
		t.Fatalf("to_date(20260315, 'yyyyMMdd') = %v", got)
	}
	if _, err := Apply(Call{Fn: "to_date"}, frame.Int(20260315), nil, map[string]int{}); err == nil {
		t.Fatal("to_date of an integer with no pattern should still raise")
	}
	if _, err := Apply(Call{Fn: "to_date", Args: []Arg{lit("yyyyMMdd")}}, frame.Int(20261345), nil, map[string]int{}); err == nil {
		t.Fatal("to_date of an integer that is not a date should raise")
	}
}
