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

// The column path and the per-cell function agree on integers, including
// the ones that are not dates (to_date raises, try_to_date answers null) and
// the nulls.
func TestToDateKernelAgreesWithTheCellFunctionOnIntegers(t *testing.T) {
	build := func(vals []int64) *frame.Frame {
		f := frame.New([]frame.Field{{Name: "d", Kind: frame.KindInt}})
		for i, v := range vals {
			if i == 3 {
				_ = f.Append([]frame.Value{frame.NullOf(frame.KindInt)})
				continue
			}
			_ = f.Append([]frame.Value{frame.Int(v)})
		}
		return f
	}
	field := frame.Field{Name: "d", Kind: frame.KindInt}
	good := build([]int64{20260315, 20240229, 19000101, 0, 99991231, 20260315})
	bad := build([]int64{20260315, 20230229, 20261345, 0, 5, 20240229, 7})
	compareCols(t, "to_date int fallback", "to_date", lit1("yyyyMMdd"), good, field)
	compareCols(t, "try_to_date int fallback", "try_to_date", lit1("yyyyMMdd"), good, field)
	compareCols(t, "try_to_date int, invalid fallback", "try_to_date", lit1("yyyyMMdd"), bad, field)
	compareCols(t, "to_date int, invalid fallback", "to_date", lit1("yyyyMMdd"), bad, field)
}
