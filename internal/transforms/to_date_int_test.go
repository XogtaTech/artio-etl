package transforms

import (
	"fmt"
	"math/rand" // nosemgrep: go.lang.security.audit.crypto.math_random.math-random-used -- test code
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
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

// Random integers through the column kernel and through the per-cell path:
// valid dates, bad months and days, 7- and 9-digit values, negatives, zero and
// nulls must give the same values and the same errors, for every function and
// pattern the kernel takes.
func TestParseKernelOverIntegersEquivalentToRowPath(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	gen := func() int64 {
		switch rng.Intn(9) {
		case 0:
			return int64(1900+rng.Intn(300))*10000 + int64(1+rng.Intn(12))*100 + int64(1+rng.Intn(28))
		case 1:
			return int64(1900+rng.Intn(300))*10000 + int64(rng.Intn(15))*100 + int64(rng.Intn(35))
		case 2:
			return int64(rng.Intn(10_000_000))
		case 3:
			return 100_000_000 + int64(rng.Intn(900_000_000))
		case 4:
			return -int64(rng.Intn(99991231))
		case 5:
			return 0
		case 6:
			return rng.Int63()
		case 7:
			return 20240229
		default:
			return int64(rng.Intn(100_000_000))
		}
	}
	field := frame.Field{Name: "d", Kind: frame.KindInt}
	for _, pat := range []string{"yyyyMMdd", "yyyyMMddHHmmss", "yyyy-MM-dd", "yyyyMM"} {
		for _, fn := range []string{"to_date", "try_to_date", "to_timestamp", "try_to_timestamp"} {
			for round := 0; round < 4; round++ {
				f := frame.New([]frame.Field{field})
				for i := 0; i < 300; i++ {
					if rng.Intn(15) == 0 {
						_ = f.Append([]frame.Value{frame.NullOf(frame.KindInt)})
						continue
					}
					v := gen()
					if round%2 == 0 { // a clean batch, so the kernel completes
						v = int64(2000+rng.Intn(50))*10000 + int64(1+rng.Intn(12))*100 + int64(1+rng.Intn(28))
					}
					_ = f.Append([]frame.Value{frame.Int(v)})
				}
				compareCols(t, fmt.Sprintf("%s %s r%d", fn, pat, round), fn, lit1(pat), f, field)
				sf := frame.New([]frame.Field{{Name: "d", Kind: frame.KindString}})
				for i := 0; i < f.Col(0).Len(); i++ {
					if v := f.Col(0).At(i); v.Null {
						_ = sf.Append([]frame.Value{frame.NullOf(frame.KindString)})
					} else {
						_ = sf.Append([]frame.Value{frame.Str(fmt.Sprint(v.I))})
					}
				}
				compareCols(t, fmt.Sprintf("%s %s string r%d", fn, pat, round), fn, lit1(pat), sf)
			}
		}
	}
}
