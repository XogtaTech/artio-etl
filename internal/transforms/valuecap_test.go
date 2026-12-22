package transforms

import (
	"runtime"
	"strings"
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// The functions that make a value bigger than their input — repeat, space,
// array_repeat, lpad, rpad — take their count from the data as easily as from
// the document. One row carrying a large count used to allocate whatever it
// asked for: array_repeat with a million was 126 MiB for one cell, and a few
// such rows take the process down. Every value one call produces for one row
// is held to a ceiling, and going over it is an error naming the function and
// the ceiling, not an allocation.
func TestGrowingFunctionsAreHeldToTheValueCeiling(t *testing.T) {
	idx := map[string]int{"n": 0}
	big := frame.Int(50_000_000)
	for _, c := range []struct {
		fn    string
		owner frame.Value
		args  []Arg
	}{
		{"repeat", frame.Str("abcdefgh"), []Arg{col("n")}},
		{"space", big, nil},
		{"array_repeat", frame.Str("x"), []Arg{col("n")}},
		{"lpad", frame.Str("x"), []Arg{col("n"), lit("ab")}},
		{"rpad", frame.Str("x"), []Arg{col("n")}},
	} {
		var before runtime.MemStats
		runtime.ReadMemStats(&before)
		_, err := Apply(Call{Fn: c.fn, Args: c.args}, c.owner, []frame.Value{big}, idx)
		var after runtime.MemStats
		runtime.ReadMemStats(&after)
		if err == nil || !strings.Contains(err.Error(), "VALUE_TOO_LARGE") || !strings.Contains(err.Error(), c.fn) {
			t.Errorf("%s with a data-driven count of 50,000,000: err = %v, want VALUE_TOO_LARGE naming it", c.fn, err)
		}
		if grew := after.TotalAlloc - before.TotalAlloc; grew > 32<<20 {
			t.Errorf("%s allocated %d MiB before refusing", c.fn, grew>>20)
		}
	}
}

// Under the ceiling nothing changes, and the ceiling is the operator's to set.
func TestTheValueCeilingIsConfigurable(t *testing.T) {
	if got := MaxValueBytes(); got != DefaultMaxValueBytes {
		t.Fatalf("default ceiling %d, want %d", got, DefaultMaxValueBytes)
	}
	idx := map[string]int{"n": 0}
	if v, err := Apply(Call{Fn: "repeat", Args: []Arg{col("n")}}, frame.Str("ab"), []frame.Value{frame.Int(1000)}, idx); err != nil || len(v.String()) != 2000 {
		t.Fatalf("repeat under the ceiling: %d bytes, %v", len(v.String()), err)
	}
	defer SetMaxValueBytes(DefaultMaxValueBytes)
	SetMaxValueBytes(1000)
	if _, err := Apply(Call{Fn: "repeat", Args: []Arg{col("n")}}, frame.Str("ab"), []frame.Value{frame.Int(1000)}, idx); err == nil {
		t.Fatal("2000 bytes passed a 1000-byte ceiling")
	}
	if _, err := Apply(Call{Fn: "array_repeat", Args: []Arg{col("n")}}, frame.Str("ab"), []frame.Value{frame.Int(1000)}, idx); err == nil {
		t.Fatal("a 1000-element array passed a 1000-byte ceiling")
	}
	// The column kernels hand an over-ceiling cell to the same check.
	in := frame.New([]frame.Field{{Name: "s", Kind: frame.KindString}})
	for i := 0; i < 4; i++ {
		_ = in.Append([]frame.Value{frame.Str(strings.Repeat("z", 100))})
	}
	if _, err := EvalColumn(Call{Fn: "repeat", Args: []Arg{lit(100)}}, in.Col(0), in, map[string]int{"s": 0}, frame.Field{Name: "r", Kind: frame.KindString}); err == nil {
		t.Fatal("the repeat kernel passed 10,000 bytes under a 1000-byte ceiling")
	}
}
