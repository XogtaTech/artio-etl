package transforms

import (
	"encoding/json"
	"fmt"
	"sync"
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
)

func TestRegisteringANameTwicePanics(t *testing.T) {
	before := registry["upper"]
	defer func() {
		if recover() == nil {
			t.Fatal("a second registration of upper was accepted")
		}
		if registry["upper"].group != before.group || registry["upper"].kind != before.kind {
			t.Fatal("the failed registration replaced the original entry")
		}
	}()
	register("upper", "other", frame.KindInt, false, func(o frame.Value, _ []resolved) (frame.Value, error) { return o, nil })
}

func TestPatternCacheIsBounded(t *testing.T) {
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < patternCacheMax; i++ {
				p := fmt.Sprintf("^w%d-%d$", w, i)
				re, err := compilePattern(p)
				if err != nil || !re.MatchString(fmt.Sprintf("w%d-%d", w, i)) {
					t.Errorf("compilePattern(%q) = %v, %v", p, re, err)
					return
				}
				traitsOf(re, p)
			}
		}(w)
	}
	wg.Wait()
	if n := patternCache.len(); n > patternCacheMax {
		t.Fatalf("pattern cache holds %d entries, cap is %d", n, patternCacheMax)
	}
	if n := patternTraitCache.len(); n > patternCacheMax {
		t.Fatalf("pattern trait cache holds %d entries, cap is %d", n, patternCacheMax)
	}
	// An evicted pattern still compiles, and a cached one is reused.
	a, _ := compilePattern("^again$")
	b, _ := compilePattern("^again$")
	if a != b {
		t.Fatal("a just-cached pattern was compiled again")
	}
}

func TestAsIntIsExactAbove2To53(t *testing.T) {
	const big = int64(1)<<53 + 1 // 9007199254740993: float64 reads it as ...992
	const max = int64(9223372036854775807)
	lit := func(v any) resolved { return literalResolved(v) }
	col := func(v frame.Value) resolved { return resolved{val: v} }
	cases := []struct {
		name string
		r    resolved
		want int
		ok   bool
	}{
		{"int literal", lit(int(big)), int(big), true},
		{"int64 literal", lit(big), int(big), true},
		{"int64 max", lit(max), int(max), true},
		{"int32 literal", lit(int32(-7)), -7, true},
		{"uint64 literal", lit(uint64(big)), int(big), true},
		{"uint64 too big", lit(uint64(1) << 63), 0, false},
		{"json number", lit(json.Number("9007199254740993")), int(big), true},
		{"string literal", lit("9007199254740993"), int(big), true},
		{"negative string", lit("-9007199254740993"), -int(big), true},
		{"int value literal", lit(frame.Int(big)), int(big), true},
		{"int column", col(frame.Int(big)), int(big), true},
		{"string column", col(frame.Str("9007199254740993")), int(big), true},
		{"decimal column scale 0", col(frame.Value{Kind: frame.KindDecimal, I: big}), int(big), true},
		{"decimal column scale 2", col(frame.Value{Kind: frame.KindDecimal, I: big*100 + 99, Scale: 2}), int(big), true},
		{"negative decimal truncates", col(frame.Value{Kind: frame.KindDecimal, I: -250, Scale: 2}), -2, true},
		{"decimal negative scale", col(frame.Value{Kind: frame.KindDecimal, I: 12, Scale: -3}), 12000, true},
		{"float truncates as before", lit(2.9), 2, true},
		{"negative float truncates", lit(-2.9), -2, true},
		{"float string truncates as before", lit("2.5"), 2, true},
		{"float out of range", lit(1e19), 0, false},
		{"null column", col(frame.NullOf(frame.KindInt)), 0, false},
		{"not a number", lit("abc"), 0, false},
	}
	for _, c := range cases {
		got, ok := c.r.asInt()
		if got != c.want || ok != c.ok {
			t.Errorf("%s: asInt() = %d, %v; want %d, %v", c.name, got, ok, c.want, c.ok)
		}
	}
}
