package predicate

import (
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// The narrow-decimal path (p <= 18) through filters: comparison against a
// literal, and the four arithmetic operators. Kept so a change to decimal
// arithmetic can be measured before and after (docs/design/decimal38.md).
func decimalBenchFrame(n int) (*frame.Frame, map[string]int) {
	f := frame.NewSized([]frame.Field{
		frame.DecimalField("d", 18, 2),
		frame.DecimalField("d2", 18, 2),
	}, n)
	for i := 0; i < n; i++ {
		f.Col(0).Append(frame.Decimal(int64((i*7919)%10_000_000-5_000_000), 2))
		f.Col(1).Append(frame.Decimal(int64(i%997+1), 2))
	}
	return f, map[string]int{"d": 0, "d2": 1}
}

func BenchmarkDecimal18Filter(b *testing.B) {
	f, idx := decimalBenchFrame(1 << 16)
	for _, s := range []string{"d > 1000.50", "d + d2 > 100", "d - d2 < 0", "d * d2 > 50", "d / d2 > 10", "d % d2 = 0"} {
		e, err := Compile(s)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(s, func(b *testing.B) {
			b.SetBytes(int64(f.NumRows()))
			for i := 0; i < b.N; i++ {
				if _, err := SelectRows(f, []*Expr{e}, idx); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
