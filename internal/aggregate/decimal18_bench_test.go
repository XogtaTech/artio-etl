package aggregate

import (
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// sum, avg, min and max over a decimal(18,2) column, grouped and not: the
// narrow-decimal aggregate path, measured before and after wide decimals.
func BenchmarkDecimal18Aggregate(b *testing.B) {
	const n = 1 << 18
	f := frame.NewSized([]frame.Field{
		{Name: "g", Kind: frame.KindInt},
		frame.DecimalField("amount", 18, 2),
	}, n)
	for i := 0; i < n; i++ {
		f.Col(0).Append(frame.Int(int64(i % 64)))
		f.Col(1).Append(frame.Decimal(int64((i*7919)%1_000_000), 2))
	}
	specs := []Spec{
		{Column: "amount", Fn: "sum", Alias: "s"},
		{Column: "amount", Fn: "avg", Alias: "a"},
		{Column: "amount", Fn: "min", Alias: "lo"},
		{Column: "amount", Fn: "max", Alias: "hi"},
	}
	for _, by := range [][]string{nil, {"g"}} {
		name := "global"
		if by != nil {
			name = "grouped"
		}
		b.Run(name, func(b *testing.B) {
			b.SetBytes(n)
			for i := 0; i < b.N; i++ {
				if _, err := Apply(f, by, specs); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
