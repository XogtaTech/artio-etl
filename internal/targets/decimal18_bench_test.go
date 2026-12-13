package targets

import (
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// Writing a decimal(18,2) column to Parquet: the narrow encoding path.
func BenchmarkDecimal18WriteParquet(b *testing.B) {
	const n = 1 << 16
	f := frame.NewSized([]frame.Field{frame.DecimalField("amount", 18, 2), frame.DecimalField("rate", 9, 4)}, n)
	for i := 0; i < n; i++ {
		f.Col(0).Append(frame.Decimal(int64(i)*7919-100_000_000, 2))
		f.Col(1).Append(frame.Decimal(int64(i%100_000), 4))
	}
	b.SetBytes(n * 16)
	for i := 0; i < b.N; i++ {
		w, err := Open(f.Fields, "t.bench", "overwrite", Options{Warehouse: b.TempDir(), Format: "parquet"})
		if err != nil {
			b.Fatal(err)
		}
		for j := 0; j < 4; j++ {
			if err := w.Write(f); err != nil {
				b.Fatal(err)
			}
		}
		if _, err := w.Close(); err != nil {
			b.Fatal(err)
		}
	}
}
