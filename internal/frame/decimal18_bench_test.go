package frame

import "testing"

// Appending and reading back a decimal(18,2) column, and keying it for a
// join: the storage path every narrow decimal takes.
func BenchmarkDecimal18Column(b *testing.B) {
	const n = 1 << 16
	b.Run("append_at", func(b *testing.B) {
		b.SetBytes(n)
		for i := 0; i < b.N; i++ {
			c := NewColumnFor(DecimalField("d", 18, 2), n)
			for j := 0; j < n; j++ {
				c.Append(Decimal(int64(j)*7919, 2))
			}
			var s int64
			for j := 0; j < n; j++ {
				s += c.At(j).I
			}
			_ = s
		}
	})
	b.Run("key", func(b *testing.B) {
		c := NewColumnFor(DecimalField("d", 18, 2), n)
		for j := 0; j < n; j++ {
			c.Append(Decimal(int64(j)*7919, 2))
		}
		b.SetBytes(n)
		for i := 0; i < b.N; i++ {
			for j := 0; j < n; j++ {
				_, _ = c.At(j).Key()
			}
		}
	})
}
