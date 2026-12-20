package transforms

import (
	"math"
	"math/rand" // nosemgrep: go.lang.security.audit.crypto.math_random.math-random-used -- test code
	"testing"

	"github.com/xogtatech/artio-etl/internal/decimal"
)

// The fast rounding is held to the exact one over values chosen to break it:
// ties at every scale, carries through nines, tiny and huge magnitudes,
// negative numbers, and random doubles.
func TestRoundFloatFastMatchesExact(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	vals := []float64{0, math.Copysign(0, -1), 0.5, 1.5, 2.5, -0.5, -1.5, -2.5, 2.675, 1.005, 0.045, 0.995, 9.995, 99.5, 999.9995,
		-0.001, -0.0049, 1e-7, 1.5e-10, 123456789.125, 1e15 + 0.5, 4503599627370497.5, 1e300, 5e-324, math.MaxFloat64,
		0.1 + 0.2, 1.0 / 3, 2.0 / 3, 8.345, 8.355, 1234.5678, 0.00049, 0.0005, 0.00051}
	for i := 0; i < 30000; i++ {
		switch i % 4 {
		case 0:
			vals = append(vals, rng.NormFloat64()*1000)
		case 1:
			vals = append(vals, float64(rng.Intn(2000000)-1000000)/8)
		case 2:
			vals = append(vals, float64(rng.Intn(100000))/1000+0.0005)
		default:
			vals = append(vals, math.Float64frombits(rng.Uint64()))
		}
	}
	for _, x := range vals {
		if math.IsNaN(x) || math.IsInf(x, 0) {
			continue
		}
		for _, mode := range []decimal.Rounding{decimal.HalfUp, decimal.HalfEven} {
			for scale := 0; scale <= 17; scale++ {
				got, ok := roundFloatFast(x, scale, mode)
				if !ok {
					continue
				}
				want := roundFloatExact(x, scale, mode)
				if math.Float64bits(got) != math.Float64bits(want) {
					t.Fatalf("round(%v, %d, mode %v): fast %v (%x), exact %v (%x)", x, scale, mode, got, math.Float64bits(got), want, math.Float64bits(want))
				}
			}
		}
	}
}
