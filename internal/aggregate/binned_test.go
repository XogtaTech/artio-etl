package aggregate

import (
	"math"
	"math/big"
	"math/rand" // nosemgrep: go.lang.security.audit.crypto.math_random.math-random-used -- test code
	"testing"
)

// exactSum is the sum of xs as a real number, rounded once to a double.
func exactSum(xs []float64) float64 {
	acc := new(big.Float).SetPrec(4096)
	for _, x := range xs {
		acc.Add(acc, new(big.Float).SetPrec(4096).SetFloat64(x))
	}
	f, _ := acc.Float64()
	return f
}

func binnedSum(xs []float64) float64 {
	var b binned
	for _, x := range xs {
		b.add(x)
	}
	return b.float()
}

// ulps is the distance between two doubles in units in the last place.
func ulps(a, b float64) float64 {
	if a == b {
		return 0
	}
	return math.Abs(a-b) / (math.Abs(math.Nextafter(a, math.Inf(1))) - math.Abs(a))
}

// The sum of the same values in any order, cut into any partial sums, holds
// the same bits, and those bits are the exact sum to within a few ulps.
func TestBinnedSumIsOrderFreeAndNearlyExact(t *testing.T) {
	r := rand.New(rand.NewSource(7))
	gens := map[string]func() float64{
		"prices": func() float64 { return float64(r.Intn(1_000_000)) / 100 },
		"signed": func() float64 { return (r.Float64() - 0.5) * 1e6 },
		"wide":   func() float64 { return math.Ldexp(r.Float64()-0.5, r.Intn(200)-100) },
		"cancelling": func() float64 {
			if r.Intn(2) == 0 {
				return 1e16
			}
			return -1e16 + float64(r.Intn(3))
		},
		"tiny": func() float64 { return math.Ldexp(r.Float64(), -1000) },
	}
	for name, gen := range gens {
		for _, n := range []int{1, 2, 7, 1000, 100_000} {
			xs := make([]float64, n)
			for i := range xs {
				xs[i] = gen()
			}
			want := binnedSum(xs)
			exact := exactSum(xs)
			if d := ulps(want, exact); d > 2 && !(want == 0 && exact == 0) {
				t.Errorf("%s n=%d: binned %v, exact %v, %v ulps apart", name, n, want, exact, d)
			}
			for trial := 0; trial < 5; trial++ {
				perm := r.Perm(n)
				ys := make([]float64, n)
				for i, p := range perm {
					ys[i] = xs[p]
				}
				if got := binnedSum(ys); math.Float64bits(got) != math.Float64bits(want) {
					t.Fatalf("%s n=%d: permuted sum %v, want %v", name, n, got, want)
				}
				// cut into partial sums and merge them in a random order
				parts := 1 + r.Intn(8)
				partial := make([]binned, parts)
				for i, y := range ys {
					partial[r.Intn(parts)%parts].add(y)
					_ = i
				}
				var merged binned
				for _, p := range r.Perm(parts) {
					merged.merge(&partial[p])
				}
				if got := merged.float(); math.Float64bits(got) != math.Float64bits(want) {
					t.Fatalf("%s n=%d: merged sum %v, want %v", name, n, got, want)
				}
			}
		}
	}
}

// Nothing, zeros, infinities and NaNs answer as a plain sum does.
func TestBinnedSumEdges(t *testing.T) {
	cases := []struct {
		name string
		xs   []float64
		want float64
	}{
		{"empty", nil, 0},
		{"zeros", []float64{0, 0}, 0},
		{"negative zero alone", []float64{math.Copysign(0, -1)}, 0},
		{"one", []float64{2.5}, 2.5},
		{"inf", []float64{1, math.Inf(1), 2}, math.Inf(1)},
		{"opposite infinities", []float64{math.Inf(1), math.Inf(-1)}, math.NaN()},
		{"nan", []float64{1, math.NaN()}, math.NaN()},
		// The accumulator resolves 2^-120 of the largest magnitude it has
		// seen: below that, and below the smallest bin, a value is dropped.
		{"largest", []float64{math.MaxFloat64, -math.MaxFloat64, 1}, 0},
		{"smallest", []float64{math.SmallestNonzeroFloat64, math.SmallestNonzeroFloat64}, 0},
		{"wide but within range", []float64{1e30, -1e30, 1}, 1},
	}
	for _, c := range cases {
		got := binnedSum(c.xs)
		if math.IsNaN(c.want) {
			if !math.IsNaN(got) {
				t.Errorf("%s: %v, want NaN", c.name, got)
			}
			continue
		}
		if got != c.want {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
	// a plain sum of a million 0.1s drifts; the binned sum does not
	xs := make([]float64, 1_000_000)
	for i := range xs {
		xs[i] = 0.1
	}
	if got, exact := binnedSum(xs), exactSum(xs); got != exact {
		t.Errorf("a million tenths: %v, exact %v", got, exact)
	}
}
