package window

import (
	"math/rand" // nosemgrep: go.lang.security.audit.crypto.math_random.math-random-used -- test code
	"slices"
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// partitionFrame is n rows of (int key, int order) with duplicate keys and
// order values and a few nulls in both.
func partitionFrame(n, keys int, seed int64) *frame.Frame {
	r := rand.New(rand.NewSource(seed))
	f := frame.NewSized([]frame.Field{
		{Name: "k", Kind: frame.KindInt},
		{Name: "o", Kind: frame.KindInt},
	}, n)
	kc, oc := f.Col(0), f.Col(1)
	ks := make([]int64, n)
	os := make([]int64, n)
	for i := range ks {
		ks[i] = int64((uint64(i) * 2654435761) % uint64(keys))
		os[i] = int64(r.Intn(n/2 + 1))
	}
	kc.AppendFixed(ks, func(i int) bool { return i%9973 == 7 })
	oc.AppendFixed(os, func(i int) bool { return i%7919 == 3 })
	return f
}

func TestPartitionFastMatchesGeneric(t *testing.T) {
	for _, n := range []int{0, 1, 100, 40000, 300000} {
		f := partitionFrame(n, max(n/20, 1), int64(n))
		for _, desc := range []bool{false, true} {
			order := []windowOrderCol{{idx: 1, desc: desc}}
			for _, w := range []int{1, 7} {
				fastPartition = true
				a := buildPlan(f, []int{0}, order, w)
				fastPartition = false
				b := buildPlan(f, []int{0}, order, w)
				fastPartition = true
				if !slices.Equal(a.perm, b.perm) || !slices.Equal(a.starts, b.starts) || !slices.Equal(a.peer, b.peer) {
					t.Fatalf("n=%d desc=%v workers=%d: fast plan differs from generic", n, desc, w)
				}
			}
		}
	}
}

func BenchmarkWindowPlan(b *testing.B) {
	f := partitionFrame(5_000_000, 250_000, 1)
	order := []windowOrderCol{{idx: 1}}
	w := windowWorkers()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		buildPlan(f, []int{0}, order, w)
	}
}
