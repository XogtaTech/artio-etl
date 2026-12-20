package aggregate

import (
	"hash/maphash"
	"math/bits"
	"runtime"
	"sync"
	"sync/atomic"
)

// A distinct count has no order to keep, which firstSeenFixed's has: it can
// be answered by dealing the values out by hash into buckets small enough to
// dedupe in cache, and adding the buckets' counts. A group of half a million
// values in one open-addressing table is a cache miss a value; the same values
// in thirty-odd buckets of sixteen thousand are not, and the buckets are
// independent, so a large group is also spread over the cores that are idle
// while the last groups finish.

const (
	// bigRun is the run length from which a count is bucketed.
	bigRun = 1 << 16
	// bucketRows is about how many values a bucket holds.
	bucketRows = 1 << 14
	// parallelRun is the run length from which the buckets run on several
	// goroutines.
	parallelRun = 1 << 18
)

func bucketCount(n int) (nb int, shift uint) {
	nb = 1
	for nb*bucketRows < n {
		nb <<= 1
	}
	return nb, uint(64 - bits.Len(uint(nb-1)))
}

// runBuckets calls fn(b) for every bucket, on several goroutines for a large
// run.
func runBuckets(nb, n int, fn func(b int)) {
	workers := 1
	if n >= parallelRun {
		workers = min(runtime.GOMAXPROCS(0), nb)
	}
	var next atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				b := int(next.Add(1) - 1)
				if b >= nb {
					return
				}
				fn(b)
			}
		}()
	}
	wg.Wait()
}

// countDistinctFixed is the number of distinct values of vals (whose NaNs are
// one value when float).
func countDistinctFixed(vals []int64, float bool) int {
	nb, shift := bucketCount(len(vals))
	starts := make([]int32, nb+1)
	for _, x := range vals {
		starts[(mix(keyBits(float, x))>>shift)+1]++
	}
	for b := 0; b < nb; b++ {
		starts[b+1] += starts[b]
	}
	pos := append([]int32(nil), starts[:nb]...)
	buf := make([]int64, len(vals))
	for _, x := range vals {
		x = keyBits(float, x)
		b := mix(x) >> shift
		buf[pos[b]] = x
		pos[b]++
	}
	counts := make([]int64, nb)
	var pool sync.Pool
	runBuckets(nb, len(vals), func(b int) {
		set, _ := pool.Get().(*fixedSet)
		if set == nil {
			set = &fixedSet{}
		}
		run := buf[starts[b]:starts[b+1]]
		set.begin(len(run))
		var c int64
		for _, x := range run {
			if set.add(x) {
				c++
			}
		}
		counts[b] = c
		pool.Put(set)
	})
	var total int
	for _, c := range counts {
		total += int(c)
	}
	return total
}

// countDistinctText is countDistinctFixed for strings.
func countDistinctText(vals []string) int {
	nb, shift := bucketCount(len(vals))
	hs := make([]uint64, len(vals))
	starts := make([]int32, nb+1)
	for i, x := range vals {
		h := mix(int64(maphash.String(dictSeed, x))) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
		hs[i] = h
		starts[(h>>shift)+1]++
	}
	for b := 0; b < nb; b++ {
		starts[b+1] += starts[b]
	}
	pos := append([]int32(nil), starts[:nb]...)
	buf := make([]string, len(vals))
	for i, x := range vals {
		b := hs[i] >> shift
		buf[pos[b]] = x
		pos[b]++
	}
	counts := make([]int64, nb)
	var pool sync.Pool
	runBuckets(nb, len(vals), func(b int) {
		set, _ := pool.Get().(*textSet)
		if set == nil {
			set = &textSet{}
		}
		run := buf[starts[b]:starts[b+1]]
		set.begin(len(run))
		var c int64
		for _, x := range run {
			if set.add(x) {
				c++
			}
		}
		counts[b] = c
		pool.Put(set)
	})
	var total int
	for _, c := range counts {
		total += int(c)
	}
	return total
}
