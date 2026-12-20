// Helpers shared by the parallel paths: worker counts, hashing and the
// partition function the spilling join uses.
//
// The partitioned join itself lives in probe.go. It used to be here, in the
// textbook shape: both sides split into P buckets by key hash, one goroutine
// per bucket building its own table and probing its own share of the left
// side into its own output frame, and a P-way merge by left-row index at the
// end to restore declaration order. That was correct, and it was the second
// slowest thing in the join after the per-cell copy: the probe side was
// partitioned for no reason the tables needed, the merge copied every output
// cell a second time, and the per-worker frames doubled the output's memory
// while it ran. The replacement partitions only the build side, probes in
// left-row order, and gathers once.
package joins

import (
	"hash/maphash"
	"runtime"
)

// parallelThreshold is the row count below which partitioning costs more than
// it saves. Splitting, spawning and merging are not free, and on the fixture
// sizes the contract tests use the serial path is faster.
const parallelThreshold = 50_000

// canParallelise reports whether a join type is handled by the partitioned path.
//
// These four are all driven by probing from the left. A right join is the same
// shape with the sides swapped and could join them; a full join additionally
// needs the unmatched right rows, which requires combining per-worker matched
// sets. Neither is done here, so they keep the serial path rather than a
// half-tested fast one.
func canParallelise(t Type) bool {
	switch t {
	case Inner, Left, Semi, Anti:
		return true
	}
	return false
}

// workerCount resolves the requested worker count.
func workerCount(requested int) int {
	if requested > 0 {
		return requested
	}
	n := runtime.GOMAXPROCS(0)
	if n < 1 {
		return 1
	}
	return n
}

var hashSeed = maphash.MakeSeed()

// bucketOf places a rendered key. The spilling join uses it too, so the two
// partitioning schemes agree by construction.
func bucketOf(key string, p int) int {
	return int(maphash.String(hashSeed, key) % uint64(p)) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
}

func stringBucket(k string) uint64 { return maphash.String(hashSeed, k) }

// intBucket mixes a packed key before it is reduced modulo the worker count.
//
// The keys this sees are usually dense integers, and taking those modulo P
// directly is uniform only by luck: an id column that advances in steps sharing
// a factor with P piles every row into a few buckets, which turns a parallel
// join into a serial one with extra bookkeeping. This is splitmix64's
// finalizer, which avalanches cheaply enough to sit in the loop.
func intBucket(k int64) uint64 {
	x := uint64(k) + 0x9e3779b97f4a7c15 // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}
