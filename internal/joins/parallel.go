// A partitioned parallel hash join.
//
// The serial join in joins.go builds one hash table and probes it from one
// goroutine. That is the right shape for the fixture-sized data the contract
// tests use, and the wrong shape for a benchmark: it compares one core against
// however many Spark was given, and then reports the difference as if it were a
// property of the language.
//
// The partitioning is the standard one. Both sides are split into P buckets by
// hash of the join key, and because a row can only match a row with an equal
// key — and equal keys hash equally — bucket w of the left side can only match
// bucket w of the right. Each worker therefore owns a disjoint problem and needs
// no shared state or locking.
//
// Two details matter for correctness.
//
// Null keys hash nowhere: a null never matches, so null-key left rows skip the
// probe entirely and are emitted (or dropped) according to the join type. They
// are handled as their own stream rather than dumped into bucket 0, which would
// both skew that bucket and make the work uneven.
//
// Output order is preserved exactly. Each worker emits rows tagged with the
// index of the left row that produced them, in increasing order, and the streams
// are merged by that index at the end. A P-way merge of already-sorted runs is
// cheap, and it means turning parallelism on never changes a result — which is
// what lets the same tests cover both paths.
package joins

import (
	"hash/maphash"
	"runtime"
	"sync"

	"github.com/xogtatech/etl-engine-go/internal/frame"
)

// parallelThreshold is the row count below which partitioning costs more than
// it saves. Splitting, spawning and merging are not free, and on the fixture
// sizes the contract tests use the serial path is faster.
const parallelThreshold = 50_000

// stream is one worker's output: an output frame in left-row order, and the left
// row that produced each of its rows so the runs can be merged back into
// declaration order.
//
// Holding a frame rather than a slice of rows is what keeps the parallel path
// as cheap in memory as the serial one. Each worker's rows land straight into
// columns; nothing ever exists as a slice of 80-byte cells, not even
// transiently, and the merge at the end copies cell to cell.
type stream struct {
	out  *frame.Frame
	from []int
}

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
	return int(maphash.String(hashSeed, key) % uint64(p))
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
	x := uint64(k) + 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

// parallelJoin runs inner/left/semi/anti across P workers.
func parallelJoin(left, right *frame.Frame, lIdx, rIdx []int, spec Spec, workers int) (*Result, error) {
	if canPack(left, right, lIdx, rIdx) {
		return parallelJoinOn(left, right, bindPacked, intBucket, lIdx, rIdx, spec, workers)
	}
	return parallelJoinOn(left, right, bindString, stringBucket, lIdx, rIdx, spec, workers)
}

func parallelJoinOn[K comparable](
	left, right *frame.Frame,
	bind keyBinder[K],
	bucket func(K) uint64,
	lIdx, rIdx []int, spec Spec, workers int,
) (*Result, error) {
	p := workers

	var (
		fields []frame.Field
		keep   []int
		err    error
	)
	if spec.Type == Semi || spec.Type == Anti {
		fields = append([]frame.Field{}, left.Fields...)
	} else {
		fields, keep, err = outputSchema(left, right, rIdx)
		if err != nil {
			return nil, err
		}
	}
	width := len(left.Fields)

	// --- partition the build side ------------------------------------------
	// Right rows with a null key are dropped here: they can match nothing.
	rkey := bind(right, rIdx)
	rightBuckets := make([][]int, p)
	for i := 0; i < right.NumRows(); i++ {
		if k, ok := rkey(i); ok {
			b := int(bucket(k) % uint64(p))
			rightBuckets[b] = append(rightBuckets[b], i)
		}
	}

	// --- partition the probe side ------------------------------------------
	//
	// owner[i] records which stream will hold left row i's output. Keeping it
	// turns the final merge into a linear walk: for each left row in order,
	// drain its owner's stream. No comparisons, no heap.
	lkey := bind(left, lIdx)
	leftBuckets := make([][]int, p)
	owner := make([]int, left.NumRows())
	nullStream := p // the null-key rows form stream p
	var nullKeyLeft []int
	for i := 0; i < left.NumRows(); i++ {
		k, ok := lkey(i)
		if !ok {
			owner[i] = nullStream
			nullKeyLeft = append(nullKeyLeft, i)
			continue
		}
		b := int(bucket(k) % uint64(p))
		owner[i] = b
		leftBuckets[b] = append(leftBuckets[b], i)
	}

	// --- probe, one goroutine per bucket -----------------------------------
	streams := make([]stream, p+1)
	var wg sync.WaitGroup
	for w := 0; w < p; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			// Each worker binds its own key functions: they carry a string
			// builder, which is not safe to share.
			wl, wr := bind(left, lIdx), bind(right, rIdx)
			t := newTable(rightBuckets[w], 0, wr)

			local := stream{
				out:  frame.NewSized(fields, len(leftBuckets[w])),
				from: make([]int, 0, len(leftBuckets[w])),
			}
			for _, li := range leftBuckets[w] {
				var entry int32
				if k, ok := wl(li); ok {
					entry = t.first(k)
				}

				switch spec.Type {
				case Semi, Anti:
					if (spec.Type == Semi) == (entry != 0) {
						local.out.AppendCells(0, left, li, nil)
						local.from = append(local.from, li)
					}
				default:
					if entry == 0 {
						if spec.Type == Left {
							local.out.AppendCells(0, left, li, nil)
							local.out.AppendNulls(width, len(keep))
							local.from = append(local.from, li)
						}
						continue
					}
					for ; entry != 0; entry = t.after(entry) {
						local.out.AppendCells(0, left, li, nil)
						local.out.AppendCells(width, right, t.row(entry-1), keep)
						local.from = append(local.from, li)
					}
				}
			}
			streams[w] = local
		}(w)
	}
	wg.Wait()

	// A null-key left row matches nothing, which each join type reads
	// differently: dropped by inner and semi, kept by left and anti.
	nulls := stream{out: frame.NewSized(fields, len(nullKeyLeft))}
	if spec.Type == Left || spec.Type == Anti {
		for _, li := range nullKeyLeft {
			nulls.out.AppendCells(0, left, li, nil)
			if spec.Type == Left {
				nulls.out.AppendNulls(width, len(keep))
			}
			nulls.from = append(nulls.from, li)
		}
	}
	streams[nullStream] = nulls

	// --- merge back into left-row order ------------------------------------
	// Each stream is already in increasing left-row order and the streams are
	// disjoint, so walking the left rows and draining the owning stream
	// restores the serial path's exact output. Linear, no comparisons.
	total := 0
	for _, st := range streams {
		total += len(st.from)
	}
	result := frame.NewSized(fields, total)

	cursor := make([]int, len(streams))
	for li := 0; li < left.NumRows(); li++ {
		w := owner[li]
		st := streams[w]
		for cursor[w] < len(st.from) && st.from[cursor[w]] == li {
			result.AppendCells(0, st.out, cursor[w], nil)
			cursor[w]++
		}
	}

	return &Result{Frame: applyAliases(result, spec.Aliases)}, nil
}
