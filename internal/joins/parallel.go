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

// tagged is one output row and the left row that produced it, so the partitions
// can be merged back into declaration order.
type tagged struct {
	idx int
	row []frame.Value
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

func bucketOf(key string, p int) int {
	return int(maphash.String(hashSeed, key) % uint64(p))
}

// parallelJoin runs inner/left/semi/anti across P workers.
func parallelJoin(left, right *frame.Frame, lIdx, rIdx []int, spec Spec, workers int) (*Result, error) {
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

	// --- partition the build side ------------------------------------------
	// Right rows with a null key are dropped here: they can match nothing.
	rightBuckets := make([][]int, p)
	for i, row := range right.Rows {
		if k, ok := keyOf(row, rIdx); ok {
			b := bucketOf(k, p)
			rightBuckets[b] = append(rightBuckets[b], i)
		}
	}

	// --- partition the probe side ------------------------------------------
	//
	// owner[i] records which stream will hold left row i's output. Keeping it
	// turns the final merge into a linear walk: for each left row in order,
	// drain its owner's run. No comparisons, no heap.
	leftBuckets := make([][]int, p)
	owner := make([]int, len(left.Rows))
	nullStream := p // the null-key rows form stream p
	var nullKeyLeft []int
	for i, row := range left.Rows {
		k, ok := keyOf(row, lIdx)
		if !ok {
			owner[i] = nullStream
			nullKeyLeft = append(nullKeyLeft, i)
			continue
		}
		b := bucketOf(k, p)
		owner[i] = b
		leftBuckets[b] = append(leftBuckets[b], i)
	}

	// --- probe, one goroutine per bucket -----------------------------------
	out := make([][]tagged, p)
	var wg sync.WaitGroup
	for w := 0; w < p; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			table := make(map[string][]int, len(rightBuckets[w]))
			for _, ri := range rightBuckets[w] {
				k, _ := keyOf(right.Rows[ri], rIdx)
				table[k] = append(table[k], ri)
			}

			local := make([]tagged, 0, len(leftBuckets[w]))
			for _, li := range leftBuckets[w] {
				lrow := left.Rows[li]
				k, _ := keyOf(lrow, lIdx)
				hits := table[k]

				switch spec.Type {
				case Semi:
					if len(hits) > 0 {
						local = append(local, tagged{li, append([]frame.Value{}, lrow...)})
					}
				case Anti:
					if len(hits) == 0 {
						local = append(local, tagged{li, append([]frame.Value{}, lrow...)})
					}
				default:
					if len(hits) == 0 {
						if spec.Type == Left {
							local = append(local, tagged{li,
								append(append([]frame.Value{}, lrow...), nullsFor(right.Fields, keep)...)})
						}
						continue
					}
					for _, ri := range hits {
						local = append(local, tagged{li,
							append(append([]frame.Value{}, lrow...), project(right.Rows[ri], keep)...)})
					}
				}
			}
			out[w] = local
		}(w)
	}
	wg.Wait()

	// A null-key left row matches nothing, which each join type reads
	// differently: dropped by inner and semi, kept by left and anti.
	nulls := make([]tagged, 0, len(nullKeyLeft))
	if spec.Type == Left || spec.Type == Anti {
		for _, li := range nullKeyLeft {
			lrow := left.Rows[li]
			if spec.Type == Anti {
				nulls = append(nulls, tagged{li, append([]frame.Value{}, lrow...)})
			} else {
				nulls = append(nulls, tagged{li,
					append(append([]frame.Value{}, lrow...), nullsFor(right.Fields, keep)...)})
			}
		}
	}
	out = append(out, nulls)

	// --- merge back into left-row order ------------------------------------
	// Each stream is already in increasing left-row order and the streams are
	// disjoint, so walking the left rows and draining the owning stream
	// restores the serial path's exact output. Linear, no comparisons.
	total := 0
	for _, run := range out {
		total += len(run)
	}
	result := frame.New(fields)
	result.Rows = make([][]frame.Value, 0, total)

	cursor := make([]int, len(out))
	for li := range left.Rows {
		w := owner[li]
		run := out[w]
		for cursor[w] < len(run) && run[cursor[w]].idx == li {
			result.Rows = append(result.Rows, run[cursor[w]].row)
			cursor[w]++
		}
	}

	return &Result{Frame: applyAliases(result, spec.Aliases)}, nil
}
