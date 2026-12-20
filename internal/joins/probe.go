// The vectorised hash join: probe to index pairs, then gather.
//
// The first columnar version of this join still worked a row at a time. For
// every left row it looked the key up and, for every match, copied each output
// cell with a call that re-read the cell's kind and null bit, dispatched on it
// and grew a slice. Measured on twenty million rows, that per-cell call was
// half the join and the per-worker output frames it filled — copied again into
// the result at the end — were a third of its memory. Neither was the hash
// table or the language; both were the shape of the loop.
//
// This file is the shape DuckDB and Polars use instead, in Go.
//
// The probe emits nothing but integers: for each output row, the left row and
// the right row that produced it, with -1 where an outer join pads. The output
// columns are then built by gathering — one tight loop per column over the two
// index arrays, straight from the input columns into storage allocated once at
// its final size (frame.Gather). Nothing is copied twice and no cell is
// visited by a function call.
//
// The build side is partitioned by hash into one flat open-addressing table
// per partition, built in parallel. The probe side is not partitioned at all:
// workers take contiguous morsels of left rows from a shared counter, hash
// each key once, and probe whichever partition the hash names. Output order is
// therefore left-row order by construction, morsel after morsel, and the
// serial and parallel paths are the same code with a different worker count,
// so they cannot disagree.
//
// Null keys are handled where they have always been: a key function returns
// ok=false for a null, and a null key matches nothing on either side.
package joins

import (
	"sync"
	"sync/atomic"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// morselRows is how many left rows one probe task covers. Small enough that a
// skewed region of the probe side is shared across workers rather than landing
// on one; large enough that the per-task bookkeeping disappears.
const morselRows = 1 << 16

// pairs is one morsel's output: the left row of every output row, and the
// right row (or -1) for the join types that read from the right side.
type pairs struct {
	l []int32
	r []int32
}

// constBinder lets the serial entry points, which are handed an already-bound
// key function, go through the same join as the parallel path. It is only
// correct for one worker: a bound key function carries string builders that
// are not safe to share.
func constBinder[K comparable](k keyFn[K]) keyBinder[K] {
	return func(*frame.Frame, []int) keyFn[K] { return k }
}

// forMorsels runs fn over [0, n) in morsels, on workers goroutines pulling
// from a shared counter. fn receives the worker index and the range.
func forMorsels(n, workers int, fn func(w, lo, hi int)) {
	morsels := (n + morselRows - 1) / morselRows
	workers = max(min(workers, morsels), 1)
	if workers == 1 {
		for m := 0; m < morsels; m++ {
			fn(0, m*morselRows, min((m+1)*morselRows, n))
		}
		return
	}
	var next atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for {
				m := int(next.Add(1) - 1)
				if m >= morsels {
					return
				}
				fn(w, m*morselRows, min((m+1)*morselRows, n))
			}
		}(w)
	}
	wg.Wait()
}

// probeGeneric probes left rows [lo, hi) against partitioned tables and
// returns the index pairs they produce, in left-row order. matched, when not
// nil, collects the build rows that were hit, for a full join's sweep.
func probeGeneric[K comparable](
	tables []*table[K], hash func(K) uint64, lkey keyFn[K],
	lo, hi int, typ Type, wantRight bool, matched []uint64,
) pairs {
	p := uint64(len(tables))
	pr := pairs{l: make([]int32, 0, hi-lo)}
	if wantRight {
		pr.r = make([]int32, 0, hi-lo)
	}
	for li := lo; li < hi; li++ {
		var entry int32
		var t *table[K]
		if k, ok := lkey(li); ok {
			h := hash(k)
			t = tables[h%p]
			entry = t.firstHashed(k, h)
		}
		switch typ {
		case Semi, Anti:
			if (typ == Semi) == (entry != 0) {
				pr.l = append(pr.l, int32(li)) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
			}
		default:
			if entry == 0 {
				if typ == Left || typ == Full {
					pr.l = append(pr.l, int32(li)) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
					pr.r = append(pr.r, -1)
				}
				continue
			}
			for ; entry != 0; entry = t.after(entry) {
				ri := t.row(entry - 1)
				if matched != nil {
					matched[ri>>6] |= 1 << (uint(ri) & 63)
				}
				pr.l = append(pr.l, int32(li)) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
				pr.r = append(pr.r, int32(ri)) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
			}
		}
	}
	return pr
}

// emptyTable is a table over no rows, for a probe whose build partition does
// not exist: every lookup misses.
func emptyTable[K comparable]() *table[K] {
	return &table[K]{keys: make([]K, 2), slots: make([]int32, 2), shift: shiftFor(2), hash: hashFor[K]()}
}

// joinOn runs inner, left, full, semi and anti.
//
// workers is both the number of build partitions and the number of probe
// goroutines; 1 runs everything on the calling goroutine with one table.
func joinOn[K comparable](
	left, right *frame.Frame,
	lbind, rbind keyBinder[K],
	lIdx, rIdx []int, spec Spec, workers int,
) (*Result, error) {
	var (
		fields []frame.Field
		keep   []int
		err    error
	)
	wantRight := spec.Type != Semi && spec.Type != Anti
	if wantRight {
		fields, keep, err = outputSchema(left, right, rIdx)
		if err != nil {
			return nil, err
		}
	} else {
		fields = append([]frame.Field{}, left.Fields...)
	}
	width := len(left.Fields)
	workers = max(workers, 1)
	hash := hashFor[K]()

	// --- build: one flat table per partition ------------------------------
	//
	// Right rows with a null key are dropped here: they can match nothing. A
	// full join still has to emit them, which the sweep at the end does from
	// the matched bitmaps rather than from the tables.
	p := workers
	tables := make([]*table[K], p)
	if p == 1 {
		tables[0] = newTable(nil, right.NumRows(), rbind(right, rIdx))
	} else {
		rkey := rbind(right, rIdx)
		buckets := make([][]int, p)
		for i := 0; i < right.NumRows(); i++ {
			if k, ok := rkey(i); ok {
				b := hash(k) % uint64(p)
				buckets[b] = append(buckets[b], i)
			}
		}
		var wg sync.WaitGroup
		for w := 0; w < p; w++ {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				tables[w] = newTable(buckets[w], 0, rbind(right, rIdx))
			}(w)
		}
		wg.Wait()
	}

	// --- probe: morsels of left rows, in order ----------------------------
	n := left.NumRows()
	morsels := (n + morselRows - 1) / morselRows
	out := make([]pairs, morsels)
	matchedWords := (right.NumRows() + 63) / 64
	var matchedBy [][]uint64 // per worker, full join only

	probe := func(lkey keyFn[K], matched []uint64, m int) {
		lo, hi := m*morselRows, min((m+1)*morselRows, n)
		out[m] = probeGeneric(tables, hash, lkey, lo, hi, spec.Type, wantRight, matched)
	}

	if workers == 1 || morsels <= 1 {
		var matched []uint64
		if spec.Type == Full {
			matched = make([]uint64, matchedWords)
			matchedBy = [][]uint64{matched}
		}
		lkey := lbind(left, lIdx)
		for m := 0; m < morsels; m++ {
			probe(lkey, matched, m)
		}
	} else {
		w := min(workers, morsels)
		if spec.Type == Full {
			matchedBy = make([][]uint64, w)
		}
		var next atomic.Int64
		var wg sync.WaitGroup
		for i := 0; i < w; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				var matched []uint64
				if spec.Type == Full {
					matched = make([]uint64, matchedWords)
					matchedBy[i] = matched
				}
				// Each worker binds its own key function: it may carry a
				// string builder, which is not safe to share.
				lkey := lbind(left, lIdx)
				for {
					m := int(next.Add(1) - 1)
					if m >= morsels {
						return
					}
					probe(lkey, matched, m)
				}
			}(i)
		}
		wg.Wait()
	}

	// --- full join: the right rows nothing matched -------------------------
	var tail pairs
	if spec.Type == Full {
		for ri := 0; ri < right.NumRows(); ri++ {
			hit := false
			for _, bm := range matchedBy {
				if bm[ri>>6]&(1<<(uint(ri)&63)) != 0 {
					hit = true
					break
				}
			}
			if !hit {
				tail.l = append(tail.l, -1)
				tail.r = append(tail.r, int32(ri))
			}
		}
	}

	parts := gatherParts(left, right, width, keep, lIdx, rIdx, out, tail)
	result := frame.Gather(fields, parts, workers)
	return &Result{Frame: applyAliases(result, spec.Aliases)}, nil
}
