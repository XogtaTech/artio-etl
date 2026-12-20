// The packed join: the int64-keyed hash join on raw column arrays.
//
// probe.go is the shape; this is the same shape with the generic key machinery
// taken out of the loop, for the case the benchmark and most real joins are
// in: one key column on each side whose stored int64 is the key (canPack).
// Four things differ from the generic path, each one a measured cost:
//
//   - The build side is partitioned in parallel: a count per morsel, a prefix
//     sum, a scatter into one permutation array. The generic path did this
//     on one goroutine, and at four million rows it was the longest serial
//     stretch in the join.
//   - Keys are read from the column's array through a null bitmap padded to
//     full length. No closure, no accessor, no length check per row.
//   - The table interleaves key, position and row in one 16-byte entry, so a
//     probe that hits touches one cache line and knows the build row without
//     a second lookup. The chain array is consulted only for duplicate keys.
//   - Keys are hashed and their entries loaded a block at a time ahead of
//     being compared, so the cache misses of a block overlap instead of
//     queueing one behind the other. Go has no prefetch instruction; a block
//     of independent loads is the portable form of one.
//
// Output order, null handling and the join types are the generic path's,
// checked against it by TestPackedJoinMatchesRenderedKeys.
package joins

import (
	"sync"
	"sync/atomic"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// entry is one slot of a packed table: the key, the chain position + 1 (0 is
// empty), and the build row it stands for.
type entry struct {
	key int64
	pos int32
	row int32
}

// packedTable indexes one partition of the build side.
type packedTable struct {
	ent   []entry
	shift uint
	next  []int32 // next position + 1 in the chain of equal keys, by position
	rows  []int32 // build row by position, for the chain
}

// joinPacked runs inner, left, full, semi and anti over int64 keys.
func joinPacked(left, right *frame.Frame, lIdx, rIdx []int, spec Spec, workers int) (*Result, error) {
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
	p := workers

	rn, ln := right.NumRows(), left.NumRows()
	rk := right.Col(rIdx[0]).Data().WithFullNulls(rn)
	lk := left.Col(lIdx[0]).Data().WithFullNulls(ln)

	// --- build: partition the right rows by hash, in parallel ---------------
	tables := buildPacked(rk, rn, p)

	// --- probe: morsels of left rows, in order ----------------------------
	morsels := (ln + morselRows - 1) / morselRows
	out := make([]pairs, morsels)
	matchedWords := (rn + 63) / 64
	var matchedBy [][]uint64

	probe := func(matched []uint64, m int) {
		lo, hi := m*morselRows, min((m+1)*morselRows, ln)
		out[m] = probePacked(tables, lk, lo, hi, spec.Type, wantRight, matched)
	}

	if workers == 1 || morsels <= 1 {
		var matched []uint64
		if spec.Type == Full {
			matched = make([]uint64, matchedWords)
			matchedBy = [][]uint64{matched}
		}
		for m := 0; m < morsels; m++ {
			probe(matched, m)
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
				for {
					m := int(next.Add(1) - 1)
					if m >= morsels {
						return
					}
					probe(matched, m)
				}
			}(i)
		}
		wg.Wait()
	}

	var tail pairs
	if spec.Type == Full {
		for ri := 0; ri < rn; ri++ {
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

	result := frame.Gather(fields, gatherParts(left, right, width, keep, lIdx, rIdx, out, tail), workers)
	return &Result{Frame: applyAliases(result, spec.Aliases)}, nil
}

// probePacked probes left rows [lo, hi) of the key column lk against the
// partitioned tables and returns the index pairs they produce, in left-row
// order. matched, when not nil, collects the build rows that were hit.
func probePacked(
	tables []*packedTable, lk frame.ColumnData, lo, hi int, typ Type, wantRight bool, matched []uint64,
) pairs {
	p := uint64(len(tables))
	pr := pairs{l: make([]int32, 0, hi-lo)}
	if wantRight {
		pr.r = make([]int32, 0, hi-lo)
	}
	const block = 64
	var ts [block]*packedTable
	var es [block]entry
	var ss [block]uint64
	for base := lo; base < hi; base += block {
		end := min(base+block, hi)
		// Stage one: hash, pick the table, load the first entry. These
		// loads are independent of each other, which is the point.
		for li := base; li < end; li++ {
			j := li - base
			if lk.Nulls[li>>6]&(1<<(uint(li)&63)) != 0 {
				ts[j] = nil
				continue
			}
			h := intBucket(lk.Fixed[li])
			t := tables[h%p]
			s := (h * 0x9e3779b97f4a7c15) >> t.shift
			ts[j], ss[j], es[j] = t, s, t.ent[s]
		}
		// Stage two: compare, chase chains and collisions, emit.
		for li := base; li < end; li++ {
			j := li - base
			t := ts[j]
			var e entry
			if t != nil {
				k := lk.Fixed[li]
				e = es[j]
				if e.pos != 0 && e.key != k {
					e = t.find(k, ss[j])
				}
			}
			switch typ {
			case Semi, Anti:
				if (typ == Semi) == (e.pos != 0) {
					pr.l = append(pr.l, int32(li)) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
				}
			default:
				if e.pos == 0 {
					if typ == Left || typ == Full {
						pr.l = append(pr.l, int32(li)) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
						pr.r = append(pr.r, -1)
					}
					continue
				}
				ri := e.row
				if matched != nil {
					matched[ri>>6] |= 1 << (uint(ri) & 63) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
				}
				pr.l = append(pr.l, int32(li)) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
				pr.r = append(pr.r, ri)
				for pos := t.next[e.pos-1]; pos != 0; pos = t.next[pos-1] {
					ri = t.rows[pos-1]
					if matched != nil {
						matched[ri>>6] |= 1 << (uint(ri) & 63) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
					}
					pr.l = append(pr.l, int32(li)) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
					pr.r = append(pr.r, ri)
				}
			}
		}
	}
	return pr
}

// find is the slow path of a probe: linear probing from slot s for key k.
func (t *packedTable) find(k int64, s uint64) entry {
	mask := uint64(len(t.ent) - 1) // #nosec G115 -- length of an in-memory buffer, bounded well below the target width
	for {
		e := t.ent[s]
		if e.pos == 0 || e.key == k {
			return e
		}
		s = (s + 1) & mask
	}
}

// buildPacked partitions the build rows by hash into p tables, in parallel.
//
// Three passes over the rows, all parallel by morsel: count rows per
// (morsel, partition); scatter each row and its hash to its partition's
// range in one permutation array, morsels in order so a partition's rows
// stay in row order; then build each partition's table. Rows with a null
// key are left out: they match nothing.
func buildPacked(key frame.ColumnData, n, p int) []*packedTable {
	morsels := (n + morselRows - 1) / morselRows
	counts := make([][]int32, morsels)
	hashes := make([]uint64, n)
	forMorsels(n, p, func(_, lo, hi int) {
		c := make([]int32, p)
		for i := lo; i < hi; i++ {
			if key.Nulls[i>>6]&(1<<(uint(i)&63)) != 0 {
				continue
			}
			h := intBucket(key.Fixed[i])
			hashes[i] = h
			c[h%uint64(p)]++ // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
		}
		counts[lo/morselRows] = c
	})
	// offsets[m][b] is where morsel m's rows for partition b start.
	offsets := make([][]int32, morsels)
	starts := make([]int32, p+1)
	for b := 0; b < p; b++ {
		starts[b+1] = starts[b]
		for m := 0; m < morsels; m++ {
			if offsets[m] == nil {
				offsets[m] = make([]int32, p)
			}
			offsets[m][b] = starts[b+1]
			starts[b+1] += counts[m][b]
		}
	}
	perm := make([]int32, starts[p])
	hperm := make([]uint64, starts[p])
	kperm := make([]int64, starts[p])
	forMorsels(n, p, func(_, lo, hi int) {
		off := offsets[lo/morselRows]
		for i := lo; i < hi; i++ {
			if key.Nulls[i>>6]&(1<<(uint(i)&63)) != 0 {
				continue
			}
			h := hashes[i]
			b := h % uint64(p) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
			at := off[b]
			perm[at], hperm[at], kperm[at] = int32(i), h, key.Fixed[i] // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
			off[b] = at + 1
		}
	})
	tables := make([]*packedTable, p)
	var wg sync.WaitGroup
	for b := 0; b < p; b++ {
		wg.Add(1)
		go func(b int) {
			defer wg.Done()
			lo, hi := starts[b], starts[b+1]
			tables[b] = buildTable(perm[lo:hi], hperm[lo:hi], kperm[lo:hi])
		}(b)
	}
	wg.Wait()
	return tables
}

// buildTable indexes one partition: rows, their hashes and their keys, all
// in row order.
func buildTable(rows []int32, hashes []uint64, keys []int64) *packedTable {
	n := len(rows)
	capacity := uint64(2)
	for capacity < uint64(n)*2 {
		capacity <<= 1
	}
	t := &packedTable{
		ent:   make([]entry, capacity),
		shift: shiftFor(capacity),
		next:  make([]int32, n),
		rows:  rows,
	}
	mask := capacity - 1
	for p := n - 1; p >= 0; p-- {
		k := keys[p]
		s := (hashes[p] * 0x9e3779b97f4a7c15) >> t.shift
		for t.ent[s].pos != 0 && t.ent[s].key != k {
			s = (s + 1) & mask
		}
		t.next[p] = t.ent[s].pos
		t.ent[s] = entry{key: k, pos: int32(p) + 1, row: rows[p]} // #nosec G115 -- DECIMAL precision and scale, at most 38 by the source type
	}
	return t
}

// gatherParts lays the probe's index pairs out as frame.Gather wants them:
// per output column, the runs to copy and where from.
func gatherParts(
	left, right *frame.Frame, width int, keep, lIdx, rIdx []int, out []pairs, tail pairs,
) [][]frame.GatherPart {
	parts := make([][]frame.GatherPart, width+len(keep))
	for c := 0; c < width; c++ {
		src := left.Col(c)
		for _, pr := range out {
			if len(pr.l) > 0 {
				parts[c] = append(parts[c], frame.GatherPart{Src: src, Idx: pr.l})
			}
		}
	}
	for j, rc := range keep {
		src := right.Col(rc)
		for _, pr := range out {
			if len(pr.r) > 0 {
				parts[width+j] = append(parts[width+j], frame.GatherPart{Src: src, Idx: pr.r})
			}
		}
	}
	if len(tail.r) > 0 {
		// An unmatched right row's key values travel into the left-hand key
		// columns, since the output carries each key once; its other
		// left-hand cells are null, which the -1 indexes in tail.l produce.
		carry := keyCarry(width, lIdx, rIdx)
		for c := 0; c < width; c++ {
			if carry[c] >= 0 {
				parts[c] = append(parts[c], frame.GatherPart{Src: right.Col(carry[c]), Idx: tail.r})
			} else {
				parts[c] = append(parts[c], frame.GatherPart{Src: left.Col(c), Idx: tail.l})
			}
		}
		for j, rc := range keep {
			parts[width+j] = append(parts[width+j], frame.GatherPart{Src: right.Col(rc), Idx: tail.r})
		}
	}
	return parts
}
