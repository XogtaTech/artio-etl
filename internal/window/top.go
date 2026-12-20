package window

import (
	"slices"
	"sync"

	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/memory"
)

// Top is a block's window answers when every one of them is row_number
// over one OVER clause and whoever reads the block keeps only the rows
// numbered 1..k ("the latest three per customer"). The rows past k need no
// number, only to be known as past it, so no partition is sorted: its rows
// pass once through a list of the k first so far, and a row that does not
// make the list costs one comparison with the list's last. What is held is a
// byte a row, where the full plan holds a permutation, the peer flags and
// every row's answer.
//
// The rows that are kept come out in the frame's order with the numbers the
// full plan gives them (ties on the order columns fall in input order in
// both), so a caller can take this form or the other and see no difference
// past the filter.
type Top struct {
	rank   []uint8 // rank[r] is row r's number when it is at most k, else 0
	fields []frame.Field
}

// windowTopMax bounds k: the list is kept in order by insertion, which is the
// right tool for a handful of rows and the wrong one for hundreds.
const windowTopMax = 32

// ComputeTop answers the calls for the rows numbered up to k. It
// answers false, and the caller computes the windows in full, when a call is
// not row_number, when the calls do not share one OVER clause, when k is out
// of range, or when the frame is empty.
func ComputeTop(
	calls []Call, in *frame.Frame, index map[string]int, k int,
) (*Top, bool, error) {
	n := in.NumRows()
	if n == 0 || len(calls) == 0 || k < 1 || k > windowTopMax {
		return nil, false, nil
	}
	for _, wc := range calls {
		if wc.Call.Fn != "row_number" {
			return nil, false, nil
		}
	}
	var (
		partIdx []int
		order   []windowOrderCol
		seen    bool
		same    = true
	)
	if _, err := resolveWindowCalls(calls, in, index, func(p []int, o []windowOrderCol) *winPlan {
		switch {
		case !seen:
			partIdx, order, seen = p, o, true
		case !slices.Equal(p, partIdx) || !slices.Equal(o, order):
			same = false
		}
		return nil
	}); err != nil {
		return nil, false, err
	}
	if !same {
		return nil, false, nil
	}
	wt := &Top{rank: topRanks(in, partIdx, order, k, windowWorkers())}
	for _, wc := range calls {
		wt.fields = append(wt.fields, wc.Field)
	}
	// The scatter's records and the bucket tables are garbage now.
	memory.Reclaim()
	return wt, true, nil
}

// Select answers rows lo..hi of the frame: the ones that are kept, ascending,
// and each call's answer for them.
func (wt *Top) Select(lo, hi int) ([]int32, []*frame.Column) {
	seg := wt.rank[lo:hi]
	kept := 0
	for _, v := range seg {
		if v != 0 {
			kept++
		}
	}
	rows := make([]int32, 0, kept)
	for i, v := range seg {
		if v != 0 {
			rows = append(rows, int32(lo+i)) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
		}
	}
	cols := make([]*frame.Column, len(wt.fields))
	for c, f := range wt.fields {
		vals := make([]int64, kept)
		for i, r := range rows {
			vals[i] = int64(wt.rank[r])
		}
		cols[c] = asField(rankingColumn("row_number", vals), f)
	}
	return rows, cols
}

// topRanks numbers the first k rows of every partition in the window's order
// and leaves the rest at zero. It partitions as the full plan does (hash
// ranges, a private table a range) and then, where the plan counting-sorts a
// range by group and sorts each group, gives each group min(size, k) slots
// and inserts its rows into them in order. A range's rows arrive in input
// order, so of two rows equal on the order columns the earlier is placed
// first and the later never displaces it: the plan's tie rule.
func topRanks(in *frame.Frame, partIdx []int, order []windowOrderCol, k, workers int) []uint8 {
	n := in.NumRows()
	rank := make([]uint8, n)
	ord := newOrderer(in, order)
	if len(partIdx) == 0 {
		topUnpartitioned(rank, ord, k, workers)
		return rank
	}
	pk := newPartKeys(in, partIdx)
	h, pos, bstart, nc, nbits := bucketRows(pk, n, workers)
	nb := 1 << nbits
	if t := &pk.t[0]; fastPartition && len(pk.t) == 1 && t.flat && t.fixed != nil && ord.fast {
		recs := scatterRecs(t, ord, workers, h, pos, n, nc, nbits)
		h = nil
		scratches := sync.Pool{New: func() any { return new(recScratch) }}
		parallelFor(nb, workers, func(b int) {
			rows := recs[bstart[b]:bstart[b+1]]
			if len(rows) == 0 {
				return
			}
			sc := scratches.Get().(*recScratch)
			defer scratches.Put(sc)
			lg := sc.group(rows)
			off, total := topSlots(&sc.off, sc.cnt, k)
			if cap(sc.pairs) < total {
				sc.pairs = make([]sortPair, total)
			}
			slots := sc.pairs[:total]
			for i := range rows {
				rc := &rows[i]
				g := lg[i]
				p := sortPair{key: rc.ok, row: rc.row, null: rc.fl & 1}
				base, have := off[g], sc.cnt[g]
				if have == off[g+1]-base {
					if !pairLess(p, slots[base+have-1]) {
						continue
					}
					have--
				} else {
					sc.cnt[g] = have + 1
				}
				j := base + have
				for j > base && pairLess(p, slots[j-1]) {
					slots[j] = slots[j-1]
					j--
				}
				slots[j] = p
			}
			for g := range sc.cnt {
				for j, p := range slots[off[g]:off[g+1]] {
					rank[p.row] = uint8(j + 1)
				}
			}
		})
		return rank
	}
	byBucket := scatterRows(workers, h, pos, n, nc, nbits)
	less := ord.less()
	scratches := sync.Pool{New: func() any { return new(rowScratch) }}
	parallelFor(nb, workers, func(b int) {
		rows := byBucket[bstart[b]:bstart[b+1]]
		if len(rows) == 0 {
			return
		}
		sc := scratches.Get().(*rowScratch)
		defer scratches.Put(sc)
		lg := sc.group(rows, h, pk)
		off, total := topSlots(&sc.off, sc.cnt, k)
		if cap(sc.top) < total {
			sc.top = make([]int32, total)
		}
		slots := sc.top[:total]
		for i, r := range rows {
			g := lg[i]
			base, have := off[g], sc.cnt[g]
			if have == off[g+1]-base {
				if !less(r, slots[base+have-1]) {
					continue
				}
				have--
			} else {
				sc.cnt[g] = have + 1
			}
			j := base + have
			for j > base && less(r, slots[j-1]) {
				slots[j] = slots[j-1]
				j--
			}
			slots[j] = r
		}
		for g := range sc.cnt {
			for j, r := range slots[off[g]:off[g+1]] {
				rank[r] = uint8(j + 1)
			}
		}
	})
	return rank
}

// topSlots lays out a range's slots, min(size, k) a group: off[g]..off[g+1]
// are group g's. cnt comes in as the groups' sizes and leaves zeroed, to
// count the slots filled.
func topSlots(buf *[]int32, cnt []int32, k int) (off []int32, total int) {
	off = slices.Grow((*buf)[:0], len(cnt)+1)[:len(cnt)+1]
	*buf = off
	at := int32(0)
	for g, c := range cnt {
		off[g] = at
		at += min(c, int32(k)) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
		cnt[g] = 0
	}
	off[len(cnt)] = at
	return off, int(at)
}

// topUnpartitioned is topRanks for a window with no partitionBy: the frame is
// one partition, so each span of it keeps its own first k and the spans'
// lists are merged.
func topUnpartitioned(rank []uint8, ord *orderer, k, workers int) {
	n := len(rank)
	less := ord.less()
	nc := workers
	if n < 1<<15 {
		nc = 1
	}
	span := (n + nc - 1) / nc
	firsts := make([][]int32, nc)
	parallelFor(nc, workers, func(c int) {
		top := make([]int32, 0, k)
		for r := int32(min(c*span, n)); r < int32(min((c+1)*span, n)); r++ { // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
			m := len(top)
			if m == k {
				if !less(r, top[m-1]) {
					continue
				}
				m--
			} else {
				top = top[:m+1]
			}
			for m > 0 && less(r, top[m-1]) {
				top[m] = top[m-1]
				m--
			}
			top[m] = r
		}
		firsts[c] = top
	})
	all := slices.Concat(firsts...)
	slices.SortFunc(all, func(a, b int32) int {
		switch {
		case less(a, b):
			return -1
		case less(b, a):
			return 1
		}
		return 0
	})
	for j, r := range all[:min(k, len(all))] {
		rank[r] = uint8(j + 1)
	}
}
