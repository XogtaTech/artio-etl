package aggregate

import (
	"github.com/xogtatech/artio-etl/internal/frame"
)

// streamWorker is one partition: its groups, and the dictionaries that turn
// the morsels' key cells into the codes its table is keyed by.
//
// Every key column has a dictionary of its own distinct values, whose code is
// 1+the order the value was first seen (0 is a null). One key column's codes
// are the table's keys; several are folded pair by pair into a dense code of
// the combination, so any number of columns of any kind reduces to one int64
// without knowing the columns' ranges in advance.
type streamWorker struct {
	s  *StreamingAggregator
	b  int
	pt *partition

	strs [][]string // per key column: the distinct strings, by code-1
	fixs [][]int64  // per key column: the distinct stored values, by code-1
	stab []*stringTable
	ftab []*groupTable
	// levels[k-1] maps (code so far, column k's code) to the code of the pair.
	levels []*pairLevel

	rows int // rows folded in, to order the finish
}

type pairLevel struct {
	t    *groupTable
	uniq []int64
}

func newStreamWorker(s *StreamingAggregator, b int) *streamWorker {
	nk := len(s.keyIdx)
	w := &streamWorker{s: s, b: b, pt: newPartition(s.plan, 0),
		strs: make([][]string, nk), fixs: make([][]int64, nk),
		stab: make([]*stringTable, nk), ftab: make([]*groupTable, nk)}
	for k, ki := range s.keyIdx {
		if s.in[ki].Kind == frame.KindString {
			w.stab[k] = newStringTable(64)
		} else {
			w.ftab[k] = newGroupTable()
		}
	}
	for k := 1; k < nk; k++ {
		w.levels = append(w.levels, &pairLevel{t: newGroupTable()})
	}
	return w
}

// code writes column k's codes for rows into dst (indexed by row number).
func (w *streamWorker) code(k int, r *Routed, rows []int32, dst []int64, sc *streamScratch) {
	d := r.keys[k]
	if tab := w.stab[k]; tab != nil {
		if r.local != nil && r.local[k] != nil {
			// The batch's keys are local ids: each distinct one is looked
			// up once for this shard and remembered for the batch.
			lc, dict, dh := r.local[k], r.dict[k], r.dhash[k]
			memo := sc.memo(k, len(dict))
			for _, i := range rows {
				l := lc[i]
				if l < 0 {
					dst[i] = 0
					continue
				}
				c := memo[l]
				if c == 0 {
					id, created := tab.id(dict[l], dh[l], int32(len(w.strs[k]))) // #nosec G115 -- distinct keys this shard has seen, at most the rows fed, which FeedPrepared caps at MaxInt32
					if created {
						w.strs[k] = append(w.strs[k], dict[l])
					}
					c = id + 1
					memo[l] = c
				}
				dst[i] = int64(c)
			}
			return
		}
		hs := r.hashes[k]
		for _, i := range rows {
			if isNull(d.Nulls, int(i)) {
				dst[i] = 0
				continue
			}
			str := d.Text[i]
			id, created := tab.id(str, hs[i], int32(len(w.strs[k]))) // #nosec G115 -- distinct keys this shard has seen, at most the rows fed, which FeedPrepared caps at MaxInt32
			if created {
				w.strs[k] = append(w.strs[k], str)
			}
			dst[i] = int64(id) + 1
		}
		return
	}
	tab := w.ftab[k]
	if r.local != nil && r.local[k] != nil {
		lc, dict := r.local[k], r.fdict[k]
		memo := sc.memo(k, len(dict))
		for _, i := range rows {
			l := lc[i]
			if l < 0 {
				dst[i] = 0
				continue
			}
			c := memo[l]
			if c == 0 {
				id, created := tab.id(dict[l], int32(len(w.fixs[k]))) // #nosec G115 -- distinct keys this shard has seen, at most the rows fed, which FeedPrepared caps at MaxInt32
				if created {
					w.fixs[k] = append(w.fixs[k], dict[l])
				}
				c = id + 1
				memo[l] = c
			}
			dst[i] = int64(c)
		}
		return
	}
	for _, i := range rows {
		if isNull(d.Nulls, int(i)) {
			dst[i] = 0
			continue
		}
		v := d.Fixed[i]
		id, created := tab.id(v, int32(len(w.fixs[k]))) // #nosec G115 -- distinct keys this shard has seen, at most the rows fed, which FeedPrepared caps at MaxInt32
		if created {
			w.fixs[k] = append(w.fixs[k], v)
		}
		dst[i] = int64(id) + 1
	}
}

func (w *streamWorker) process(r *Routed, sc *streamScratch) {
	w.processRows(r, sc, int(r.starts[w.b]), int(r.starts[w.b+1]))
}

// processRows folds rows perm[lo:hi] of the morsel into the worker.
func (w *streamWorker) processRows(r *Routed, sc *streamScratch, lo, hi int) {
	rows := r.perm[lo:hi]
	w.rows += len(rows)
	w.pt.base = r.base
	if r.gids != nil {
		w.pt.sink, w.pt.sinkAt = r.gids[lo:hi], 0
		defer func() { w.pt.sink = nil }()
	}
	n := r.n
	if w.b >= w.s.p {
		// A horizontal partition: the key is coded by the shared dictionary,
		// the group's code is its key, and the sink carries the code.
		if cap(sc.codes[0]) < n {
			sc.codes[0] = make([]int64, n, max(n, 2*cap(sc.codes[0])))
		}
		codes := sc.codes[0][:n]
		w.s.codeWide(r, rows, codes, sc)
		key := frame.ColumnData{Kind: frame.KindInt, N: n, Fixed: codes, Nulls: sc.zeroNulls(n)}
		var bits []uint64
		for _, i := range rows {
			if codes[i] == 0 {
				if bits == nil {
					bits = make([]uint64, (n+63)/64)
				}
				bits[i>>6] |= 1 << (uint(i) & 63) // #nosec G115 -- i is a non-negative int32 row index from perm; uint(i)&63 only picks its bit in the null word
			}
		}
		if bits != nil {
			key.Nulls = bits
		}
		w.pt.sinkKeys = true
		w.pt.resolve(key, r.cols, rows)
		return
	}
	if w.s.raw {
		w.pt.resolve(r.keys[0], r.cols, rows)
		return
	}
	nk := len(r.keys)
	for k := 0; k < nk; k++ {
		if cap(sc.codes[k]) < n {
			sc.codes[k] = make([]int64, n, max(n, 2*cap(sc.codes[k])))
		}
		sc.codes[k] = sc.codes[k][:n]
		w.code(k, r, rows, sc.codes[k], sc)
	}
	acc := sc.codes[0]
	for k := 1; k < nk; k++ {
		lv := w.levels[k-1]
		next := sc.codes[k]
		for _, i := range rows {
			pair := acc[i]<<32 | next[i]
			id, created := lv.t.id(pair, int32(len(lv.uniq))) // #nosec G115 -- distinct keys this shard has seen, at most the rows fed, which FeedPrepared caps at MaxInt32
			if created {
				lv.uniq = append(lv.uniq, pair)
			}
			acc[i] = int64(id) + 1
		}
	}
	// With one key column the codes are the keys and code 0 is a null, which
	// the table keeps as one group. With several, a null column is folded into
	// the pair, and the combined code is never null.
	key := frame.ColumnData{Kind: frame.KindInt, N: n, Fixed: acc, Nulls: sc.zeroNulls(n)}
	if nk == 1 {
		var bits []uint64
		for _, i := range rows {
			if acc[i] == 0 {
				if bits == nil {
					bits = make([]uint64, (n+63)/64)
				}
				bits[i>>6] |= 1 << (uint(i) & 63) // #nosec G115 -- i is a non-negative int32 row index from perm; uint(i)&63 only picks its bit in the null word
			}
		}
		if bits != nil {
			key.Nulls = bits
		}
	}
	w.pt.resolve(key, r.cols, rows)
}

func (sc *streamScratch) zeroNulls(n int) []uint64 {
	if words := (n + 63) / 64; len(sc.nullbuf) < words {
		sc.nullbuf = make([]uint64, words)
	}
	return sc.nullbuf
}

// decode splits a group's key into one code per key column; 0 is a null.
func (w *streamWorker) decode(g int, out []int64) {
	nk := len(out)
	if nk == 1 {
		if w.pt.keyNull[g] {
			out[0] = 0
		} else {
			out[0] = w.pt.keys[g]
		}
		return
	}
	code := w.pt.keys[g]
	for k := nk - 1; k >= 1; k-- {
		pair := w.levels[k-1].uniq[code-1]
		out[k] = pair & 0xffffffff
		code = pair >> 32
	}
	out[0] = code
}
