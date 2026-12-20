package aggregate

import (
	"fmt"
	"hash/maphash"
	"math"
	"os"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// The streaming aggregate: the vector path's hash-partitioned division, fed a
// batch at a time instead of a frame.
//
// A frame-at-once aggregate holds its whole input and, on the partitioned
// division, copies it again into partition order. Fed from a stream the input
// need never exist: each morsel is routed on arrival and folded into state
// that is as large as the groups, not the rows. Four parts:
//
//  1. Prepare (any goroutine, in parallel): hash each row's key, deal the row
//     numbers out by partition, and take the column views the accumulators
//     read. No row is copied.
//  2. Feed (one goroutine, in row order): stamp the morsel with its first row's
//     sequence number and send it to the worker of every partition it touches.
//  3. Workers (a few goroutines, each folding several hash shards): translate
//     the morsel's keys to the shard's own codes and run the same resolve-and-
//     accumulate loops the frame path runs, over the shard's rows.
//  4. Finish: close the queues, finish the shards' gathering accumulators on a
//     pool (largest shard first), then interleave the shards' groups by first
//     row and emit, exactly as the frame path does.
//
// A key hashes to one shard, so a group lives in exactly one shard and its
// rows reach it in row order: nothing is merged, and the answers are those of
// the row path to the bit, for the float sums, the running statistics, the
// by-functions, DISTINCT, the collectors and the sketches alike. That is the
// property the per-worker-tables-merged-at-the-end division gives up for float
// sums and the statistics, and why this is the one division used here. The
// cost is the same as the frame path's partitioned division: a key column with
// fewer distinct values than workers leaves workers idle.
//
// The gathering accumulators (DISTINCT, the collectors, median and the
// sketches, listagg) hold the non-null values of the columns they read until
// Finish, because their answer is a function of the whole group. That is the
// input's size in those columns, not in all of them, and is the same state the
// frame path builds.

// ErrNotStreamable is returned by Prepare for a batch the streaming path
// cannot take. A schema that StreamingEligible accepts can still meet one: a
// column that has been widened to hold cells of several kinds.
var ErrNotStreamable = fmt.Errorf("aggregate: batch has a column of mixed cell kinds or a date key that is not a midnight")

// StreamingEligible reports whether a grouping can run on a
// StreamingAggregator, from the input schema alone. The shapes it takes are
// the ones the vector path takes (single or composite keys of integer, bool,
// date, timestamp and string columns; the fused aggregates and the extended
// ones); the others run on the frame path, which answers everything.
func StreamingEligible(in []frame.Field, groupBy []string, specs []Spec) bool {
	specs = canonicalSpecs(specs)
	_, keyIdx, specIdx, err := resolve(in, groupBy, specs)
	if err != nil {
		return false
	}
	return vectorisable(frame.NewSized(in, 0), keyIdx, specIdx, specs)
}

// StreamingAggregator groups batches as they arrive.
type StreamingAggregator struct {
	in      []frame.Field
	fields  []frame.Field
	keyIdx  []int
	specIdx []int
	specs   []Spec
	plan    *vecPlan
	p       int // shards: the hash partitions
	nw      int // goroutines; shard b belongs to goroutine b % nw

	workers []*streamWorker // the shards
	queues  []chan *Routed  // one per goroutine
	wg      sync.WaitGroup

	rows   int64
	closed bool
	// raw is a single key column of stored values, which are the table's keys
	// as they are: no dictionary, no pairing.
	raw bool

	// dealt holds the distinct counts, when the grouping has any: their pairs
	// are dealt on every core once the shards have resolved a morsel's rows.
	dealt  *distinctDealt
	dealQ  chan *Routed
	dealWg sync.WaitGroup

	// horizontal is whether a morsel with few distinct keys may be dealt out
	// by row range instead of by key, one slice per goroutine into that
	// goroutine's own partition (hparts), to be merged into the shards at
	// the end. Every accumulator must merge exactly for that: the fused ones
	// do (the float sum is binned), the dealt distinct count does, and the
	// others (moments, the gathering accumulators) do not, so a grouping
	// with any of those keeps every row on its key's shard.
	horizontal bool
	hparts     []*streamWorker
	hmerged    sync.Once
	sawWide    atomic.Bool // a morsel was dealt out by row range
	sawSharded atomic.Bool // a morsel was dealt out by key
	// wide is the one dictionary every horizontal partition codes its keys
	// by, so that a group has the same code in all of them: the dealt
	// distinct count tags its pairs with it, and the merge resolves it once.
	// Consulted under wideMu once per distinct key per morsel per partition.
	wide   *streamWorker
	wideMu sync.Mutex
}

// Routed is a batch that has been prepared: its keys hashed and its rows dealt
// out by partition. It is valid for one Feed.
type Routed struct {
	n      int
	base   int32
	keys   []frame.ColumnData
	hashes [][]uint64 // per key column; nil unless it is a string
	cols   []frame.ColumnData
	perm   []int32 // row numbers, grouped by partition, in row order within one
	starts []int32 // partition b's rows are perm[starts[b]:starts[b+1]]
	// gids is each row's group, laid out as perm is (shard b's rows' groups
	// are gids[starts[b]:starts[b+1]]), written by the shard that resolved
	// the rows and read by the dealers; nil without a distinct count.
	gids []int32
	// local, per key column, is each row's key as an index into dict (a
	// string column) or fdict (a stored one), -1 for a null, assigned in
	// Prepare where the rows are read in order; dhash is each dict entry's
	// hash. Nil for a column whose batch had more distinct keys than
	// localMax: the shard then reads the keys itself.
	local [][]int32
	dict  [][]string
	fdict [][]int64
	dhash [][]uint64
	// wide is a morsel dealt out by row range: starts has one range per
	// goroutine, perm is the identity, and the rows' groups (gids) belong to
	// the horizontal partitions, tagged from tagBase.
	wide    bool
	tagBase int
	// wideCodes, for a wide morsel, is each local id's shared code, resolved
	// once by the first partition to fold the morsel (wideOnce).
	wideCodes []int32
	wideOnce  sync.Once

	refs atomic.Int32 // goroutines still to fold it; the last hands it on
}

// The per-morsel buffers (row hashes, the row-to-partition map, the row
// permutation) are the size of the morsel and live for one Feed. Allocating
// them anew each time was over a hundred megabytes of garbage per 5M rows;
// they are pooled instead. A pooled slice is fully overwritten before it is
// read, so none is cleared.
var (
	u64Pool sync.Pool // *[]uint64
	u32Pool sync.Pool // *[]int32
	u16Pool sync.Pool // *[]uint16
)

func getBuf[T any](pool *sync.Pool, n int) []T {
	if p, _ := pool.Get().(*[]T); p != nil && cap(*p) >= n {
		return (*p)[:n]
	}
	return make([]T, n)
}

func putBuf[T any](pool *sync.Pool, b []T) {
	if cap(b) > 0 {
		pool.Put(&b)
	}
}

// recycle returns r's buffers once every worker is done with it.
func (r *Routed) recycle() {
	for k, h := range r.hashes {
		putBuf(&u64Pool, h)
		r.hashes[k] = nil
	}
	putBuf(&u32Pool, r.perm)
	r.perm = nil
	putBuf(&u32Pool, r.gids)
	r.gids = nil
	for k, l := range r.local {
		putBuf(&u32Pool, l)
		r.local[k] = nil
	}
}

// horizontalWhen is ARTIO_AGG_HORIZONTAL: "never" keeps every morsel on its
// key's shard, for measurement and the tests. wideBatches counts the morsels
// dealt out by row range.
var (
	horizontalWhen = os.Getenv("ARTIO_AGG_HORIZONTAL")
	wideBatches    atomic.Int64
)

// localMax is the most distinct keys a batch's local dictionary holds. A
// shard's coding of a key column reads each row's string, a random read into
// the batch that misses the cache at every row (7.7 of 65 seconds on
// explode_agg at 50M rows on 48 threads); coded in Prepare, which reads the
// rows in order, the shard reads an int32 per row and looks a string up once
// per distinct key per batch. A batch with more distinct keys than this gains
// nothing from it and is left to the shard.
const localMax = 4096

// localTable assigns a batch's string keys their local ids: open addressing
// on the hash, the strings compared through dict.
type localTable struct {
	ids [2 * localMax]int32
}

var localPool sync.Pool // *localTable

// code assigns local ids to the n rows of a string key column with hashes h,
// or returns nil when the column has more than localMax distinct keys.
func (t *localTable) code(d frame.ColumnData, h []uint64, n int) (local []int32, dict []string, dhash []uint64) {
	const mask = 2*localMax - 1
	clear(t.ids[:])
	local = getBuf[int32](&u32Pool, n)
	dict = make([]string, 0, 64)
	dhash = make([]uint64, 0, 64)
	for i := 0; i < n; i++ {
		if isNull(d.Nulls, i) {
			local[i] = -1
			continue
		}
		hv := h[i]
		at := (hv * 0x9e3779b97f4a7c15) >> (64 - 13)
		for {
			id := t.ids[at]
			if id == 0 {
				if len(dict) == localMax {
					putBuf(&u32Pool, local)
					return nil, nil, nil
				}
				dict = append(dict, d.Text[i])
				dhash = append(dhash, hv)
				t.ids[at] = int32(len(dict))    // #nosec G115 -- len(dict) <= localMax (4096), checked just above
				local[i] = int32(len(dict) - 1) // #nosec G115 -- len(dict) <= localMax (4096), checked just above
				break
			}
			if dhash[id-1] == hv && dict[id-1] == d.Text[i] {
				local[i] = id - 1
				break
			}
			at = (at + 1) & mask
		}
	}
	return local, dict, dhash
}

// NewStreamingAggregator starts an aggregation over batches of the schema in.
// workers is the number of goroutines folding batches into state; 0 means
// every core. The groups are dealt into several hash shards per goroutine, so
// that a few large groups do not all land in one goroutine's lap.
func NewStreamingAggregator(in []frame.Field, groupBy []string, specs []Spec, workers int) (*StreamingAggregator, error) {
	specs = canonicalSpecs(specs)
	fields, keyIdx, specIdx, err := resolve(in, groupBy, specs)
	if err != nil {
		return nil, err
	}
	proto := frame.NewSized(in, 0)
	if !vectorisable(proto, keyIdx, specIdx, specs) {
		return nil, fmt.Errorf("aggregate: this grouping has no streaming form")
	}
	s := &StreamingAggregator{
		in: in, fields: fields, keyIdx: keyIdx, specIdx: specIdx, specs: specs,
		plan: planVector(proto, specs, specIdx, extraIndexes(in, specs)),
		nw:   Workers(workers),
	}
	s.p = s.nw
	if s.nw > 1 {
		s.p = s.nw * shardsPerWorker
	}
	// Prepare deals each row to its shard as a uint16.
	if s.p > maxShards {
		return nil, fmt.Errorf("aggregate: %d workers make %d shards, more than the %d a streaming aggregation can deal to", s.nw, s.p, maxShards)
	}
	s.plan.bucketedDistinct()
	s.raw = len(keyIdx) == 1 && in[keyIdx[0]].Kind != frame.KindString
	for b := 0; b < s.p; b++ {
		s.workers = append(s.workers, newStreamWorker(s, b))
	}
	s.horizontal = s.nw > 1 && len(keyIdx) == 1 && len(s.plan.exts) == len(s.plan.dealt) && horizontalWhen != "never"
	if s.horizontal {
		s.wide = newStreamWorker(s, -1)
		for g := 0; g < s.nw; g++ {
			s.hparts = append(s.hparts, newStreamWorker(s, s.p+g))
		}
	}
	if len(s.plan.dealt) > 0 {
		s.dealt = newDistinctDealt(s, s.plan.dealt, s.nw)
		for b, w := range s.workers {
			for i, d := range s.plan.dealt {
				db := w.pt.exts[d.ext].(*distinctBuckets)
				db.shared, db.spec, db.shard = s.dealt, i, b
			}
		}
		// A morsel waits here with its batch alive, so the queue is short:
		// the dealing is a sequential pass over the morsel, and the dealers
		// are as many as the folding goroutines.
		s.dealQ = make(chan *Routed, max(2, s.nw/4))
		for g := 0; g < s.nw; g++ {
			s.dealWg.Add(1)
			go func(d *dealer) {
				defer s.dealWg.Done()
				for r := range s.dealQ {
					d.deal(r)
					r.recycle()
				}
			}(s.dealt.dealers[g])
		}
	}
	for g := 0; g < s.nw; g++ {
		s.queues = append(s.queues, make(chan *Routed, 3))
	}
	for g := 0; g < s.nw; g++ {
		s.wg.Add(1)
		go func(g int) {
			defer s.wg.Done()
			sc := &streamScratch{codes: make([][]int64, len(keyIdx))}
			for r := range s.queues[g] {
				if r.wide {
					s.hparts[g].processRows(r, sc, int(r.starts[g]), int(r.starts[g+1]))
				} else {
					for b := g; b < s.p; b += s.nw {
						if r.starts[b+1] > r.starts[b] {
							s.workers[b].process(r, sc)
						}
					}
				}
				if r.refs.Add(-1) == 0 {
					s.release(r)
				}
			}
		}(g)
	}
	return s, nil
}

// release is what happens to a morsel once every shard has folded it: with a
// distinct count its rows' groups are known and the dealers take it; without,
// its buffers go back.
func (s *StreamingAggregator) release(r *Routed) {
	if s.dealt != nil {
		s.dealQ <- r
		return
	}
	r.recycle()
}

// shardsPerWorker is how many hash shards each goroutine holds. The rows of a
// morsel are cheap to fold in, but a group's DISTINCT set or collected values
// are finished after the last row, and with fewer groups than a few per core
// the shard that drew the most of them finishes alone. Finer shards, finished
// from one queue, spread that tail.
const shardsPerWorker = 4

// maxShards is the most shards Prepare can deal to: a row's shard is a uint16.
const maxShards = 1 << 16

// streamScratch is one goroutine's buffers, shared by the shards it folds.
type streamScratch struct {
	codes   [][]int64
	nullbuf []uint64
	memos   [][]int32 // per key column: a batch's local ids to this shard's codes
}

// memo is column k's local-to-code map, cleared, for a dictionary of n keys.
func (sc *streamScratch) memo(k, n int) []int32 {
	for len(sc.memos) <= k {
		sc.memos = append(sc.memos, nil)
	}
	if cap(sc.memos[k]) < n {
		sc.memos[k] = make([]int32, n)
	}
	m := sc.memos[k][:n]
	clear(m)
	return m
}

const midnight = 86_400_000_000

// codeFixed is code for a stored key column: local ids by value.
func (t *localTable) codeFixed(d frame.ColumnData, n int) (local []int32, dict []int64) {
	const mask = 2*localMax - 1
	clear(t.ids[:])
	local = getBuf[int32](&u32Pool, n)
	dict = make([]int64, 0, 64)
	for i := 0; i < n; i++ {
		if isNull(d.Nulls, i) {
			local[i] = -1
			continue
		}
		v := d.Fixed[i]
		at := (mix(v) * 0x9e3779b97f4a7c15) >> (64 - 13)
		for {
			id := t.ids[at]
			if id == 0 {
				if len(dict) == localMax {
					putBuf(&u32Pool, local)
					return nil, nil
				}
				dict = append(dict, v)
				t.ids[at] = int32(len(dict))    // #nosec G115 -- len(dict) <= localMax (4096), checked just above
				local[i] = int32(len(dict) - 1) // #nosec G115 -- len(dict) <= localMax (4096), checked just above
				break
			}
			if dict[id-1] == v {
				local[i] = id - 1
				break
			}
			at = (at + 1) & mask
		}
	}
	return local, dict
}

// codeWide writes the rows' keys as the shared dictionary's codes into dst
// (0 a null). The morsel's local ids are resolved to codes once, by the first
// partition to fold it, under wideMu; every partition then reads the table.
func (s *StreamingAggregator) codeWide(r *Routed, rows []int32, dst []int64, sc *streamScratch) {
	r.wideOnce.Do(func() {
		wd := s.wide
		s.wideMu.Lock()
		defer s.wideMu.Unlock()
		if wd.stab[0] != nil {
			dict, dh := r.dict[0], r.dhash[0]
			r.wideCodes = make([]int32, len(dict))
			for l, str := range dict {
				id, created := wd.stab[0].id(str, dh[l], int32(len(wd.strs[0]))) // #nosec G115 -- shared dictionary of distinct keys, at most the rows fed, which FeedPrepared caps at MaxInt32
				if created {
					wd.strs[0] = append(wd.strs[0], str)
				}
				r.wideCodes[l] = id + 1
			}
			return
		}
		dict := r.fdict[0]
		r.wideCodes = make([]int32, len(dict))
		for l, v := range dict {
			id, created := wd.ftab[0].id(v, int32(len(wd.fixs[0]))) // #nosec G115 -- shared dictionary of distinct keys, at most the rows fed, which FeedPrepared caps at MaxInt32
			if created {
				wd.fixs[0] = append(wd.fixs[0], v)
			}
			r.wideCodes[l] = id + 1
		}
	})
	lc, codes := r.local[0], r.wideCodes
	for _, i := range rows {
		if l := lc[i]; l < 0 {
			dst[i] = 0
		} else {
			dst[i] = int64(codes[l])
		}
	}
}

// mergeHorizontal folds the horizontal partitions' groups into the shards
// their keys hash to, once the input is closed: each shared code is decoded,
// coded again by its shard's dictionary, and the partitions' accumulators
// merged into it (exact for every accumulator a horizontal grouping has).
// The dealt distinct count is told where each code went.
func (s *StreamingAggregator) mergeHorizontal() {
	s.hmerged.Do(func() {
		if len(s.hparts) == 0 {
			return
		}
		wd := s.wide
		codes := max(len(wd.strs[0]), len(wd.fixs[0])) + 1
		remap := make([]int64, codes)
		for c := range remap {
			remap[c] = -1
		}
		for _, hp := range s.hparts {
			for hg := range hp.pt.keys {
				code := int(hp.pt.keys[hg])
				if hp.pt.keyNull[hg] {
					code = 0
				}
				row := hp.pt.firstRow[hg]
				if remap[code] < 0 {
					var b int
					var gid int32
					var h uint64
					if code != 0 {
						if wd.stab[0] != nil {
							h = maphash.String(dictSeed, wd.strs[0][code-1])
						} else {
							h = mix(wd.fixs[0][code-1])
						}
					}
					b = int(((h >> 32) * uint64(s.p)) >> 32) // #nosec G115 -- (h>>32)*p>>32 < p, the shard count, so it fits int
					if s.raw {
						var k int64
						if code != 0 {
							k = wd.fixs[0][code-1]
						}
						gid = s.workers[b].pt.add(k, code == 0, row)
					} else {
						gid = s.workers[b].adopt(wd, []int64{int64(code)}, row)
					}
					remap[code] = int64(b)<<32 | int64(gid)
				}
				x := remap[code]
				w, gid := s.workers[x>>32], int32(x&0xffffffff) // #nosec G115 -- the low 32 bits of remap hold an int32 group id returned by pt.add or adopt
				if row < w.pt.firstRow[gid] {
					w.pt.firstRow[gid] = row
				}
				for i, a := range w.pt.accs {
					a.merge(int(gid), hp.pt.accs[i], hg)
				}
				w.rows += hp.rows / max(len(hp.pt.keys), 1)
			}
		}
		if s.dealt != nil {
			s.dealt.remap = remap
			s.dealt.mixed = s.sawSharded.Load()
		}
	})
}

// shardOf is the shard a key hashes to, as Prepare hashes it: the key is
// given as a horizontal partition's codes (0 a null).
func (s *StreamingAggregator) shardOf(hp *streamWorker, codes []int64) int {
	var hash uint64
	for k, c := range codes {
		var h uint64
		if c != 0 {
			if hp.stab[k] != nil {
				h = maphash.String(dictSeed, hp.strs[k][c-1])
			} else {
				h = mix(hp.fixs[k][c-1])
			}
		}
		switch {
		case len(codes) == 1:
			hash = h
		case k == 0 && hp.stab[k] != nil:
			hash = mix(int64(h))
		case k == 0:
			hash = h
		default:
			hash = mix(int64(hash ^ h)) // #nosec G115 -- hash bits reinterpreted as int64 to feed mix; no magnitude, wrapping is intended
		}
	}
	return int(((hash >> 32) * uint64(s.p)) >> 32) // #nosec G115 -- (hash>>32)*p>>32 < p, the shard count, so it fits int
}

// adopt codes a key given as another worker's codes into this shard's
// dictionaries and returns its group, creating it if need be.
func (w *streamWorker) adopt(hp *streamWorker, codes []int64, row int32) int32 {
	var acc int64
	for k, c := range codes {
		var code int64
		if c != 0 {
			if tab := w.stab[k]; tab != nil {
				str := hp.strs[k][c-1]
				id, created := tab.id(str, maphash.String(dictSeed, str), int32(len(w.strs[k]))) // #nosec G115 -- distinct keys this shard has seen, at most the rows fed, which FeedPrepared caps at MaxInt32
				if created {
					w.strs[k] = append(w.strs[k], str)
				}
				code = int64(id) + 1
			} else {
				v := hp.fixs[k][c-1]
				id, created := w.ftab[k].id(v, int32(len(w.fixs[k]))) // #nosec G115 -- distinct keys this shard has seen, at most the rows fed, which FeedPrepared caps at MaxInt32
				if created {
					w.fixs[k] = append(w.fixs[k], v)
				}
				code = int64(id) + 1
			}
		}
		if k == 0 {
			acc = code
			continue
		}
		lv := w.levels[k-1]
		pair := acc<<32 | code
		id, created := lv.t.id(pair, int32(len(lv.uniq))) // #nosec G115 -- distinct keys this shard has seen, at most the rows fed, which FeedPrepared caps at MaxInt32
		if created {
			lv.uniq = append(lv.uniq, pair)
		}
		acc = int64(id) + 1
	}
	if len(codes) == 1 {
		return w.pt.add(acc, acc == 0, row)
	}
	return w.pt.add(acc, false, row)
}

// Prepare hashes and deals out one batch. It is safe to call from several
// goroutines at once; only Feed has an order.
func (s *StreamingAggregator) Prepare(batch *frame.Frame) (*Routed, error) {
	if batch.NumCols() != len(s.in) {
		return nil, fmt.Errorf("aggregate: batch has %d columns, the schema %d", batch.NumCols(), len(s.in))
	}
	n := batch.NumRows()
	// Rows are numbered by int32 from here on (perm, starts, the groups'
	// first rows); FeedPrepared bounds the running total the same way.
	if int64(n) > math.MaxInt32 {
		return nil, fmt.Errorf("aggregate: a batch of %d rows, more than %d", n, math.MaxInt32)
	}
	r := &Routed{n: n, keys: make([]frame.ColumnData, len(s.keyIdx)), hashes: make([][]uint64, len(s.keyIdx))}
	if s.dealt != nil {
		r.gids = getBuf[int32](&u32Pool, n)
	}
	// The keys are coded to local ids where a column has few of them: the
	// shards code faster from them, and a morsel whose every key column has
	// few may go wide (below).
	r.local = make([][]int32, len(s.keyIdx))
	r.dict = make([][]string, len(s.keyIdx))
	r.fdict = make([][]int64, len(s.keyIdx))
	r.dhash = make([][]uint64, len(s.keyIdx))
	few := s.horizontal
	check := func(c *frame.Column, want frame.Kind) error {
		if !c.Uniform() || c.Kind() != want {
			return ErrNotStreamable
		}
		return nil
	}
	// One key column's rows are dealt out straight from its hashes; several
	// are folded into one hash per row first.
	var hash []uint64
	if len(s.keyIdx) > 1 {
		hash = getBuf[uint64](&u64Pool, n)
		defer putBuf(&u64Pool, hash)
	}
	part := getBuf[uint16](&u16Pool, n)
	defer putBuf(&u16Pool, part)
	p := uint64(s.p) // #nosec G115 -- s.p is workers*shardsPerWorker, positive
	counts := make([]int32, s.p+1)
	for k, ki := range s.keyIdx {
		col := batch.Col(ki)
		if err := check(col, s.in[ki].Kind); err != nil {
			return nil, err
		}
		d := padNulls(col.Data(), n)
		switch d.Kind {
		case frame.KindString:
			h := getBuf[uint64](&u64Pool, n)
			for i := 0; i < n; i++ {
				if !isNull(d.Nulls, i) {
					h[i] = maphash.String(dictSeed, d.Text[i])
				} else {
					h[i] = 0
				}
			}
			r.hashes[k] = h
			lt, _ := localPool.Get().(*localTable)
			if lt == nil {
				lt = &localTable{}
			}
			r.local[k], r.dict[k], r.dhash[k] = lt.code(d, h, n)
			localPool.Put(lt)
			few = few && r.local[k] != nil
			if hash == nil {
				for i, hv := range h {
					b := uint16(((hv >> 32) * p) >> 32) // #nosec G115 -- (h>>32)*p>>32 < p, and NewStreamingAggregator refuses p over 1<<16, so it fits uint16
					part[i] = b
					counts[b+1]++
				}
			} else {
				combineHash(hash, h, k)
			}
		default:
			if d.Kind == frame.KindDate {
				// A date groups by its day. Stored values that are not
				// midnights are the frame path's row path's business (it
				// groups by the rendered day and keeps the first raw
				// value), so the batch is refused and the caller falls back.
				for i := 0; i < n; i++ {
					if !isNull(d.Nulls, i) && d.Fixed[i]%midnight != 0 {
						return nil, ErrNotStreamable
					}
				}
			}
			lt, _ := localPool.Get().(*localTable)
			if lt == nil {
				lt = &localTable{}
			}
			r.local[k], r.fdict[k] = lt.codeFixed(d, n)
			localPool.Put(lt)
			few = few && r.local[k] != nil
			if hash == nil {
				for i := 0; i < n; i++ {
					var hv uint64
					if !isNull(d.Nulls, i) {
						hv = mix(d.Fixed[i])
					}
					b := uint16(((hv >> 32) * p) >> 32) // #nosec G115 -- (h>>32)*p>>32 < p, and NewStreamingAggregator refuses p over 1<<16, so it fits uint16
					part[i] = b
					counts[b+1]++
				}
			} else {
				combineFixed(hash, d, n, k)
			}
		}
		r.keys[k] = d
	}
	r.cols = make([]frame.ColumnData, len(s.plan.slots))
	for i, sl := range s.plan.slots {
		col := batch.Col(sl.frameCol)
		if err := check(col, s.in[sl.frameCol].Kind); err != nil {
			return nil, err
		}
		r.cols[i] = padNulls(col.Data(), n)
	}

	if few && n >= s.nw {
		// Wide: a slice of rows per goroutine, in row order.
		r.wide, r.tagBase = true, s.p
		wideBatches.Add(1)
		s.sawWide.Store(true)
		r.starts = make([]int32, s.nw+1)
		for g := 1; g <= s.nw; g++ {
			r.starts[g] = int32(n * g / s.nw) // #nosec G115 -- n*g/nw <= n, and Prepare refuses a batch over MaxInt32 rows
		}
		r.perm = getBuf[int32](&u32Pool, n)
		for i := range r.perm {
			r.perm[i] = int32(i)
		}
		return r, nil
	}
	if hash != nil {
		for i := 0; i < n; i++ {
			b := uint16(((hash[i] >> 32) * p) >> 32) // #nosec G115 -- (h>>32)*p>>32 < p, and NewStreamingAggregator refuses p over 1<<16, so it fits uint16
			part[i] = b
			counts[b+1]++
		}
	}
	for b := 0; b < s.p; b++ {
		counts[b+1] += counts[b]
	}
	r.starts = append([]int32(nil), counts...)
	r.perm = getBuf[int32](&u32Pool, n)
	for i := 0; i < n; i++ {
		b := part[i]
		r.perm[counts[b]] = int32(i)
		counts[b]++
	}
	s.sawSharded.Store(true)
	return r, nil
}

// combineFixed folds a stored-int64 key column into the row hashes; the first
// column sets them, later ones mix in.
func combineFixed(hash []uint64, d frame.ColumnData, n, k int) {
	for i := 0; i < n; i++ {
		var h uint64
		if !isNull(d.Nulls, i) {
			h = mix(d.Fixed[i])
		}
		if k == 0 {
			hash[i] = h
		} else {
			hash[i] = mix(int64(hash[i] ^ h)) // #nosec G115 -- hash bits reinterpreted as int64 to feed mix; no magnitude, wrapping is intended
		}
	}
}

func combineHash(hash, h []uint64, k int) {
	for i := range hash {
		if k == 0 {
			hash[i] = mix(int64(h[i])) // #nosec G115 -- hash bits reinterpreted as int64 to feed mix; no magnitude, wrapping is intended
		} else {
			hash[i] = mix(int64(hash[i] ^ h[i])) // #nosec G115 -- hash bits reinterpreted as int64 to feed mix; no magnitude, wrapping is intended
		}
	}
}

// Feed prepares and feeds one batch. Batches must be fed in row order, one at
// a time.
func (s *StreamingAggregator) Feed(batch *frame.Frame) error {
	r, err := s.Prepare(batch)
	if err != nil {
		return err
	}
	return s.FeedPrepared(r)
}

// FeedPrepared hands a prepared batch to the partitions' workers. It blocks
// when they are behind, which is the bound on what is held in flight.
func (s *StreamingAggregator) FeedPrepared(r *Routed) error {
	if s.closed {
		return fmt.Errorf("aggregate: fed after Finish")
	}
	if s.rows+int64(r.n) > math.MaxInt32 {
		return fmt.Errorf("aggregate: more than %d rows", math.MaxInt32)
	}
	r.base = int32(s.rows) // #nosec G115 -- s.rows+r.n <= MaxInt32, checked on the line above
	s.rows += int64(r.n)
	var to []int
	for g := 0; g < s.nw; g++ {
		if r.wide {
			if r.starts[g+1] > r.starts[g] {
				to = append(to, g)
			}
			continue
		}
		for b := g; b < s.p; b += s.nw {
			if r.starts[b+1] > r.starts[b] {
				to = append(to, g)
				break
			}
		}
	}
	r.refs.Store(int32(len(to))) // #nosec G115 -- len(to) <= s.nw, the worker count, which NewStreamingAggregator bounds by 1<<16 shards
	if len(to) == 0 {
		r.recycle()
	}
	for _, g := range to {
		s.queues[g] <- r
	}
	return nil
}

// Close abandons the aggregation, releasing the workers. Finish does the same
// after producing its answer; calling either more than once is harmless.
func (s *StreamingAggregator) Close() {
	if s.closed {
		return
	}
	s.closed = true
	for _, q := range s.queues {
		close(q)
	}
	s.wg.Wait()
	if s.dealt != nil {
		close(s.dealQ)
		s.dealWg.Wait()
	}
}

// Finish ends the input and returns the grouped frame: groups in the order
// their first rows were fed, columns as Apply would give them.
func (s *StreamingAggregator) Finish() (*frame.Frame, error) {
	s.Close()
	s.mergeHorizontal()
	s.finishShards()
	parts := make([]*partition, s.p)
	total := 0
	for b, w := range s.workers {
		parts[b] = w.pt
		total += len(w.pt.keys)
	}
	if total == 0 {
		return frame.New(s.fields), nil
	}
	var order []ref
	switch {
	case s.sawWide.Load():
		// The merge appended groups to the shards out of first-row order,
		// so the heap merge's assumption does not hold; sort.
		for b, pt := range parts {
			for g := range pt.keys {
				order = append(order, ref{int32(b), int32(g), pt.firstRow[g]})
			}
		}
		sort.SliceStable(order, func(i, j int) bool { return order[i].row < order[j].row })
	case s.p > 1:
		order = mergeByRow(parts)
	default:
		for g := range parts[0].keys {
			order = append(order, ref{0, int32(g), parts[0].firstRow[g]})
		}
	}
	out := frame.NewSized(s.fields, len(order))
	vals := make([]int64, len(order))
	nulls := make([]bool, len(order))
	s.emitKeys(out, order)
	if err := emitSpecs(out, parts, order, s.plan, s.specs, s.in, s.fields, s.specIdx, len(s.keyIdx), vals, nulls); err != nil {
		return nil, err
	}
	return out, nil
}

// Fields is the schema of the grouped output.
func (s *StreamingAggregator) Fields() []frame.Field { return s.fields }

// FinishStream ends the input and yields the grouped rows a partition at a
// time, in partition order, each partition's groups in the order their first
// rows were fed, as soon as that partition's whole-group accumulators have
// run. Finish gives the same rows merged into one frame ordered by first row
// across partitions; a consumer that writes a table takes this form, because
// a table has no row order and the write then overlaps the finishing, which
// for a wide aggregate (median, percentile_approx, listagg over five million
// rows) is a quarter of the run and ends with one wide column's encode.
// The order of the whole depends on the partition count, so two machines may
// write the same rows in a different order; the rows, and the order within
// a partition, are deterministic.
func (s *StreamingAggregator) FinishStream() frame.Stream {
	return func(yield func(*frame.Frame, error) bool) {
		s.Close()
		s.mergeHorizontal()
		parts := make([]*partition, len(s.workers))
		for b, w := range s.workers {
			parts[b] = w.pt
		}
		done, wg := s.startFinish()
		defer wg.Wait() // a consumer that stops early still lets the pool end
		for b, pt := range parts {
			<-done[b]
			if len(pt.keys) == 0 {
				continue
			}
			order := make([]ref, len(pt.keys))
			for g := range pt.keys {
				order[g] = ref{int32(b), int32(g), pt.firstRow[g]}
			}
			if s.sawWide.Load() {
				sort.SliceStable(order, func(i, j int) bool { return order[i].row < order[j].row })
			}
			out := frame.NewSized(s.fields, len(order))
			vals := make([]int64, len(order))
			nulls := make([]bool, len(order))
			s.emitKeys(out, order)
			if err := emitSpecs(out, parts, order, s.plan, s.specs, s.in, s.fields, s.specIdx, len(s.keyIdx), vals, nulls); err != nil {
				yield(nil, err)
				return
			}
			if !yield(out, nil) {
				return
			}
		}
	}
}

// finishShards runs the accumulators that answer from a whole group, a shard
// at a time on the pool, largest first so the last to finish is a small one.
func (s *StreamingAggregator) finishShards() {
	_, wg := s.startFinish()
	wg.Wait()
}

// startFinish is finishShards on the pool, returning a channel per worker
// that is closed when that worker's shard is finished, and the group to wait
// on for all of them.
func (s *StreamingAggregator) startFinish() ([]chan struct{}, *sync.WaitGroup) {
	done := make([]chan struct{}, len(s.workers))
	for i := range done {
		done[i] = make(chan struct{})
	}
	order := make([]int, len(s.workers))
	for i := range order {
		order[i] = i
	}
	sort.SliceStable(order, func(i, j int) bool { return s.workers[order[i]].rows > s.workers[order[j]].rows })
	var next atomic.Int64
	wg := &sync.WaitGroup{}
	for g := 0; g < s.nw; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := int(next.Add(1) - 1)
				if i >= len(order) {
					return
				}
				w := order[i]
				s.workers[w].pt.finish()
				close(done[w])
			}
		}()
	}
	return done, wg
}

// emitKeys writes the key columns: each group's key is decoded by the worker
// that holds it.
func (s *StreamingAggregator) emitKeys(out *frame.Frame, order []ref) {
	nk := len(s.keyIdx)
	fixed := make([][]int64, nk)
	text := make([][]string, nk)
	null := make([][]bool, nk)
	for k := range fixed {
		null[k] = make([]bool, len(order))
		if s.in[s.keyIdx[k]].Kind == frame.KindString {
			text[k] = make([]string, len(order))
		} else {
			fixed[k] = make([]int64, len(order))
		}
	}
	codes := make([]int64, nk)
	for i, r := range order {
		w := s.workers[r.part]
		if s.raw {
			fixed[0][i], null[0][i] = w.pt.keys[r.gid], w.pt.keyNull[r.gid]
			continue
		}
		w.decode(int(r.gid), codes)
		for k := 0; k < nk; k++ {
			if codes[k] == 0 {
				null[k][i] = true
				continue
			}
			if text[k] != nil {
				text[k][i] = w.strs[k][codes[k]-1]
			} else {
				fixed[k][i] = w.fixs[k][codes[k]-1]
			}
		}
	}
	for k := 0; k < nk; k++ {
		nulls := null[k]
		isNull := func(i int) bool { return nulls[i] }
		if text[k] != nil {
			out.Col(k).AppendText(text[k], isNull)
		} else {
			out.Col(k).AppendFixed(fixed[k], isNull)
		}
	}
}
