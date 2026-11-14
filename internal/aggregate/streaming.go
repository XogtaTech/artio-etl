package aggregate

import (
	"fmt"
	"hash/maphash"
	"math"
	"os"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/xogtatech/snook-etl/internal/frame"
	"github.com/xogtatech/snook-etl/internal/memory"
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

// horizontalWhen is SNOOK_AGG_HORIZONTAL: "never" keeps every morsel on its
// key's shard, for measurement and the tests. wideBatches counts the morsels
// dealt out by row range.
var (
	horizontalWhen = os.Getenv("SNOOK_AGG_HORIZONTAL")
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
				t.ids[at] = int32(len(dict))
				local[i] = int32(len(dict) - 1)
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
				t.ids[at] = int32(len(dict))
				local[i] = int32(len(dict) - 1)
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
				id, created := wd.stab[0].id(str, dh[l], int32(len(wd.strs[0])))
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
			id, created := wd.ftab[0].id(v, int32(len(wd.fixs[0])))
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
					b = int(((h >> 32) * uint64(s.p)) >> 32)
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
				w, gid := s.workers[x>>32], int32(x&0xffffffff)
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
			hash = mix(int64(hash ^ h))
		}
	}
	return int(((hash >> 32) * uint64(s.p)) >> 32)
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
				id, created := tab.id(str, maphash.String(dictSeed, str), int32(len(w.strs[k])))
				if created {
					w.strs[k] = append(w.strs[k], str)
				}
				code = int64(id) + 1
			} else {
				v := hp.fixs[k][c-1]
				id, created := w.ftab[k].id(v, int32(len(w.fixs[k])))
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
		id, created := lv.t.id(pair, int32(len(lv.uniq)))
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
	p := uint64(s.p)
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
					b := uint16(((hv >> 32) * p) >> 32)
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
					b := uint16(((hv >> 32) * p) >> 32)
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
			r.starts[g] = int32(n * g / s.nw)
		}
		r.perm = getBuf[int32](&u32Pool, n)
		for i := range r.perm {
			r.perm[i] = int32(i)
		}
		return r, nil
	}
	if hash != nil {
		for i := 0; i < n; i++ {
			b := uint16(((hash[i] >> 32) * p) >> 32)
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
			hash[i] = mix(int64(hash[i] ^ h))
		}
	}
}

func combineHash(hash, h []uint64, k int) {
	for i := range hash {
		if k == 0 {
			hash[i] = mix(int64(h[i]))
		} else {
			hash[i] = mix(int64(hash[i] ^ h[i]))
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
	r.base = int32(s.rows)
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
	r.refs.Store(int32(len(to)))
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
					id, created := tab.id(dict[l], dh[l], int32(len(w.strs[k])))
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
			id, created := tab.id(str, hs[i], int32(len(w.strs[k])))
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
				id, created := tab.id(dict[l], int32(len(w.fixs[k])))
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
		id, created := tab.id(v, int32(len(w.fixs[k])))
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
				bits[i>>6] |= 1 << (uint(i) & 63)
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
			id, created := lv.t.id(pair, int32(len(lv.uniq)))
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
				bits[i>>6] |= 1 << (uint(i) & 63)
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

// bucketedDistinct swaps the gathering accumulator of a column whose every
// aggregate is a distinct count for distinctBuckets.
func (pl *vecPlan) bucketedDistinct() {
	for i := range pl.exts {
		gd := pl.exts[i].gather
		if gd == nil || len(gd.subs) == 0 {
			continue
		}
		all := true
		for _, sg := range gd.subs {
			if sg.fn != "count" && sg.fn != "approx_count_distinct" {
				all = false
			}
		}
		if !all {
			continue
		}
		pl.dealt = append(pl.dealt, dealtSpec{ext: i, slot: gd.slot, text: gd.text, float: gd.subs[0].float})
		pl.exts[i].gather = nil
		pl.exts[i].build = func(int) extAcc { return &distinctBuckets{} }
	}
}

// distinctBuckets is count(DISTINCT x) for the streaming path: a shard's view
// of one dealt distinct count (distinctDealt), which does the work.
//
// A distinct count has no order to keep, so unlike the gathering accumulator
// it need not put a group's values together, and unlike the sums it need not
// stay on the group's shard: a key hashes to one shard so that a float sum
// adds in row order, and sixteen keys keep sixteen workers busy, but a pair
// (group, value) can be dealt to any core as long as every copy of the same
// pair meets in one table at the end. So the shard does only what it alone
// can, resolving a row to its group, and writes the group where a dealer can
// read it (partition.sink); once every shard has folded a morsel, one of the
// dealing goroutines appends each (group, value) pair to the bucket its hash
// names, in its own buckets, over the morsel's rows in order. At the end the
// same bucket of every dealer is deduplicated in one table small enough for
// the cache and its new pairs counted to their groups; the buckets are
// independent, so they run on every core however few groups there are. The
// count is exact.
type distinctBuckets struct {
	extBase
	shared *distinctDealt
	spec   int
	shard  int
}

func (a *distinctBuckets) grow()                                           {}
func (a *distinctBuckets) shape(int) outShape                              { return outFixed }
func (a *distinctBuckets) accumulate([]frame.ColumnData, []int32, []int32) {}
func (a *distinctBuckets) finish(int)                                      { a.shared.finish() }
func (a *distinctBuckets) fixed(_, g int) (int64, bool) {
	return a.shared.count(a.spec, a.shard, g), false
}

const (
	distinctBucketBits  = 6
	distinctBucketCount = 1 << distinctBucketBits
	distinctSubBits     = 8
	distinctSubCount    = 1 << distinctSubBits
	// distinctSubMin is the bucket size past which it is dealt into
	// sub-buckets before deduplication: a table of twice this many slots is
	// about a megabyte, and a bucket's table past that is not in any cache
	// (8 of the 13 seconds of explode_agg's distinct count at 50M rows on 48
	// threads were the probe's first load before this).
	distinctSubMin = 1 << 15
	distinctSalt   = 0x9e3779b97f4a7c15
)

// distinctDealt is the grouping's distinct counts, dealt and counted.
type distinctDealt struct {
	s       *StreamingAggregator
	specs   []dealtSpec
	dealers []*dealer
	once    sync.Once
	off     []int     // each shard's first global group index
	counts  [][]int64 // per spec, by global group index
	// remap is each shared wide code as the shard and group it was merged
	// into (shard<<32 | gid), set by mergeHorizontal; mixed says sharded
	// morsels were seen too, so a group may carry both tags.
	remap []int64
	mixed bool
}

// dealer is one dealing goroutine's buckets, per spec.
type dealer struct {
	specs []dealtSpec
	bufs  [][distinctBucketCount]dealBuf
}

func newDistinctDealt(s *StreamingAggregator, specs []dealtSpec, nw int) *distinctDealt {
	d := &distinctDealt{s: s, specs: specs}
	for g := 0; g < nw; g++ {
		d.dealers = append(d.dealers, &dealer{specs: specs, bufs: make([][distinctBucketCount]dealBuf, len(specs))})
	}
	return d
}

// pairHash is the hash of a (group, value) pair: its top bits name the bucket,
// the bits below those the sub-bucket, its low bits the table slot.
func pairHash(g int64, x int64) uint64 { return mix(x + int64(uint64(g)*distinctSalt)) }

// deal appends every non-null value of the morsel, with its row's group, to
// the bucket the pair's hash names, a shard's rows at a time (the rows of a
// shard are in row order, and their groups lie together).
func (d *dealer) deal(r *Routed) {
	for si, sp := range d.specs {
		col := r.cols[sp.slot]
		nulls := col.Nulls
		bufs := &d.bufs[si]
		for b := 0; b+1 < len(r.starts); b++ {
			rows := r.perm[r.starts[b]:r.starts[b+1]]
			gs := r.gids[r.starts[b]:r.starts[b+1]]
			// A sharded morsel's rows are tagged by their shard; a wide one's
			// all by the shared code space, whichever partition folded them.
			tag := int64(b) << 32
			if r.wide {
				tag = int64(r.tagBase) << 32
			}
			if sp.text {
				for j, i := range rows {
					if nulls[i>>6]&(1<<(uint(i)&63)) != 0 {
						continue
					}
					g, str := tag|int64(gs[j]), col.Text[i]
					h := pairHash(g, int64(maphash.String(dictSeed, str)))
					bufs[h>>(64-distinctBucketBits)].addText(g, str, h)
				}
				continue
			}
			for j, i := range rows {
				if nulls[i>>6]&(1<<(uint(i)&63)) != 0 {
					continue
				}
				g, x := tag|int64(gs[j]), keyBits(sp.float, col.Fixed[i])
				bufs[pairHash(g, x)>>(64-distinctBucketBits)].addFixed(g, x)
			}
		}
	}
}

// rebase moves every wide-tagged pair of spec si into the bucket its final
// (shard) tag names, compacting the shard-tagged pairs in place.
func (dl *dealer) rebase(si int, text bool, p int, remap []int64) {
	var moved [distinctBucketCount]dealBuf
	bufs := &dl.bufs[si]
	for b := range bufs {
		pb := &bufs[b]
		kept := 0
		for c, gs := range pb.gid {
			w := 0
			for i, g := range gs {
				if int(g>>32) >= p {
					x := remap[int(g&0xffffffff)]
					if text {
						h := pairHash(x, int64(maphash.String(dictSeed, pb.tx[c][i])))
						moved[h>>(64-distinctBucketBits)].addText(x, pb.tx[c][i], h)
					} else {
						moved[pairHash(x, pb.fx[c][i])>>(64-distinctBucketBits)].addFixed(x, pb.fx[c][i])
					}
					continue
				}
				gs[w] = g
				if text {
					pb.tx[c][w], pb.hs[c][w] = pb.tx[c][i], pb.hs[c][i]
				} else {
					pb.fx[c][w] = pb.fx[c][i]
				}
				w++
			}
			pb.gid[c] = gs[:w]
			if text {
				pb.tx[c], pb.hs[c] = pb.tx[c][:w], pb.hs[c][:w]
			} else {
				pb.fx[c] = pb.fx[c][:w]
			}
			kept += w
		}
		pb.n = kept
	}
	for b := range moved {
		m := &moved[b]
		m.done()
		if m.n == 0 {
			continue
		}
		pb := &bufs[b]
		pb.gid = append(pb.gid, m.gid...)
		if text {
			pb.tx = append(pb.tx, m.tx...)
			pb.hs = append(pb.hs, m.hs...)
		} else {
			pb.fx = append(pb.fx, m.fx...)
		}
		pb.n += m.n
	}
}

// count is group g of shard shard's distinct count for spec.
func (d *distinctDealt) count(spec, shard, g int) int64 {
	return d.counts[spec][d.off[shard]+g]
}

// finish counts every bucket's distinct pairs to their groups, once.
func (d *distinctDealt) finish() {
	d.once.Do(func() {
		// The morsels the dealers read are garbage by now, and the tables
		// the buckets are counted in are about to be allocated: collect
		// between the two, so the run's peak is one of them, not both.
		memory.Reclaim()
		d.off = make([]int, len(d.s.workers)+1)
		for b, w := range d.s.workers {
			d.off[b+1] = d.off[b] + len(w.pt.keys)
		}
		groups := d.off[len(d.s.workers)]
		d.counts = make([][]int64, len(d.specs))
		for si := range d.specs {
			d.counts[si] = make([]int64, groups)
			d.finishSpec(si, groups)
		}
	})
}

func (d *distinctDealt) finishSpec(si int, groups int) {
	text := d.specs[si].text
	for _, dl := range d.dealers {
		for b := range dl.bufs[si] {
			dl.bufs[si][b].done()
		}
	}
	if d.remap != nil && d.mixed {
		// A group's pairs from wide morsels carry the shared wide code, from
		// sharded morsels its shard's tag; the same pair under two tags would
		// be two. Every wide-tagged pair is re-dealt under the shard tag its
		// code was merged into, so copies meet in one bucket.
		p := len(d.s.workers)
		var wg sync.WaitGroup
		for _, dl := range d.dealers {
			wg.Add(1)
			go func(dl *dealer) {
				defer wg.Done()
				dl.rebase(si, text, p, d.remap)
			}(dl)
		}
		wg.Wait()
	}
	total := 0
	for _, dl := range d.dealers {
		for b := range dl.bufs[si] {
			total += dl.bufs[si][b].n
		}
	}
	// With a few groups a bucket's counts are a small dense array of its own,
	// and the buckets run side by side; with many, a bucket adds to the shared
	// counts and the buckets run one after another.
	parallel := groups <= 4096 && total >= parallelRun
	var local [][]int64
	if parallel {
		local = make([][]int64, distinctBucketCount)
	}
	var pool sync.Pool
	one := func(b int) {
		set, _ := pool.Get().(*pairSet)
		if set == nil {
			set = &pairSet{}
		}
		defer pool.Put(set)
		dd := dedupe{set: set, counts: d.counts[si], off: d.off, p: len(d.s.workers), remap: d.remap}
		if parallel {
			local[b] = make([]int64, groups)
			dd.counts = local[b]
		}
		n := 0
		for _, dl := range d.dealers {
			n += dl.bufs[si][b].n
		}
		if n > distinctSubMin {
			set.deal(d.dealers, si, b, text, n)
			for sb := 0; sb < distinctSubCount; sb++ {
				lo, hi := set.subAt[sb], set.subAt[sb+1]
				set.begin(hi-lo, text)
				if text {
					for i := lo; i < hi; i++ {
						dd.text(set.subG[i], set.subH[i], set.subT[i])
					}
				} else {
					for i := lo; i < hi; i++ {
						dd.fixed(set.subG[i], set.subX[i])
					}
				}
			}
			// the strings are the batches'; let the sub-buckets drop them
			clear(set.subT)
		} else {
			set.begin(n, text)
			for _, dl := range d.dealers {
				pb := &dl.bufs[si][b]
				for c, gs := range pb.gid {
					if text {
						hs, ts := pb.hs[c], pb.tx[c]
						for i, g := range gs {
							dd.text(g, hs[i], ts[i])
						}
					} else {
						xs := pb.fx[c]
						for i, g := range gs {
							dd.fixed(g, xs[i])
						}
					}
					pb.release(c)
				}
			}
		}
		for _, dl := range d.dealers {
			dl.bufs[si][b].reset(text)
		}
	}
	if parallel {
		runBuckets(distinctBucketCount, total, one)
		for _, l := range local {
			for g, c := range l {
				d.counts[si][g] += c
			}
		}
		return
	}
	for b := 0; b < distinctBucketCount; b++ {
		one(b)
	}
}

// pairSet is an open-addressing set of (group, value) pairs, emptied by a
// stamp so a bucket costs nothing to start, with the sub-buckets a large
// bucket is dealt into first.
type pairSet struct {
	gid   []int64
	stamp []uint32
	fx    []int64
	tx    []string
	epoch uint32
	mask  uint64

	// the sub-buckets a large bucket is dealt into (deal): one flat array
	// per column, sub-bucket sb being [subAt[sb], subAt[sb+1])
	subAt [distinctSubCount + 1]int
	subG  []int64
	subX  []int64
	subT  []string
	subH  []uint64
}

func (s *pairSet) begin(n int, text bool) {
	c := 16
	for c < 2*n {
		c <<= 1
	}
	if c > len(s.gid) {
		s.gid, s.stamp, s.epoch = make([]int64, c), make([]uint32, c), 0
		if text {
			s.tx = make([]string, c)
		} else {
			s.fx = make([]int64, c)
		}
	}
	if text && len(s.tx) < c {
		s.tx = make([]string, len(s.gid))
	}
	if !text && len(s.fx) < c {
		s.fx = make([]int64, len(s.gid))
	}
	s.mask = uint64(c - 1)
	s.epoch++
	if s.epoch == 0 {
		clear(s.stamp)
		s.epoch = 1
	}
}

// deal moves bucket b of every dealer, for spec si, into the set's sub-buckets
// by the bits of the pair's hash below the ones that chose the bucket: a
// counting pass sizes each sub-bucket, a second places the pairs, so nothing
// grows or is copied; the dealers' chunks are released as they are consumed.
func (s *pairSet) deal(dealers []*dealer, si, b int, text bool, n int) {
	const shift = 64 - distinctBucketBits - distinctSubBits
	const m = distinctSubCount - 1
	if cap(s.subG) < n {
		s.subG = make([]int64, n)
		if text {
			s.subH, s.subT = make([]uint64, n), make([]string, n)
		} else {
			s.subX = make([]int64, n)
		}
	}
	s.subG = s.subG[:n]
	if text {
		if cap(s.subH) < n {
			s.subH, s.subT = make([]uint64, n), make([]string, n)
		}
		s.subH, s.subT = s.subH[:n], s.subT[:n]
	} else {
		if cap(s.subX) < n {
			s.subX = make([]int64, n)
		}
		s.subX = s.subX[:n]
	}
	var counts [distinctSubCount + 1]int
	for _, dl := range dealers {
		pb := &dl.bufs[si][b]
		for c, gs := range pb.gid {
			if text {
				for _, h := range pb.hs[c] {
					counts[(h>>shift)&m+1]++
				}
			} else {
				xs := pb.fx[c]
				for i, g := range gs {
					counts[(pairHash(g, xs[i])>>shift)&m+1]++
				}
			}
		}
	}
	for sb := 0; sb < distinctSubCount; sb++ {
		counts[sb+1] += counts[sb]
	}
	s.subAt = counts
	for _, dl := range dealers {
		pb := &dl.bufs[si][b]
		for c, gs := range pb.gid {
			if text {
				hs, ts := pb.hs[c], pb.tx[c]
				for i, g := range gs {
					sb := (hs[i] >> shift) & m
					at := counts[sb]
					counts[sb]++
					s.subG[at], s.subH[at], s.subT[at] = g, hs[i], ts[i]
				}
			} else {
				xs := pb.fx[c]
				for i, g := range gs {
					x := xs[i]
					sb := (pairHash(g, x) >> shift) & m
					at := counts[sb]
					counts[sb]++
					s.subG[at], s.subX[at] = g, x
				}
			}
			pb.release(c)
		}
	}
}

// dedupe counts a pair to its group the first time the set sees it.
type dedupe struct {
	set    *pairSet
	counts []int64
	off    []int
	p      int     // shards; a tag at or past it is a wide code
	remap  []int64 // each wide code as a shard group
}

func (dd dedupe) group(g int64) int {
	sh, gid := int(g>>32), int(g&0xffffffff)
	if sh >= dd.p {
		x := dd.remap[gid]
		sh, gid = int(x>>32), int(x&0xffffffff)
	}
	return dd.off[sh] + gid
}

func (dd dedupe) fixed(g int64, x int64) {
	set := dd.set
	at := pairHash(g, x) & set.mask
	for {
		if set.stamp[at] != set.epoch {
			set.stamp[at], set.gid[at], set.fx[at] = set.epoch, g, x
			dd.counts[dd.group(g)]++
			return
		}
		if set.gid[at] == g && set.fx[at] == x {
			return
		}
		at = (at + 1) & set.mask
	}
}

func (dd dedupe) text(g int64, h uint64, t string) {
	set := dd.set
	at := h & set.mask
	for {
		if set.stamp[at] != set.epoch {
			set.stamp[at], set.gid[at], set.tx[at] = set.epoch, g, t
			dd.counts[dd.group(g)]++
			return
		}
		if set.gid[at] == g && set.tx[at] == t {
			return
		}
		at = (at + 1) & set.mask
	}
}

// dealBuf collects (group, value) pairs in chunks that are never copied, as
// pairBuf does, with the group a tagged int64.
type dealBuf struct {
	n   int
	gid [][]int64
	fx  [][]int64
	tx  [][]string
	hs  [][]uint64

	cg []int64
	cf []int64
	ct []string
	ch []uint64
}

func (b *dealBuf) push() {
	if len(b.cg) > 0 {
		b.gid = append(b.gid, b.cg)
		if b.ct != nil {
			b.tx = append(b.tx, b.ct)
			b.hs = append(b.hs, b.ch)
		} else {
			b.fx = append(b.fx, b.cf)
		}
	}
}

// dealChunkMax caps a dealer's chunk: every dealer holds one open chunk per
// bucket, and at pairBuf's chunkMax that slack was three quarters of a
// gigabyte across 48 dealers.
const dealChunkMax = 4096

func (b *dealBuf) seal(text bool) {
	b.push()
	c := min(max(b.n, chunkMin), dealChunkMax)
	b.cg = make([]int64, 0, c)
	if text {
		b.ct, b.ch, b.cf = make([]string, 0, c), make([]uint64, 0, c), nil
	} else {
		b.cf, b.ct, b.ch = make([]int64, 0, c), nil, nil
	}
}

func (b *dealBuf) addFixed(g, x int64) {
	if len(b.cg) == cap(b.cg) {
		b.seal(false)
	}
	b.cg = append(b.cg, g)
	b.cf = append(b.cf, x)
	b.n++
}

func (b *dealBuf) addText(g int64, t string, h uint64) {
	if len(b.cg) == cap(b.cg) {
		b.seal(true)
	}
	b.cg = append(b.cg, g)
	b.ct = append(b.ct, t)
	b.ch = append(b.ch, h)
	b.n++
}

// done seals the last chunk; the lists then hold every pair.
func (b *dealBuf) done() {
	b.push()
	b.cg, b.cf, b.ct, b.ch = nil, nil, nil, nil
}

// release drops chunk i once it has been consumed.
func (b *dealBuf) release(i int) {
	b.gid[i] = nil
	if b.fx != nil {
		b.fx[i] = nil
	}
	if b.tx != nil {
		b.tx[i], b.hs[i] = nil, nil
	}
}

func (b *dealBuf) reset(bool) { *b = dealBuf{} }
