package aggregate

import (
	"fmt"
	"hash/maphash"
	"math"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/xogtatech/snook-etl/internal/frame"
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

	refs atomic.Int32 // goroutines still to fold it; the last returns its buffers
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
	for g := 0; g < s.nw; g++ {
		s.queues = append(s.queues, make(chan *Routed, 3))
	}
	for g := 0; g < s.nw; g++ {
		s.wg.Add(1)
		go func(g int) {
			defer s.wg.Done()
			sc := &streamScratch{codes: make([][]int64, len(keyIdx))}
			for r := range s.queues[g] {
				for b := g; b < s.p; b += s.nw {
					if r.starts[b+1] > r.starts[b] {
						s.workers[b].process(r, sc)
					}
				}
				if r.refs.Add(-1) == 0 {
					r.recycle()
				}
			}
		}(g)
	}
	return s, nil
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
}

const midnight = 86_400_000_000

// Prepare hashes and deals out one batch. It is safe to call from several
// goroutines at once; only Feed has an order.
func (s *StreamingAggregator) Prepare(batch *frame.Frame) (*Routed, error) {
	if batch.NumCols() != len(s.in) {
		return nil, fmt.Errorf("aggregate: batch has %d columns, the schema %d", batch.NumCols(), len(s.in))
	}
	n := batch.NumRows()
	r := &Routed{n: n, keys: make([]frame.ColumnData, len(s.keyIdx)), hashes: make([][]uint64, len(s.keyIdx))}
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
}

// Finish ends the input and returns the grouped frame: groups in the order
// their first rows were fed, columns as Apply would give them.
func (s *StreamingAggregator) Finish() (*frame.Frame, error) {
	s.Close()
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
	if s.p > 1 {
		order = mergeByRow(parts)
	} else {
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
func (w *streamWorker) code(k int, r *Routed, rows []int32, dst []int64) {
	d := r.keys[k]
	if tab := w.stab[k]; tab != nil {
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
	rows := r.perm[r.starts[w.b]:r.starts[w.b+1]]
	w.rows += len(rows)
	w.pt.base = r.base
	if w.s.raw {
		w.pt.resolve(r.keys[0], r.cols, rows)
		return
	}
	n := r.n
	nk := len(r.keys)
	for k := 0; k < nk; k++ {
		if cap(sc.codes[k]) < n {
			sc.codes[k] = make([]int64, n, max(n, 2*cap(sc.codes[k])))
		}
		sc.codes[k] = sc.codes[k][:n]
		w.code(k, r, rows, sc.codes[k])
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
		slot, text, float := gd.slot, gd.text, gd.subs[0].float
		pl.exts[i].gather = nil
		pl.exts[i].build = func(int) extAcc {
			return &distinctBuckets{slot: slot, text_: text, float: float}
		}
	}
}

// distinctBuckets is count(DISTINCT x) for the streaming path.
//
// A distinct count has no order to keep, so unlike the gathering accumulator
// it need not put a group's values together: each (group, value) pair is
// appended, as it arrives, to the bucket its hash names, and a pair that is a
// duplicate has the same hash and so the same bucket. At the end every bucket
// is deduplicated on its own, in a table small enough for the cache, and its
// new pairs counted to their groups; the buckets are independent, so they run
// on several goroutines however few groups there are, which is what a group
// per core of work cannot do. The count is exact.
type distinctBuckets struct {
	extBase
	slot  int
	text_ bool
	float bool
	buf   [distinctBucketCount]pairBuf
	begun bool
	n     []int64
	pairs int
}

const (
	distinctBucketBits  = 6
	distinctBucketCount = 1 << distinctBucketBits
)

func (a *distinctBuckets) grow()              { a.n = append(a.n, 0) }
func (a *distinctBuckets) shape(int) outShape { return outFixed }
func (a *distinctBuckets) fixed(_, g int) (int64, bool) {
	return a.n[g], false
}

func (a *distinctBuckets) accumulate(cols []frame.ColumnData, rows, gids []int32) {
	if !a.begun {
		a.begun = true
		for b := range a.buf {
			a.buf[b] = pairBuf{text: a.text_, hashes: a.text_}
		}
	}
	col := cols[a.slot]
	nulls := col.Nulls
	if a.text_ {
		for j, i := range rows {
			if nulls[i>>6]&(1<<(uint(i)&63)) != 0 {
				continue
			}
			g := gids[j]
			str := col.Text[i]
			h := mix(int64(maphash.String(dictSeed, str)) + int64(uint64(g)*distinctSalt))
			b := h >> (64 - distinctBucketBits)
			a.buf[b].addHashed(g, str, uint64(h))
		}
		return
	}
	for j, i := range rows {
		if nulls[i>>6]&(1<<(uint(i)&63)) != 0 {
			continue
		}
		g := gids[j]
		x := keyBits(a.float, col.Fixed[i])
		b := mix(x+int64(uint64(g)*distinctSalt)) >> (64 - distinctBucketBits)
		a.buf[b].addFixed(g, x)
	}
}

const distinctSalt = 0x9e3779b97f4a7c15

// pairSet is an open-addressing set of (group, value) pairs, emptied by a
// stamp so a bucket costs nothing to start.
type pairSet struct {
	gid   []int32
	stamp []uint32
	fx    []int64
	tx    []string
	epoch uint32
	mask  uint64

	// the sub-buckets a large bucket is dealt into (deal)
	subG [distinctSubCount][]int32
	subX [distinctSubCount][]int64
	subT [distinctSubCount][]string
	subH [distinctSubCount][]uint64
}

func (s *pairSet) begin(n int, text bool) {
	c := 16
	for c < 2*n {
		c <<= 1
	}
	if c > len(s.gid) {
		s.gid, s.stamp, s.epoch = make([]int32, c), make([]uint32, c), 0
		if text {
			s.tx = make([]string, c)
		} else {
			s.fx = make([]int64, c)
		}
	}
	s.mask = uint64(c - 1)
	s.epoch++
	if s.epoch == 0 {
		clear(s.stamp)
		s.epoch = 1
	}
}

const (
	distinctSubBits  = 6
	distinctSubCount = 1 << distinctSubBits
	// distinctSubMin is the bucket size past which it is dealt into
	// sub-buckets: a table of twice this many slots is about a megabyte.
	distinctSubMin = 1 << 15
)

// deal moves a bucket's pairs into the set's sub-buckets by the bits of the
// pair's hash below the ones that chose the bucket, releasing the bucket's
// chunks as it goes.
func (s *pairSet) deal(pb *pairBuf, text bool) {
	for sb := range s.subG {
		s.subG[sb] = s.subG[sb][:0]
		if text {
			s.subH[sb], s.subT[sb] = s.subH[sb][:0], s.subT[sb][:0]
		} else {
			s.subX[sb] = s.subX[sb][:0]
		}
	}
	const shift = 64 - distinctBucketBits - distinctSubBits
	for c, gs := range pb.gid {
		if text {
			hs, ts := pb.hs[c], pb.tx[c]
			for i, g := range gs {
				sb := (hs[i] >> shift) & (distinctSubCount - 1)
				s.subG[sb] = append(s.subG[sb], g)
				s.subH[sb] = append(s.subH[sb], hs[i])
				s.subT[sb] = append(s.subT[sb], ts[i])
			}
		} else {
			xs := pb.fx[c]
			for i, g := range gs {
				x := xs[i]
				sb := (mix(x+int64(uint64(g)*distinctSalt)) >> shift) & (distinctSubCount - 1)
				s.subG[sb] = append(s.subG[sb], g)
				s.subX[sb] = append(s.subX[sb], x)
			}
		}
		pb.release(c)
	}
}

// dedupeFixed counts the pair (g, x) to its group if the set has not seen it.
func dedupeFixed(set *pairSet, counts []int64, g int32, x int64) {
	at := mix(x+int64(uint64(g)*distinctSalt)) & set.mask
	for {
		if set.stamp[at] != set.epoch {
			set.stamp[at], set.gid[at], set.fx[at] = set.epoch, g, x
			counts[g]++
			return
		}
		if set.gid[at] == g && set.fx[at] == x {
			return
		}
		at = (at + 1) & set.mask
	}
}

// dedupeText is dedupeFixed for a string value with its hash.
func dedupeText(set *pairSet, counts []int64, g int32, h uint64, t string) {
	at := h & set.mask
	for {
		if set.stamp[at] != set.epoch {
			set.stamp[at], set.gid[at], set.tx[at] = set.epoch, g, t
			counts[g]++
			return
		}
		if set.gid[at] == g && set.tx[at] == t {
			return
		}
		at = (at + 1) & set.mask
	}
}

// finish counts each bucket's distinct pairs to their groups.
func (a *distinctBuckets) finish(groups int) {
	total := 0
	for b := range a.buf {
		a.buf[b].done()
		total += a.buf[b].n
	}
	// With a few groups a bucket's counts are a small dense array of its own,
	// and the buckets run side by side; with many, a bucket adds to the shared
	// counts and the buckets run one after another (there are shards enough
	// to keep the cores busy).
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
		counts := a.n
		if parallel {
			local[b] = make([]int64, groups)
			counts = local[b]
		}
		pb := &a.buf[b]
		// A bucket's table is sized to its pairs, and past a few tens of
		// thousands it no longer fits a core's cache: every probe then costs
		// a memory access (8 of the 13 seconds of explode_agg's distinct
		// count at 50M rows on 48 threads were the probe's first load). A
		// large bucket is dealt into sub-buckets by the next bits of the
		// same hash first, a sequential pass, and each sub-bucket is
		// deduplicated in a table that stays in cache.
		if pb.n > distinctSubMin {
			set.deal(pb, a.text_)
			for sb := range set.subG {
				gs := set.subG[sb]
				set.begin(len(gs), a.text_)
				if a.text_ {
					hs, ts := set.subH[sb], set.subT[sb]
					for i, g := range gs {
						dedupeText(set, counts, g, hs[i], ts[i])
					}
				} else {
					xs := set.subX[sb]
					for i, g := range gs {
						dedupeFixed(set, counts, g, xs[i])
					}
				}
			}
			pb.reset()
			return
		}
		set.begin(pb.n, a.text_)
		if a.text_ {
			for c, gs := range pb.gid {
				hs, ts := pb.hs[c], pb.tx[c]
				for i, g := range gs {
					dedupeText(set, counts, g, hs[i], ts[i])
				}
				pb.release(c)
			}
		} else {
			for c, gs := range pb.gid {
				xs := pb.fx[c]
				for i, g := range gs {
					dedupeFixed(set, counts, g, xs[i])
				}
				pb.release(c)
			}
		}
		pb.reset()
	}
	if parallel {
		runBuckets(distinctBucketCount, total, one)
		for _, l := range local {
			for g, c := range l {
				a.n[g] += c
			}
		}
		return
	}
	for b := 0; b < distinctBucketCount; b++ {
		one(b)
	}
}
