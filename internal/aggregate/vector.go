// The vectorised grouping: key to group id, then one loop per aggregate.
//
// The row path in aggregate.go materialises a []Value per row, renders the
// group key into a string, looks it up in a map and feeds each cell to an
// accumulator through a method that dispatches on the aggregate's name. Every
// one of those is a cost per row, and the profile against DuckDB and Polars
// said so (docs/RIVALS.md). This file is the same answer the join got: do the
// per-row work on integers, and do the per-cell work in loops over arrays.
//
// The shape:
//
//  1. Resolve. A worker walks a run of rows in row order, looks each key's
//     stored int64 up in a flat open-addressing table, and writes the group
//     id into a vector beside the rows. A new key appends a group.
//  2. Accumulate. For each aggregate, one loop over (rows, group ids) updates
//     that aggregate's arrays — a count array, a sum array, a min array —
//     indexed by group id. The loop reads one input column and one id vector
//     and touches nothing else.
//  3. Emit. Groups are ordered by the row that created them, which is the
//     order the row path emits, and the output columns are filled in bulk.
//
// How the rows are divided among workers is the one decision with a cost
// either way, and it is made from the data:
//
//   - Few groups (the common report: by region, by day, by product): each
//     worker scans a contiguous range of rows sequentially into its own small
//     table, and the tables are merged at the end. The scan is a prefetchable
//     sweep and the accumulators sit in cache.
//   - Many groups (by customer, by card): rows are first partitioned by key
//     hash into one list per worker, and each worker resolves and accumulates
//     one partition. No group is split between workers, so nothing is merged
//     and the memory for the groups exists once.
//
// A sum of floats is the only aggregate whose answer depends on the order the
// rows are added in. It always takes the partitioned path, where a group's
// rows are added in row order whatever the worker count, so the result is the
// row path's to the bit; every other aggregate here merges exactly. Both are
// checked against the row path on every combination of key kind, column kind
// and function they share.
//
// What takes this path: one or more group keys of kinds whose stored int64 is
// one-to-one with the rendered key (int, timestamp, date, bool, and strings by
// dictionary; several columns are folded into one int64, vector_key.go), and
// aggregates from {count, count_if, sum, avg, try_sum, try_avg, min, max} over
// int, float and decimal columns (count over any, count_if over booleans),
// which are fused here; and the statistics, DISTINCT, collectors, sketches,
// any_value, max_by and the two-column family, which vector_ext.go holds. What
// stays on the row path: a multi-column count (DISTINCT or not), mode, the bit
// aggregates, min and max over strings, a float or decimal key, a column of
// mixed kinds, and the few aggregates over kinds vectorSpec lists as refused.
package aggregate

import (
	"container/heap"
	"hash/maphash"
	"math"
	"math/bits"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// partitionsPerWorker is how many hash partitions the many-groups division
// makes per worker. More than one lets the second phase balance across
// unequal cores, since partitions are pulled from a shared counter; the first
// phase's cost does not depend on it once the scatter is contiguous.
const partitionsPerWorker = 4

// vectorThreshold is the row count below which the vector path uses one
// worker: partitioning and goroutines cost more than they save on the fixture
// sizes the contract tests use.
const vectorThreshold = 50_000

// cardinalitySample is how many leading rows are counted to choose between
// the per-worker and the partitioned division; lowCardinality is the share of
// distinct keys in that sample below which per-worker tables are used.
const (
	cardinalitySample = 1 << 16
	lowCardinality    = 8 // one distinct key per this many sampled rows
)

// vectorised is the test hook that forces the row path, so the two can be
// compared and the row path keeps being exercised at scale.
var vectorised = true

// SetVectorised turns the vector path off or on. It exists for the benchmark
// and the tests, which compare the two paths; a pipeline has no reason to
// call it.
func SetVectorised(on bool) { vectorised = on }

// Workers resolves a requested worker count the way the join does.
func Workers(requested int) int {
	if requested > 0 {
		return requested
	}
	return max(runtime.GOMAXPROCS(0), 1)
}

// vectorKey says whether a key column qualifies: uniform, and of a kind whose
// packed form is one-to-one with the rendered key.
func vectorKey(c *frame.Column) bool {
	if !c.Uniform() {
		return false
	}
	switch c.Kind() {
	case frame.KindInt, frame.KindTimestamp, frame.KindBool:
		return true
	case frame.KindDate:
		// A date renders to its day, so it is one-to-one with its stored
		// microseconds only when every value is a midnight.
		d := c.Data()
		for i := 0; i < d.N && i < len(d.Fixed); i++ {
			if d.Fixed[i]%86_400_000_000 != 0 && !isNull(d.Nulls, i) {
				return false
			}
		}
		return true
	case frame.KindString:
		// Dictionary-encoded to int64 ids first; see encodeStringKey.
		return true
	}
	return false
}

// vectorSpec says whether one aggregate over its column qualifies.
func vectorSpec(s Spec, c *frame.Column) bool {
	if s.Distinct || len(s.Args) > 0 || len(s.WithinGroup) > 0 {
		// The fused loops count and add every non-null input; they have
		// nowhere to dedupe, and no second column to read.
		return false
	}
	switch s.Fn {
	case "count":
		return true
	case "count_if":
		return c.Uniform() && c.Kind() == frame.KindBool
	case "sum", "avg", "try_sum", "try_avg", "min", "max":
		if !c.Uniform() {
			return false
		}
		switch c.Kind() {
		case frame.KindInt, frame.KindFloat, frame.KindDecimal:
			return true
		}
	}
	return false
}

func vectorisable(f *frame.Frame, keyIdx, specIdx []int, specs []Spec) bool {
	if !vectorised || len(keyIdx) == 0 {
		return false
	}
	for _, k := range keyIdx {
		if !vectorKey(f.Col(k)) {
			return false
		}
	}
	if int64(f.NumRows()) > math.MaxInt32 {
		return false
	}
	extra := extraIndexes(f.Fields, specs)
	for i, s := range specs {
		if !vectorSpec(s, f.Col(specIdx[i])) && !extSpec(f, s, specIdx[i], extra[i]) {
			return false
		}
	}
	return true
}

func isNull(nulls []uint64, i int) bool {
	w := i >> 6
	return w < len(nulls) && nulls[w]&(1<<(uint(i)&63)) != 0
}

func mix(k int64) uint64 {
	x := uint64(k) + 0x9e3779b97f4a7c15 // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

// groupTable maps a packed key to a group id, growing as groups appear.
type groupTable struct {
	keys  []int64
	ids   []int32 // group id + 1; 0 is empty
	shift uint
	n     int   // groups keyed by a value
	null  int32 // the null key's group id + 1, or 0
}

func newGroupTable() *groupTable {
	t := &groupTable{}
	t.resize(1024)
	return t
}

func (t *groupTable) resize(capacity int) {
	old, oldIDs := t.keys, t.ids
	t.keys = make([]int64, capacity)
	t.ids = make([]int32, capacity)
	t.shift = uint(64 - bits.Len64(uint64(capacity-1))) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
	for s, id := range oldIDs {
		if id != 0 {
			t.place(old[s], id)
		}
	}
}

func (t *groupTable) place(k int64, id int32) {
	mask := uint64(len(t.keys) - 1) // #nosec G115 -- length of an in-memory buffer, bounded well below the target width
	s := (mix(k) * 0x9e3779b97f4a7c15) >> t.shift
	for t.ids[s] != 0 {
		s = (s + 1) & mask
	}
	t.keys[s], t.ids[s] = k, id
}

// id returns k's group id, creating the group with the next id when k is new;
// created reports which.
func (t *groupTable) id(k int64, next int32) (int32, bool) {
	mask := uint64(len(t.keys) - 1) // #nosec G115 -- length of an in-memory buffer, bounded well below the target width
	s := (mix(k) * 0x9e3779b97f4a7c15) >> t.shift
	for {
		id := t.ids[s]
		if id == 0 {
			t.keys[s], t.ids[s] = k, next+1
			t.n++
			if t.n*2 > len(t.keys) {
				t.resize(len(t.keys) * 2)
			}
			return next, true
		}
		if t.keys[s] == k {
			return id - 1, false
		}
		s = (s + 1) & mask
	}
}

// partition is one set of groups and their accumulators: a hash partition's,
// or one worker's share of the rows, or the merge of all of them.
type partition struct {
	gidBuf   *[vectorRows]int32 // scratch for resolve, kept across morsels
	table    *groupTable
	keys     []int64 // the packed key of each group
	keyNull  []bool
	firstRow []int32 // the row that created each group, for output order
	accs     []*colAcc
	exts     []extAcc
	// rowOf maps the index a loop sees to the frame row it stands for, when
	// the partition works on rows scattered into its own arrays. Nil means
	// the index is the row.
	rowOf []int32
	// base is added to the index when rowOf is nil: a streaming partition
	// sees one morsel at a time, each a window onto a longer row sequence.
	base int32
	// sink, when set, takes each resolved row's group, in the order the
	// rows were given, from sinkAt on: what a distinct count dealt outside
	// the shard needs to know. The shard writes its own contiguous run, so
	// no two shards share a cache line.
	sink   []int32
	sinkAt int
	// sinkKeys writes each row's group key (its code) instead of its group:
	// a horizontal partition's groups are known to the rest by their shared
	// code, not by its own ids.
	sinkKeys bool
}

// newPartition makes the state for one partition that will see about rows
// rows.
func newPartition(pl *vecPlan, rows int) *partition {
	pt := &partition{table: newGroupTable(), accs: make([]*colAcc, len(pl.accs))}
	for i, sh := range pl.accs {
		pt.accs[i] = &colAcc{accShape: sh}
	}
	for _, e := range pl.exts {
		pt.exts = append(pt.exts, e.make(rows))
	}
	return pt
}

// finish runs the accumulators that answer from a whole group, once the last
// row is in.
func (pt *partition) finish() {
	for _, e := range pt.exts {
		e.finish(len(pt.keys))
	}
}

// reserve sizes the table and every per-group array for about n groups, so
// a partition that will hold many groups does not grow them one doubling at
// a time: with a million groups the growth was a tenth of the work.
func (pt *partition) reserve(n int) {
	if want := nextPow2(2 * n); want > len(pt.table.keys) {
		pt.table.resize(want)
	}
	pt.keys = make([]int64, 0, n)
	pt.keyNull = make([]bool, 0, n)
	pt.firstRow = make([]int32, 0, n)
	for _, a := range pt.accs {
		a.reserve(n)
	}
}

// add creates a group, or finds it, and returns its id.
func (pt *partition) add(k int64, null bool, row int32) int32 {
	if null {
		if pt.table.null == 0 {
			pt.table.null = int32(len(pt.keys)) + 1 // #nosec G115 -- length of an in-memory buffer, bounded well below the target width
			pt.newGroup(k, true, row)
		}
		return pt.table.null - 1
	}
	g, created := pt.table.id(k, int32(len(pt.keys))) // #nosec G115 -- length of an in-memory buffer, bounded well below the target width
	if created {
		pt.newGroup(k, false, row)
	}
	return g
}

func (pt *partition) newGroup(k int64, null bool, row int32) {
	pt.keys = append(pt.keys, k)
	pt.keyNull = append(pt.keyNull, null)
	pt.firstRow = append(pt.firstRow, row)
	for _, a := range pt.accs {
		a.grow()
	}
	for _, e := range pt.exts {
		e.grow()
	}
}

// vectorRows is how many rows are resolved to group ids before the
// accumulators run over them. Small enough that the row and id vectors stay
// in the first-level cache across every accumulator's loop; running the
// resolve over all rows first and then each aggregate over all rows read the
// two vectors back from memory once per aggregate, and at twenty million rows
// that was most of the time.
const vectorRows = 4096

// resolve runs steps 1 and 2 over rows, which are in row order, one vector at
// a time.
func (pt *partition) resolve(key frame.ColumnData, cols []frame.ColumnData, rows []int32) {
	// The id vector is the partition's own: a local array escapes to the heap
	// here (it goes to an interface method), and a streaming run calls resolve
	// once per morsel per shard, 16 KB each time.
	if pt.gidBuf == nil {
		pt.gidBuf = new([vectorRows]int32)
	}
	gids := pt.gidBuf
	for len(rows) > 0 {
		chunk := rows[:min(vectorRows, len(rows))]
		rows = rows[len(chunk):]
		pt.vector(key, cols, chunk, gids[:len(chunk)])
	}
}

// resolveRange is resolve over the contiguous rows [lo, hi), without
// materialising their indexes all at once.
func (pt *partition) resolveRange(key frame.ColumnData, cols []frame.ColumnData, lo, hi int) {
	var rows, gids [vectorRows]int32
	for lo < hi {
		m := min(vectorRows, hi-lo)
		for j := 0; j < m; j++ {
			rows[j] = int32(lo + j) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
		}
		pt.vector(key, cols, rows[:m], gids[:m])
		lo += m
	}
}

// vector resolves one vector of rows to group ids and accumulates it. The
// lookup that hits — nearly every row, once the groups have been seen — is
// inline; a miss, a collision and a null take the slower path through add.
func (pt *partition) vector(key frame.ColumnData, cols []frame.ColumnData, rows, gids []int32) {
	t := pt.table
	nulls := key.Nulls
	row := func(i int32) int32 {
		if pt.rowOf != nil {
			return pt.rowOf[i]
		}
		return pt.base + i
	}
	for j, i := range rows {
		if nulls[i>>6]&(1<<(uint(i)&63)) != 0 { // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
			gids[j] = pt.add(0, true, row(i))
			continue
		}
		k := key.Fixed[i]
		s := (mix(k) * 0x9e3779b97f4a7c15) >> t.shift
		if id := t.ids[s]; id != 0 && t.keys[s] == k {
			gids[j] = id - 1
			continue
		}
		gids[j] = pt.add(k, false, row(i))
	}
	if pt.sink != nil {
		if pt.sinkKeys {
			for j, g := range gids {
				pt.sink[pt.sinkAt+j] = int32(pt.keys[g]) // #nosec G115 -- DECIMAL precision and scale, at most 38 by the source type
			}
			pt.sinkAt += len(gids)
		} else {
			pt.sinkAt += copy(pt.sink[pt.sinkAt:], gids)
		}
	}
	for _, a := range pt.accs {
		a.accumulate(cols[a.col], rows, gids)
	}
	for _, e := range pt.exts {
		e.accumulate(cols, rows, gids)
	}
}

// merge folds src's groups into pt. Neither side holds the earlier rows as a
// whole — workers take morsels as they come free — so each group keeps the
// earliest first sighting of the two, and the emit sorts on it.
func (pt *partition) merge(src *partition) {
	for g := range src.keys {
		dst := pt.add(src.keys[g], src.keyNull[g], src.firstRow[g])
		if src.firstRow[g] < pt.firstRow[dst] {
			pt.firstRow[dst] = src.firstRow[g]
		}
		for i, a := range pt.accs {
			a.merge(int(dst), src.accs[i], g)
		}
	}
}

// morselRows is the unit of work a worker takes from the shared counter. A
// static split of the rows into one range per worker ran at the speed of the
// slowest core, which on a laptop with efficiency cores is a third of the
// fastest; morsels let the fast cores take more.
const morselRows = 1 << 16

// forMorsels runs fn over [0, n) in morsels, on workers goroutines pulling
// from a shared counter. fn receives the worker index and the range.
func forMorsels(n, workers int, fn func(w, lo, hi int)) {
	morsels := (n + morselRows - 1) / morselRows
	workers = min(workers, morsels)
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

// padNulls returns column data whose null bitmap covers every row, so the
// per-row test is one load and one mask with no length check. A column
// without nulls carries an empty bitmap, and the accumulators' loops are the
// place that length check cost the most.
func padNulls(d frame.ColumnData, n int) frame.ColumnData {
	words := (n + 63) / 64
	if len(d.Nulls) < words {
		padded := make([]uint64, words)
		copy(padded, d.Nulls)
		d.Nulls = padded
	}
	return d
}

// ref names one group: its partition, its id there, and the row that
// created it.
type ref struct {
	part int32
	gid  int32
	row  int32
}

// mergeByRow interleaves the partitions' groups by creating row, with a heap
// over the partitions' heads.
func mergeByRow(parts []*partition) []ref {
	total := 0
	for _, pt := range parts {
		total += len(pt.keys)
	}
	out := make([]ref, 0, total)
	heads := make([]int, len(parts))
	h := &refHeap{parts: parts, heads: heads}
	for b, pt := range parts {
		if len(pt.keys) > 0 {
			h.idx = append(h.idx, b)
		}
	}
	heap.Init(h)
	for h.Len() > 0 {
		b := h.idx[0]
		g := heads[b]
		out = append(out, ref{int32(b), int32(g), parts[b].firstRow[g]}) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
		heads[b]++
		if heads[b] < len(parts[b].keys) {
			heap.Fix(h, 0)
		} else {
			heap.Pop(h)
		}
	}
	return out
}

type refHeap struct {
	parts []*partition
	heads []int
	idx   []int // partition indexes, ordered by their head group's row
}

func (h *refHeap) Len() int { return len(h.idx) }
func (h *refHeap) Less(i, j int) bool {
	a, b := h.idx[i], h.idx[j]
	return h.parts[a].firstRow[h.heads[a]] < h.parts[b].firstRow[h.heads[b]]
}
func (h *refHeap) Swap(i, j int) { h.idx[i], h.idx[j] = h.idx[j], h.idx[i] }
func (h *refHeap) Push(x any)    { h.idx = append(h.idx, x.(int)) }
func (h *refHeap) Pop() any      { x := h.idx[len(h.idx)-1]; h.idx = h.idx[:len(h.idx)-1]; return x }

// sampleGroups counts distinct keys in the leading rows and returns the
// count with the sample size, so callers can both classify the key and
// extrapolate a group count to size tables by.
func sampleGroups(key frame.ColumnData, n int) (distinct, sample int) {
	sample = min(n, cardinalitySample)
	t := newGroupTable()
	for i := 0; i < sample; i++ {
		if isNull(key.Nulls, i) {
			continue
		}
		if _, created := t.id(key.Fixed[i], int32(distinct)); created {
			distinct++
		}
	}
	return distinct, sample
}

// fewGroups reports whether the key looks like a low-cardinality one.
func fewGroups(key frame.ColumnData, n int) bool {
	distinct, sample := sampleGroups(key, n)
	return distinct*lowCardinality <= sample
}

// bitmapOf folds a byte-per-cell null marking into the bitmap the loops read.
func bitmapOf(bytes []uint8) []uint64 {
	bits := make([]uint64, (len(bytes)+63)/64)
	for i, b := range bytes {
		if b != 0 {
			bits[i>>6] |= 1 << (uint(i) & 63)
		}
	}
	return bits
}

// nextPow2 is the smallest power of two not below n, and at least 1024.
func nextPow2(n int) int {
	c := 1024
	for c < n {
		c <<= 1
	}
	return c
}

// applyVector is Apply over the vector path. resolve has run and
// vectorisable has said yes.
func applyVector(
	f *frame.Frame, fields []frame.Field, keyIdx, specIdx []int, specs []Spec, workers int,
) (*frame.Frame, error) {
	n := f.NumRows()
	var kc keyCodec
	if len(keyIdx) == 1 {
		kc = singleKey(f, keyIdx[0], n, Workers(workers))
	} else {
		kc = compositeKey(f, keyIdx, n, workers)
	}
	key := kc.key
	plan := planVector(f, specs, specIdx, extraIndexes(f.Fields, specs))
	cols := make([]frame.ColumnData, len(plan.slots))
	kinds := make([]frame.Kind, len(specs))
	for i, si := range specIdx {
		kinds[i] = f.Col(si).Kind()
	}
	for s, sl := range plan.slots {
		cols[s] = padNulls(f.Col(sl.frameCol).Data(), n)
	}
	p := Workers(workers)
	if n < vectorThreshold {
		p = 1
	}

	var parts []*partition
	switch {
	case p == 1:
		pt := newPartition(plan, n)
		pt.resolveRange(key, cols, 0, n)
		pt.finish()
		parts = []*partition{pt}

	case len(plan.exts) == 0 && fewGroups(key, n):
		// Per-worker tables over morsels of rows, merged at the end.
		workerParts := make([]*partition, p)
		for w := range workerParts {
			workerParts[w] = newPartition(plan, 0)
		}
		forMorsels(n, p, func(w, lo, hi int) {
			workerParts[w].resolveRange(key, cols, lo, hi)
		})
		merged := workerParts[0]
		for _, pt := range workerParts[1:] {
			merged.merge(pt)
		}
		parts = []*partition{merged}

	default:
		// Partition rows by key hash: a count per (morsel, partition), a
		// prefix sum, a scatter into one set of partition-ordered arrays with
		// morsels in order, so a partition's rows stay in row order — which
		// is what makes a sum of floats come out as the row path's, and what
		// the order-dependent aggregates need.
		//
		// The scatter carries the values, not just the row numbers. The
		// first version scattered indexes and had each partition read its
		// rows back out of the columns, and with a million groups those
		// reads were a random walk over every input column; the second
		// phase ran at a quarter of the cores' rate waiting on them. Copying
		// the key and the aggregated cells into partition order costs one
		// sequential write per cell and makes the second phase a sequential
		// read. Nulls travel as a byte per cell here and are folded back to
		// a bitmap per partition, so no two morsels write one word. A column
		// is copied only as far as it is read: a column that is only counted
		// carries its null bytes and nothing else.
		nparts := p * partitionsPerWorker
		morsels := (n + morselRows - 1) / morselRows
		counts := make([][]int32, morsels)
		forMorsels(n, p, func(_, lo, hi int) {
			c := make([]int32, nparts)
			for i := lo; i < hi; i++ {
				b := uint64(0)
				if !isNull(key.Nulls, i) {
					b = mix(key.Fixed[i]) % uint64(nparts) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
				}
				c[b]++
			}
			counts[lo/morselRows] = c
		})
		offsets := make([][]int32, morsels)
		starts := make([]int32, nparts+1)
		for b := 0; b < nparts; b++ {
			starts[b+1] = starts[b]
			for m := 0; m < morsels; m++ {
				if offsets[m] == nil {
					offsets[m] = make([]int32, nparts)
				}
				offsets[m][b] = starts[b+1]
				starts[b+1] += counts[m][b]
			}
		}
		type scattered struct {
			fixed []int64
			null  []uint8
		}
		skey := scattered{fixed: make([]int64, n), null: make([]uint8, n)}
		perm := make([]int32, n)
		pos := make([]int32, n) // where each row went
		scols := make([]scattered, len(plan.slots))
		for s, sl := range plan.slots {
			if sl.needFixed && cols[s].Fixed != nil {
				scols[s].fixed = make([]int64, n)
			}
			scols[s].null = make([]uint8, n)
		}
		forMorsels(n, p, func(_, lo, hi int) {
			off := offsets[lo/morselRows]
			for i := lo; i < hi; i++ {
				b := uint64(0)
				knull := isNull(key.Nulls, i)
				if !knull {
					b = mix(key.Fixed[i]) % uint64(nparts) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
				}
				at := off[b]
				off[b] = at + 1
				perm[at] = int32(i) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
				pos[i] = at
				if knull {
					skey.null[at] = 1
				} else {
					skey.fixed[at] = key.Fixed[i]
				}
			}
			// One column at a time, so each loop reads one input and writes
			// into at most as many streams as there are partitions.
			for s := range scols {
				cd, sc := cols[s], &scols[s]
				for i := lo; i < hi; i++ {
					at := pos[i]
					if isNull(cd.Nulls, i) {
						sc.null[at] = 1
						continue
					}
					if sc.fixed != nil {
						sc.fixed[at] = cd.Fixed[i]
					}
				}
			}
		})
		pos = nil

		parts = make([]*partition, nparts)
		var next atomic.Int64
		var wg sync.WaitGroup
		for w := 0; w < p; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					b := int(next.Add(1) - 1)
					if b >= nparts {
						return
					}
					lo, hi := int(starts[b]), int(starts[b+1])
					pkey := frame.ColumnData{Fixed: skey.fixed[lo:hi], Nulls: bitmapOf(skey.null[lo:hi])}
					pcols := make([]frame.ColumnData, len(cols))
					for s := range scols {
						pcols[s] = frame.ColumnData{Nulls: bitmapOf(scols[s].null[lo:hi])}
						if scols[s].fixed != nil {
							pcols[s].Fixed = scols[s].fixed[lo:hi]
						}
						// Strings are not scattered with the rest: a pointerful
						// array of every row would live through the whole
						// division and be scanned by the collector. Each
						// partition reads its own rows' strings back through
						// perm, which is in row order, and drops them with
						// the partition's buffers.
						if plan.slots[s].needText && cols[s].Text != nil {
							txt := make([]string, hi-lo)
							for j, row := range perm[lo:hi] {
								if scols[s].null[lo+j] == 0 {
									txt[j] = cols[s].Text[row]
								}
							}
							pcols[s].Text = txt
						}
					}
					pt := newPartition(plan, hi-lo)
					pt.rowOf = perm[lo:hi]
					// Sized from the partition's row count, not from the
					// sample: a sample of the leading rows cannot tell a
					// million groups from twenty million, and sizing for the
					// latter zeroed a gigabyte of tables. An eighth of the
					// rows is right for the usual case and leaves three
					// doublings for the all-distinct one. Only the fused
					// accumulators are sized this way; the extended ones grow
					// with their groups, so a partition of a few groups does
					// not hold room for thousands.
					pt.reserve((hi - lo) / 8)
					pt.resolveRange(pkey, pcols, 0, hi-lo)
					pt.finish()
					parts[b] = pt
				}
			}()
		}
		wg.Wait()
	}

	// --- 3. emit in first-appearance order ---------------------------------
	var order []ref
	for b, pt := range parts {
		for g := range pt.keys {
			order = append(order, ref{int32(b), int32(g), pt.firstRow[g]})
		}
	}
	switch {
	case len(parts) > 1:
		// Each partition's groups are already in first-row order, because a
		// group is created the first time its row is seen and rows arrive in
		// order. Merging the sorted lists is linear in the groups and
		// logarithmic in the partitions; sorting a million groups was a
		// third of the wall clock at that size.
		order = mergeByRow(parts)
	case p > 1:
		// The merged division: morsels reached the workers out of row
		// order, so the merged groups are not in first-row order. There are
		// few of them by construction, so a sort is cheap.
		sort.Slice(order, func(i, j int) bool { return order[i].row < order[j].row })
	}

	out := frame.NewSized(fields, len(order))
	vals := make([]int64, len(order))
	nulls := make([]bool, len(order))
	for i, r := range order {
		pt := parts[r.part]
		vals[i], nulls[i] = pt.keys[r.gid], pt.keyNull[r.gid]
	}
	kc.emit(out, vals, nulls)
	if err := emitSpecs(out, parts, order, plan, specs, f.Fields, fields, specIdx, len(keyIdx), vals, nulls); err != nil {
		return nil, err
	}
	return out, nil
}

// emitSpecs fills the aggregate columns of out, one per spec, for the groups
// in order. vals and nulls are scratch of at least len(order), which the key
// columns have already been written through.
func emitSpecs(out *frame.Frame, parts []*partition, order []ref, plan *vecPlan, specs []Spec,
	inFields, fields []frame.Field, specIdx []int, nkeys int, vals []int64, nulls []bool,
) error {
	nullAt := func(i int) bool { return nulls[i] }
	for s := range specs {
		inScale := inFields[specIdx[s]].Scale()
		outScale := fields[nkeys+s].Scale()
		outPrec := fields[nkeys+s].Precision()
		ref := plan.specs[s]
		col := out.Col(nkeys + s)
		if ref.acc >= 0 {
			if parts[0].accs[ref.acc].kind == frame.KindDecimal && isSumOrAvg(ref.fn) {
				if err := emitDecimal(col, parts, order, ref, specs[s], inScale, outPrec, outScale, vals, nulls); err != nil {
					return err
				}
				continue
			}
			for i, r := range order {
				acc := parts[r.part].accs[ref.acc]
				if acc.overflowed(ref.fn, int(r.gid), inScale, outPrec, outScale) {
					return overflowError(ref.fn, specs[s].Column)
				}
				vals[i], nulls[i] = acc.result(ref.fn, int(r.gid), inScale, outPrec, outScale)
			}
			col.AppendFixed(vals, nullAt)
			continue
		}
		switch parts[0].exts[ref.ext].shape(ref.sub) {
		case outFixed:
			for i, r := range order {
				e := parts[r.part].exts[ref.ext]
				if err := e.failure(ref.sub, int(r.gid), specs[s]); err != nil {
					return err
				}
				vals[i], nulls[i] = e.fixed(ref.sub, int(r.gid))
			}
			col.AppendFixed(vals, nullAt)
		case outText:
			texts := make([]string, len(order))
			for i, r := range order {
				e := parts[r.part].exts[ref.ext]
				texts[i], nulls[i] = e.text(ref.sub, int(r.gid))
			}
			col.AppendText(texts, nullAt)
		case outList:
			for _, r := range order {
				parts[r.part].exts[ref.ext].list(ref.sub, int(r.gid), col)
			}
		}
	}
	return nil
}

func isSumOrAvg(fn string) bool {
	switch fn {
	case "sum", "avg", "try_sum", "try_avg":
		return true
	}
	return false
}

// emitDecimal writes a decimal sum or avg column: each group's answer once,
// as one packed array while every answer fits a word, and cell by cell from
// the first that does not.
func emitDecimal(col *frame.Column, parts []*partition, order []ref, ref specRef, spec Spec,
	inScale, outPrec, outScale int32, vals []int64, nulls []bool) error {
	answers := make([]frame.Value, 0)
	wide := false
	for i, r := range order {
		acc := parts[r.part].accs[ref.acc]
		v, ok := acc.decimalResult(ref.fn, int(r.gid), inScale, outPrec, outScale)
		if !ok && acc.n[r.gid] > 0 && (ref.fn == "sum" || ref.fn == "avg") {
			return overflowError(ref.fn, spec.Column)
		}
		if !ok {
			v = frame.NullOf(frame.KindDecimal)
		}
		if !wide && v.Wide() {
			wide = true
			answers = make([]frame.Value, i, len(order))
			for j := 0; j < i; j++ {
				if nulls[j] {
					answers[j] = frame.NullOf(frame.KindDecimal)
				} else {
					answers[j] = frame.Decimal(vals[j], outScale)
				}
			}
		}
		if wide {
			answers = append(answers, v)
			continue
		}
		vals[i], nulls[i] = v.I, v.Null
	}
	if wide {
		for _, v := range answers {
			col.Append(v)
		}
		return nil
	}
	col.AppendFixed(vals[:len(order)], func(i int) bool { return nulls[i] })
	return nil
}

// encodeStringKey replaces a string key column with int64 dictionary ids, so
// a grouping by region or by product takes the same vector path as a grouping
// by an integer. The ids are assigned per hash partition in parallel and made
// global with a prefix sum; which id a string gets is internal, since the
// output orders groups by first row and renders them back through dict.
//
// Two passes over the column: one to hash and count, one to scatter and
// resolve. A string's hash is computed once and kept, and equal strings are
// compared only inside one partition's table.
func encodeStringKey(key frame.ColumnData, n, workers int) (frame.ColumnData, []string) {
	text := key.Text
	nulls := key.Nulls
	p := max(workers, 1)
	hashes := make([]uint64, n)
	morsels := (n + morselRows - 1) / morselRows
	counts := make([][]int32, morsels)
	forMorsels(n, p, func(_, lo, hi int) {
		c := make([]int32, p)
		for i := lo; i < hi; i++ {
			if isNull(nulls, i) {
				continue
			}
			h := maphash.String(dictSeed, text[i])
			hashes[i] = h
			c[h%uint64(p)]++ // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
		}
		counts[lo/morselRows] = c
	})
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
	forMorsels(n, p, func(_, lo, hi int) {
		off := offsets[lo/morselRows]
		for i := lo; i < hi; i++ {
			if isNull(nulls, i) {
				continue
			}
			b := hashes[i] % uint64(p) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
			perm[off[b]] = int32(i)    // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
			off[b]++
		}
	})

	ids := make([]int64, n)
	dicts := make([][]string, p)
	var wg sync.WaitGroup
	for b := 0; b < p; b++ {
		wg.Add(1)
		go func(b int) {
			defer wg.Done()
			rows := perm[starts[b]:starts[b+1]]
			t := newStringTable(len(rows) / 4)
			var local []string
			for _, i := range rows {
				id, created := t.id(text[i], hashes[i], int32(len(local))) // #nosec G115 -- length of an in-memory buffer, bounded well below the target width
				if created {
					local = append(local, text[i])
				}
				ids[i] = int64(id) // made global below
			}
			dicts[b] = local
		}(b)
	}
	wg.Wait()
	base := make([]int64, p+1)
	for b := 0; b < p; b++ {
		base[b+1] = base[b] + int64(len(dicts[b]))
	}
	dict := make([]string, 0, base[p])
	for b := 0; b < p; b++ {
		dict = append(dict, dicts[b]...)
	}
	forMorsels(n, p, func(_, lo, hi int) {
		for i := lo; i < hi; i++ {
			if !isNull(nulls, i) {
				ids[i] += base[hashes[i]%uint64(p)] // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
			}
		}
	})
	return frame.ColumnData{Kind: frame.KindInt, N: n, Fixed: ids, Nulls: nulls}, dict
}

var dictSeed = maphash.MakeSeed()

// stringTable maps a string to a dictionary id by its precomputed hash.
type stringTable struct {
	keys  []string
	ids   []int32 // id + 1; 0 is empty
	shift uint
	n     int
}

func newStringTable(expected int) *stringTable {
	t := &stringTable{}
	t.resize(nextPow2(2 * max(expected, 1)))
	return t
}

func (t *stringTable) resize(capacity int) {
	oldK, oldI := t.keys, t.ids
	t.keys = make([]string, capacity)
	t.ids = make([]int32, capacity)
	t.shift = uint(64 - bits.Len64(uint64(capacity-1))) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
	mask := uint64(capacity - 1)                        // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
	for s, id := range oldI {
		if id != 0 {
			k := oldK[s]
			slot := (maphash.String(dictSeed, k) * 0x9e3779b97f4a7c15) >> t.shift
			for t.ids[slot] != 0 {
				slot = (slot + 1) & mask
			}
			t.keys[slot], t.ids[slot] = k, id
		}
	}
}

func (t *stringTable) id(k string, h uint64, next int32) (int32, bool) {
	mask := uint64(len(t.keys) - 1) // #nosec G115 -- length of an in-memory buffer, bounded well below the target width
	s := (h * 0x9e3779b97f4a7c15) >> t.shift
	for {
		id := t.ids[s]
		if id == 0 {
			t.keys[s], t.ids[s] = k, next+1
			t.n++
			if t.n*2 > len(t.keys) {
				t.resize(len(t.keys) * 2)
			}
			return next, true
		}
		if t.keys[s] == k {
			return id - 1, false
		}
		s = (s + 1) & mask
	}
}
