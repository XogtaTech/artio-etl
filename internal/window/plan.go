package window

import (
	"hash/maphash"
	"math/bits"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"unsafe"
	"weak"

	"github.com/xogtatech/artio-etl/internal/transforms"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// winPlan is the partitioned, ordered shape of a frame under one OVER clause:
// a permutation of its rows grouped by partition and ordered inside each, the
// partition boundaries, and which positions start a new peer group. Every
// window function in a block reads the same plan, so the sort is paid once
// however many functions the block declares.
type winPlan struct {
	n      int
	perm   []int32 // perm[i] is the input row at sorted position i
	starts []int32 // partition p covers positions starts[p]..starts[p+1]
	peer   []bool  // peer[i]: position i starts a peer group; nil with no order
	chunks []planChunk
	seq    bool // perm is the identity: the frame is already in the plan's order
}

// planChunk is a run of whole partitions, the unit of parallel evaluation.
type planChunk struct{ p0, p1 int }

func (pl *winPlan) parts() int { return len(pl.starts) - 1 }

// parallelFor runs fn(0..n-1) over workers goroutines pulling from one counter.
func parallelFor(n, workers int, fn func(i int)) {
	workers = min(workers, n)
	if workers <= 1 {
		for i := 0; i < n; i++ {
			fn(i)
		}
		return
	}
	var next atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := int(next.Add(1) - 1)
				if i >= n {
					return
				}
				fn(i)
			}
		}()
	}
	wg.Wait()
}

func windowWorkers() int { return max(runtime.GOMAXPROCS(0), 1) }

func mix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

// ---- typed columns ---------------------------------------------------------

// tcol is a column lowered to flat arrays, or to the generic accessor when it
// has no flat form (widened or nested columns, which are rare).
type tcol struct {
	col   *frame.Column
	fixed []int64
	text  []string
	nulls []uint64 // padded to cover every row
	float bool
	flat  bool
}

func lower(c *frame.Column, n int) tcol {
	t := tcol{col: c}
	if !c.Uniform() {
		return t
	}
	d := c.Data().WithFullNulls(n)
	switch c.Kind() {
	case frame.KindInt, frame.KindTimestamp, frame.KindDate, frame.KindBool, frame.KindDecimal:
		t.flat = len(d.Fixed) >= n
	case frame.KindFloat:
		t.flat, t.float = len(d.Fixed) >= n, true
	case frame.KindString:
		t.flat = len(d.Text) >= n
	}
	t.fixed, t.text, t.nulls = d.Fixed, d.Text, d.Nulls
	return t
}

func (t *tcol) isNull(r int32) bool { return t.nulls[r>>6]&(1<<(uint(r)&63)) != 0 } // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length

// cmp orders two rows ascending with null as the smallest value; floats order
// as Spark's doubles do.
func (t *tcol) cmp() func(a, b int32) int {
	if !t.flat {
		c := t.col
		return func(a, b int32) int { return windowCompare(c.At(int(a)), c.At(int(b))) }
	}
	nulls := t.nulls
	null := func(r int32) bool { return nulls[r>>6]&(1<<(uint(r)&63)) != 0 } // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
	switch {
	case t.text != nil || t.col.Kind() == frame.KindString:
		x := t.text
		return func(a, b int32) int {
			an, bn := null(a), null(b)
			if an || bn {
				return nullCmp(an, bn)
			}
			return strings.Compare(x[a], x[b])
		}
	case t.float:
		x := t.fixed
		return func(a, b int32) int {
			an, bn := null(a), null(b)
			if an || bn {
				return nullCmp(an, bn)
			}
			ka, kb := floatKey(frame.UnpackFloat(x[a])), floatKey(frame.UnpackFloat(x[b]))
			switch {
			case ka < kb:
				return -1
			case ka > kb:
				return 1
			}
			return 0
		}
	default:
		x := t.fixed
		return func(a, b int32) int {
			an, bn := null(a), null(b)
			if an || bn {
				return nullCmp(an, bn)
			}
			switch {
			case x[a] < x[b]:
				return -1
			case x[a] > x[b]:
				return 1
			}
			return 0
		}
	}
}

// nullCmp orders nulls before every value, Spark's default for ASC; DESC
// negates the comparison and so puts them last.
func nullCmp(an, bn bool) int {
	switch {
	case an && bn:
		return 0
	case an:
		return -1
	}
	return 1
}

// windowCompare is transforms.CompareValues with nulls smallest, for the generic path.
func windowCompare(a, b frame.Value) int {
	if a.Null || b.Null {
		return nullCmp(a.Null, b.Null)
	}
	return transforms.CompareValues(a, b)
}

// ---- ordering --------------------------------------------------------------

// orderer sorts rows within a partition and tells peers apart.
type orderer struct {
	cols []windowOrderCol
	t    []tcol
	// fast is set for one order column with a flat fixed-width store: the
	// sort then runs over lowered keys rather than a comparator.
	fast     bool
	desc     bool
	cmps     []func(a, b int32) int // direction applied
	rawCmps  []func(a, b int32) int // ascending, for equality
	hasNulls bool
}

func newOrderer(in *frame.Frame, order []windowOrderCol) *orderer {
	o := &orderer{cols: order}
	n := in.NumRows()
	for _, oc := range order {
		t := lower(in.Col(oc.idx), n)
		o.t = append(o.t, t)
		cmp := t.cmp()
		o.rawCmps = append(o.rawCmps, cmp)
		if oc.desc {
			raw := cmp
			cmp = func(a, b int32) int { return -raw(a, b) }
		}
		o.cmps = append(o.cmps, cmp)
	}
	if len(order) == 1 && o.t[0].flat && o.t[0].fixed != nil {
		o.fast, o.desc = true, order[0].desc
		o.hasNulls = slices.ContainsFunc(o.t[0].nulls, func(w uint64) bool { return w != 0 })
	}
	return o
}

func (o *orderer) pair(r int32) sortPair {
	t := &o.t[0]
	var key uint64
	var null uint8 = 1 // a non-null ranks after a null under ASC
	if o.hasNulls && t.isNull(r) {
		null = 0
	} else if t.float {
		key = floatKey(frame.UnpackFloat(t.fixed[r]))
	} else {
		key = uint64(t.fixed[r]) ^ 1<<63 // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
	}
	if o.desc {
		key = ^key
		null ^= 1 // DESC: nulls last
	}
	return sortPair{key: key, row: r, null: null}
}

// sort orders rows (a partition, in input order) in place.
func (o *orderer) sort(rows []int32, sc *sortScratch) {
	if len(rows) < 2 || len(o.cols) == 0 {
		return
	}
	if o.fast {
		if cap(sc.pairs) < len(rows) {
			sc.pairs = make([]sortPair, len(rows))
		}
		p := sc.pairs[:len(rows)]
		for i, r := range rows {
			p[i] = o.pair(r)
		}
		sortPairs(p, sc)
		for i := range p {
			rows[i] = p[i].row
		}
		return
	}
	cmps := o.cmps
	slices.SortFunc(rows, func(a, b int32) int {
		for _, c := range cmps {
			if r := c(a, b); r != 0 {
				return r
			}
		}
		return int(a - b)
	})
}

// less is the plan's order between two rows: the order columns, then the
// rows' input order, which is what sort leaves a partition in.
func (o *orderer) less() func(a, b int32) bool {
	if o.fast {
		return func(a, b int32) bool { return pairLess(o.pair(a), o.pair(b)) }
	}
	cmps := o.cmps
	return func(a, b int32) bool {
		for _, c := range cmps {
			if r := c(a, b); r != 0 {
				return r < 0
			}
		}
		return a < b
	}
}

// peers reports whether two rows are equal on every order column.
func (o *orderer) peers(a, b int32) bool {
	for _, c := range o.rawCmps {
		if c(a, b) != 0 {
			return false
		}
	}
	return true
}

// ---- partition keys --------------------------------------------------------

type partKeys struct {
	t    []tcol
	seed maphash.Seed
}

func newPartKeys(in *frame.Frame, idx []int) *partKeys {
	pk := &partKeys{seed: maphash.MakeSeed()}
	for _, i := range idx {
		pk.t = append(pk.t, lower(in.Col(i), in.NumRows()))
	}
	return pk
}

const nullHash = 0x517cc1b727220a95

func (pk *partKeys) hash(r int32) uint64 {
	h := uint64(0)
	for i := range pk.t {
		t := &pk.t[i]
		var ch uint64
		switch {
		case !t.flat:
			if k, ok := t.col.At(int(r)).Key(); ok {
				ch = maphash.String(pk.seed, k)
			} else {
				ch = nullHash
			}
		case t.isNull(r):
			ch = nullHash
		case t.fixed != nil && t.float:
			ch = mix64(floatKey(frame.UnpackFloat(t.fixed[r])))
		case t.fixed != nil:
			ch = mix64(uint64(t.fixed[r])) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
		default:
			ch = maphash.String(pk.seed, t.text[r])
		}
		h = bits.RotateLeft64(h, 23)*0x9e3779b97f4a7c15 ^ ch
	}
	return mix64(h)
}

func (pk *partKeys) eq(a, b int32) bool {
	for i := range pk.t {
		t := &pk.t[i]
		if !t.flat {
			ka, oka := t.col.At(int(a)).Key()
			kb, okb := t.col.At(int(b)).Key()
			if oka != okb || ka != kb {
				return false
			}
			continue
		}
		an, bn := t.isNull(a), t.isNull(b)
		if an || bn {
			if an != bn {
				return false
			}
			continue
		}
		switch {
		case t.fixed != nil && t.float:
			if floatKey(frame.UnpackFloat(t.fixed[a])) != floatKey(frame.UnpackFloat(t.fixed[b])) {
				return false
			}
		case t.fixed != nil:
			if t.fixed[a] != t.fixed[b] {
				return false
			}
		default:
			if t.text[a] != t.text[b] {
				return false
			}
		}
	}
	return true
}

// ---- building the plan -----------------------------------------------------

func buildPlan(in *frame.Frame, partIdx []int, order []windowOrderCol, workers int) *winPlan {
	n := in.NumRows()
	pl := &winPlan{n: n, perm: make([]int32, n)}
	ord := newOrderer(in, order)
	if n == 0 {
		pl.starts = []int32{0}
		return pl
	}
	if len(partIdx) == 0 {
		for i := range pl.perm {
			pl.perm[i] = int32(i)
		}
		var sc sortScratch
		ord.sort(pl.perm, &sc)
		pl.starts = []int32{0, int32(n)} // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
	} else {
		pl.partition(newPartKeys(in, partIdx), ord, workers)
	}
	pl.finish(ord, workers)
	return pl
}

// bucketRows is the first two steps of partition, shared with the bounded
// form (topRanks): every row's hash, and where each hash range's rows go when
// nc consecutive spans of the frame scatter into 1<<nbits ranges, pos[c][b]
// for span c's rows of range b, so a range receives its rows in input order.
// bstart is where each range starts.
func bucketRows(pk *partKeys, n, workers int) (h []uint64, pos [][]int32, bstart []int32, nc, nbits int) {
	h = make([]uint64, n)
	nc = workers
	if n < 1<<15 {
		nc = 1
	}
	span := (n + nc - 1) / nc
	rng := func(c int) (int, int) { return min(c*span, n), min((c+1)*span, n) }

	for (1<<nbits) < workers*6 && n>>(nbits+1) >= 4096 {
		nbits++
	}
	nb := 1 << nbits
	shift := uint(64 - nbits)

	hist := make([][]int32, nc)
	parallelFor(nc, workers, func(c int) {
		lo, hi := rng(c)
		hc := make([]int32, nb)
		for r := lo; r < hi; r++ {
			x := pk.hash(int32(r)) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
			h[r] = x
			hc[x>>shift]++
		}
		hist[c] = hc
	})
	bstart = make([]int32, nb+1)
	pos = make([][]int32, nc)
	for c := range pos {
		pos[c] = make([]int32, nb)
	}
	var run int32
	for b := 0; b < nb; b++ {
		bstart[b] = run
		for c := 0; c < nc; c++ {
			pos[c][b] = run
			run += hist[c][b]
		}
	}
	bstart[nb] = run
	return h, pos, bstart, nc, nbits
}

// rowScratch is a worker's scratch over one hash range of row numbers.
type rowScratch struct {
	sortScratch
	tabH      []uint64
	tabG, rep []int32
	lg, cnt   []int32
	off, top  []int32
}

// group gives every row of a hash range its partition: lg[i] is the group of
// rows[i], numbered by first appearance, sc.cnt the groups' sizes and sc.rep
// a row of each.
func (sc *rowScratch) group(rows []int32, h []uint64, pk *partKeys) (lg []int32) {
	m := len(rows)
	capacity := 1024
	grow := func(c int) {
		sc.tabH = make([]uint64, c)
		sc.tabG = make([]int32, c)
	}
	grow(capacity)
	clear(sc.tabG)
	sc.rep = sc.rep[:0]
	sc.cnt = sc.cnt[:0]
	if cap(sc.lg) < m {
		sc.lg = make([]int32, m)
	}
	lg = sc.lg[:m]
	mask := uint64(capacity - 1)
	for i, r := range rows {
		x := h[r]
		s := x & mask
		var g int32 = -1
		for sc.tabG[s] != 0 {
			if sc.tabH[s] == x && pk.eq(sc.rep[sc.tabG[s]-1], r) {
				g = sc.tabG[s] - 1
				break
			}
			s = (s + 1) & mask
		}
		if g < 0 {
			g = int32(len(sc.rep)) // #nosec G115 -- length of an in-memory buffer, bounded well below the target width
			sc.rep = append(sc.rep, r)
			sc.cnt = append(sc.cnt, 0)
			sc.tabG[s], sc.tabH[s] = g+1, x
			if len(sc.rep)*2 > capacity {
				capacity <<= 1
				grow(capacity)
				clear(sc.tabG)
				mask = uint64(capacity - 1)
				for gi, rr := range sc.rep {
					hx := h[rr]
					t := hx & mask
					for sc.tabG[t] != 0 {
						t = (t + 1) & mask
					}
					sc.tabG[t], sc.tabH[t] = int32(gi)+1, hx
				}
			}
		}
		lg[i] = g
		sc.cnt[g]++
	}
	return lg
}

// scatterRows writes every row number into its hash range, in input order
// inside a range (see bucketRows).
func scatterRows(workers int, h []uint64, pos [][]int32, n, nc, nbits int) []int32 {
	shift := uint(64 - nbits)
	span := (n + nc - 1) / nc
	byBucket := make([]int32, n)
	parallelFor(nc, workers, func(c int) {
		lo, hi := min(c*span, n), min((c+1)*span, n)
		p := pos[c]
		for r := lo; r < hi; r++ {
			b := h[r] >> shift
			byBucket[p[b]] = int32(r) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
			p[b]++
		}
	})
	return byBucket
}

// fastPartition lets tests compare the carried-record path with the generic one.
var fastPartition = true

// partition groups rows by key and orders each group, in four steps that all
// run across workers: hash every row, scatter the row numbers into hash
// ranges (count, prefix, scatter — the join's build pattern), and then, one
// range per task, group its rows through a private table, counting-sort them
// by group (which keeps input order, so ties stay stable) and order each
// group. Ranges share no state, so the tasks need no locks.
func (pl *winPlan) partition(pk *partKeys, ord *orderer, workers int) {
	n := pl.n
	h, pos, bstart, nc, nbits := bucketRows(pk, n, workers)
	nb := 1 << nbits
	if t := &pk.t[0]; fastPartition && len(pk.t) == 1 && t.flat && t.fixed != nil && ord.fast {
		pl.partitionFast(t, ord, workers, h, pos, bstart, nc, nbits)
		return
	}
	byBucket := scatterRows(workers, h, pos, n, nc, nbits)

	perm := pl.perm
	bstarts := make([][]int32, nb)
	scratches := sync.Pool{New: func() any { return new(rowScratch) }}
	parallelFor(nb, workers, func(b int) {
		lo, hi := int(bstart[b]), int(bstart[b+1])
		rows := byBucket[lo:hi]
		m := len(rows)
		if m == 0 {
			return
		}
		sc := scratches.Get().(*rowScratch)
		defer scratches.Put(sc)
		lg := sc.group(rows, h, pk)
		ng := len(sc.rep)
		starts := make([]int32, ng)
		var at int32
		for g := 0; g < ng; g++ {
			starts[g] = int32(lo) + at // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
			c := sc.cnt[g]
			sc.cnt[g] = at // reuse as the fill cursor
			at += c
		}
		seg := perm[lo:hi]
		for i, r := range rows {
			g := lg[i]
			seg[sc.cnt[g]] = r
			sc.cnt[g]++
		}
		for g := 0; g < ng; g++ {
			e := hi
			if g+1 < ng {
				e = int(starts[g+1])
			}
			ord.sort(perm[starts[g]:e], &sc.sortScratch)
		}
		bstarts[b] = starts
	})
	total := 0
	for _, s := range bstarts {
		total += len(s)
	}
	pl.starts = make([]int32, 0, total+1)
	for _, s := range bstarts {
		pl.starts = append(pl.starts, s...)
	}
	pl.starts = append(pl.starts, int32(n)) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
}

// partRec is a row carried through the scatter: the partition key's value
// (its float key for a float column), the order key, the row and the two
// null flags (bit 0: order rank, as sortPair.null; bit 1: partition key null).
type partRec struct {
	kv, ok uint64
	row    int32
	fl     uint8
}

// scatterRecs writes every row's partRec into its hash range, bucket-contiguous
// and in input order inside a range (see bucketRows).
func scatterRecs(t *tcol, ord *orderer, workers int, h []uint64, pos [][]int32, n, nc, nbits int) []partRec {
	shift := uint(64 - nbits)
	span := (n + nc - 1) / nc
	recs := make([]partRec, n)
	hasNulls := slices.ContainsFunc(t.nulls, func(w uint64) bool { return w != 0 })
	parallelFor(nc, workers, func(c int) {
		lo, hi := min(c*span, n), min((c+1)*span, n)
		p := pos[c]
		for r := lo; r < hi; r++ {
			x := h[r]
			b := x >> shift
			pr := ord.pair(int32(r))                               // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
			rec := partRec{ok: pr.key, row: int32(r), fl: pr.null} // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
			switch {
			case hasNulls && t.isNull(int32(r)): // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
				rec.fl |= 2
			case t.float:
				rec.kv = floatKey(frame.UnpackFloat(t.fixed[r]))
			default:
				rec.kv = uint64(t.fixed[r]) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
			}
			recs[p[b]] = rec
			p[b]++
		}
	})
	return recs
}

// recScratch is a worker's scratch over one hash range of carried records.
type recScratch struct {
	sortScratch
	tab    []int32
	repKV  []uint64
	repNul []bool
	cnt    []int32
	lg     []int32
	off    []int32
}

// recHash is a record's slot hash: the generic hash of a one-column key.
func recHash(kv uint64, nul bool) uint64 {
	if nul {
		return mix64(nullHash)
	}
	return mix64(mix64(kv))
}

// group gives every record of a hash range its partition: lg[i] is record
// i's group, numbered by first appearance, sc.cnt the groups' sizes and
// sc.repKV their number.
func (sc *recScratch) group(rows []partRec) (lg []int32) {
	m := len(rows)
	capacity := 1024
	sc.tab = slices.Grow(sc.tab[:0], capacity)[:capacity]
	clear(sc.tab)
	sc.repKV, sc.repNul, sc.cnt = sc.repKV[:0], sc.repNul[:0], sc.cnt[:0]
	if cap(sc.lg) < m {
		sc.lg = make([]int32, m)
	}
	lg = sc.lg[:m]
	mask := uint64(capacity - 1)
	for i := range rows {
		rc := &rows[i]
		nul := rc.fl&2 != 0
		s := recHash(rc.kv, nul) & mask
		var g int32 = -1
		for sc.tab[s] != 0 {
			gg := sc.tab[s] - 1
			if sc.repNul[gg] == nul && (nul || sc.repKV[gg] == rc.kv) {
				g = gg
				break
			}
			s = (s + 1) & mask
		}
		if g < 0 {
			g = int32(len(sc.repKV)) // #nosec G115 -- length of an in-memory buffer, bounded well below the target width
			sc.repKV = append(sc.repKV, rc.kv)
			sc.repNul = append(sc.repNul, nul)
			sc.cnt = append(sc.cnt, 0)
			sc.tab[s] = g + 1
			if len(sc.repKV)*2 > capacity {
				capacity <<= 1
				sc.tab = slices.Grow(sc.tab[:0], capacity)[:capacity]
				clear(sc.tab)
				mask = uint64(capacity - 1)
				for gi := range sc.repKV {
					u := recHash(sc.repKV[gi], sc.repNul[gi]) & mask
					for sc.tab[u] != 0 {
						u = (u + 1) & mask
					}
					sc.tab[u] = int32(gi) + 1
				}
			}
		}
		lg[i] = g
		sc.cnt[g]++
	}
	return lg
}

// partitionFast is partition for one flat fixed-width partition column and an
// orderer in fast mode. The generic bucket phase reads h[r], the key and the
// order column at r for every row of a bucket, and a bucket's rows are spread
// over the whole frame, so each is a random DRAM read (single-threaded the
// phase cost about 150 ms of 190 on 5M rows, and its CPU doubled when run on
// 12 cores, which is what a memory-bound loop does). Here the scatter, which
// already visits rows in order, writes bucket-contiguous records holding the
// key and the order pair, so the bucket phase reads only contiguous memory,
// compares keys as integers, and sorts from the carried order keys. Hashes
// are the generic ones, so buckets, group order (first appearance in a
// bucket) and the counting sort are the same and the plan is identical.
func (pl *winPlan) partitionFast(t *tcol, ord *orderer, workers int, h []uint64, pos [][]int32, bstart []int32, nc int, nbits int) {
	n := pl.n
	nb := 1 << nbits
	recs := scatterRecs(t, ord, workers, h, pos, n, nc, nbits)
	pl.peer = make([]bool, n)
	h = nil // the hashes are rederived from the carried keys per bucket

	perm := pl.perm
	bstarts := make([][]int32, nb)
	scratches := sync.Pool{New: func() any { return new(recScratch) }}
	parallelFor(nb, workers, func(b int) {
		lo, hi := int(bstart[b]), int(bstart[b+1])
		rows := recs[lo:hi]
		m := len(rows)
		if m == 0 {
			return
		}
		sc := scratches.Get().(*recScratch)
		defer scratches.Put(sc)
		lg := sc.group(rows)
		ng := len(sc.repKV)
		starts := make([]int32, ng)
		var at int32
		for g := 0; g < ng; g++ {
			starts[g] = int32(lo) + at // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
			c := sc.cnt[g]
			sc.cnt[g] = at // reuse as the fill cursor
			at += c
		}
		if cap(sc.pairs) < m {
			sc.pairs = make([]sortPair, m)
		}
		pairs := sc.pairs[:m]
		for i := range rows {
			rc := &rows[i]
			g := lg[i]
			pairs[sc.cnt[g]] = sortPair{key: rc.ok, row: rc.row, null: rc.fl & 1}
			sc.cnt[g]++
		}
		for g := 0; g < ng; g++ {
			s := int(starts[g]) - lo
			e := m
			if g+1 < ng {
				e = int(starts[g+1]) - lo
			}
			sortPairs(pairs[s:e], &sc.sortScratch)
			// Peers are equal order keys and null flags, which the sorted
			// pairs hold, so the flags come from here rather than from a
			// second pass of comparators reading the frame at random rows.
			pl.peer[lo+s] = true
			for i := s + 1; i < e; i++ {
				pl.peer[lo+i] = pairs[i].key != pairs[i-1].key || pairs[i].null != pairs[i-1].null
			}
		}
		seg := perm[lo:hi]
		for i := range pairs {
			seg[i] = pairs[i].row
		}
		bstarts[b] = starts
	})
	pl.joinStarts(bstarts)
}

// joinStarts concatenates the buckets' partition starts and closes them.
func (pl *winPlan) joinStarts(bstarts [][]int32) {
	total := 0
	for _, s := range bstarts {
		total += len(s)
	}
	pl.starts = make([]int32, 0, total+1)
	for _, s := range bstarts {
		pl.starts = append(pl.starts, s...)
	}
	pl.starts = append(pl.starts, int32(pl.n)) // #nosec G115 -- DECIMAL precision and scale, at most 38 by the source type
}

// finish derives the peer flags and the evaluation chunks.
func (pl *winPlan) finish(ord *orderer, workers int) {
	np := pl.parts()
	target := max(pl.n/(workers*8), 8192)
	p0 := 0
	for p := 0; p < np; p++ {
		if int(pl.starts[p+1]-pl.starts[p0]) >= target {
			pl.chunks = append(pl.chunks, planChunk{p0, p + 1})
			p0 = p + 1
		}
	}
	if p0 < np {
		pl.chunks = append(pl.chunks, planChunk{p0, np})
	}
	if len(ord.cols) == 0 || pl.peer != nil {
		return
	}
	pl.peer = make([]bool, pl.n)
	parallelFor(len(pl.chunks), workers, func(c int) {
		ch := pl.chunks[c]
		for p := ch.p0; p < ch.p1; p++ {
			s, e := int(pl.starts[p]), int(pl.starts[p+1])
			pl.peer[s] = true
			for i := s + 1; i < e; i++ {
				pl.peer[i] = !ord.peers(pl.perm[i-1], pl.perm[i])
			}
		}
	})
}

// ---- the plan cache --------------------------------------------------------

// A block's window columns are computed one call each, over one frame and,
// usually, one OVER clause. The cache lets them share the plan. Entries are
// keyed by the frame's identity (checked through a weak pointer, so a reused
// address cannot alias a dead frame) and dropped when the frame is collected.
type planKey struct {
	frame uintptr
	n     int
	spec  string
}

type planEntry struct {
	key   planKey
	wp    weak.Pointer[frame.Frame]
	plan  *winPlan
	ready chan struct{}
}

var (
	planMu    sync.Mutex
	planCache []*planEntry
)

const planCacheMax = 4

func planFor(in *frame.Frame, partIdx []int, order []windowOrderCol) *winPlan {
	var sb strings.Builder
	for _, p := range partIdx {
		sb.WriteString("p")
		sb.WriteString(strconv.Itoa(p))
		sb.WriteByte(',')
	}
	for _, o := range order {
		sb.WriteString("o")
		sb.WriteString(strconv.Itoa(o.idx))
		if o.desc {
			sb.WriteByte('d')
		}
		sb.WriteByte(',')
	}
	wp := weak.Make(in)
	key := planKey{frame: uintptr(unsafe.Pointer(in)), n: in.NumRows(), spec: sb.String()}
	// One build per (frame, clause): columns of a block are projected
	// concurrently and all ask at once, so the first builds and the rest wait.
	planMu.Lock()
	for _, e := range planCache {
		if e.key == key && e.wp.Value() == in {
			planMu.Unlock()
			<-e.ready
			return e.plan
		}
	}
	e := &planEntry{key: key, wp: wp, ready: make(chan struct{})}
	planCache = append(planCache, e)
	if len(planCache) > planCacheMax {
		planCache = planCache[1:]
	}
	planMu.Unlock()
	e.plan = buildPlan(in, partIdx, order, windowWorkers())
	close(e.ready)
	runtime.AddCleanup(in, func(k planKey) {
		planMu.Lock()
		defer planMu.Unlock()
		planCache = slices.DeleteFunc(planCache, func(e *planEntry) bool { return e.key == k })
	}, key)
	return e.plan
}
