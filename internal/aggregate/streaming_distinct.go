package aggregate

import (
	"hash/maphash"
	"sync"

	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/memory"
)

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
func pairHash(g int64, x int64) uint64 { return mix(x + int64(uint64(g)*distinctSalt)) } // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length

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
					if nulls[i>>6]&(1<<(uint(i)&63)) != 0 { // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
						continue
					}
					g, str := tag|int64(gs[j]), col.Text[i]
					h := pairHash(g, int64(maphash.String(dictSeed, str))) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
					bufs[h>>(64-distinctBucketBits)].addText(g, str, h)
				}
				continue
			}
			for j, i := range rows {
				if nulls[i>>6]&(1<<(uint(i)&63)) != 0 { // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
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
						h := pairHash(x, int64(maphash.String(dictSeed, pb.tx[c][i]))) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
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
	s.mask = uint64(c - 1) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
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
