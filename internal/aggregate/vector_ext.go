package aggregate

import (
	"fmt"
	"hash/maphash"
	"math"
	"slices"
	"strconv"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// The aggregates beyond the fused five, on the vector path.
//
// colAcc (vector.go) folds count, sum, avg, min and max of one column into one
// loop whose partial answers merge exactly, so it can run on per-worker tables.
// The aggregates here cannot: a streaming variance or a corr is a function of
// the order its rows arrive in, any_value and max_by pick one row, and the
// ones that keep every value (median, the sketch, collectors, DISTINCT) have
// nothing to merge until the group is whole. A plan that holds any of them
// always takes the hash-partitioned division, in which a group's rows reach
// one worker in row order, so each of these is computed once, in the row path's
// order, and the answer does not depend on the worker count.
//
// Each accumulator keeps its state as one slice indexed by group id, grown by
// append as groups are created. That is the arena: 22 aggregates over a
// partition are 22 slices (or fewer, since aggregates that read one column
// share one), not 22 objects per group.

// extAcc is one extended accumulator over a partition's groups.
type extAcc interface {
	// grow adds one group's slot.
	grow()
	// accumulate takes one vector: rows index cols (the partition's slots),
	// gids are the rows' group ids. Rows arrive in row order.
	accumulate(cols []frame.ColumnData, rows, gids []int32)
	// finish runs once after the last vector, with the group count.
	finish(groups int)
	// How sub-aggregate k answers: fixed, text, or list.
	shape(k int) outShape
	fixed(k, g int) (int64, bool)
	text(k, g int) (string, bool)
	list(k, g int, out *frame.Column)
	// failure is the error group g's answer to sub-aggregate k is, if any.
	failure(k, g int, s Spec) error
}

type outShape uint8

const (
	outFixed outShape = iota
	outText
	outList
)

// extBase supplies the answers an accumulator does not give.
type extBase struct{}

func (extBase) finish(int)                   {}
func (extBase) text(int, int) (string, bool) { return "", true }
func (extBase) list(int, int, *frame.Column) {}
func (extBase) failure(int, int, Spec) error { return nil }
func (extBase) fixed(int, int) (int64, bool) { return 0, true }

func floatBits(f float64) int64 { return frame.PackFloat(f) }

// --- moments ----------------------------------------------------------------

type momentAcc struct {
	extBase
	slot  int
	float bool
	hi    bool
	fns   []string
	st    []mom
}

func (a *momentAcc) grow()              { a.st = append(a.st, mom{}) }
func (a *momentAcc) shape(int) outShape { return outFixed }
func (a *momentAcc) fixed(k, g int) (int64, bool) {
	v, null := a.st[g].result(a.fns[k])
	return floatBits(v), null
}

func (a *momentAcc) accumulate(cols []frame.ColumnData, rows, gids []int32) {
	col := cols[a.slot]
	nulls, fixed, st := col.Nulls, col.Fixed, a.st
	switch {
	case a.float && a.hi:
		for j, i := range rows {
			if nulls[i>>6]&(1<<(uint(i)&63)) == 0 { // #nosec G115 -- i is a non-negative int32 row index of this batch; uint(i)&63 only picks its bit in the null word
				st[gids[j]].add(math.Float64frombits(uint64(fixed[i])), true) // #nosec G115 -- the float column stores IEEE-754 bits in int64; uint64 reinterprets the same 64 bits for Float64frombits
			}
		}
	case a.float:
		for j, i := range rows {
			if nulls[i>>6]&(1<<(uint(i)&63)) == 0 { // #nosec G115 -- i is a non-negative int32 row index of this batch; uint(i)&63 only picks its bit in the null word
				st[gids[j]].add(math.Float64frombits(uint64(fixed[i])), false) // #nosec G115 -- the float column stores IEEE-754 bits in int64; uint64 reinterprets the same 64 bits for Float64frombits
			}
		}
	case a.hi:
		for j, i := range rows {
			if nulls[i>>6]&(1<<(uint(i)&63)) == 0 { // #nosec G115 -- i is a non-negative int32 row index of this batch; uint(i)&63 only picks its bit in the null word
				st[gids[j]].add(float64(fixed[i]), true)
			}
		}
	default:
		for j, i := range rows {
			if nulls[i>>6]&(1<<(uint(i)&63)) == 0 { // #nosec G115 -- i is a non-negative int32 row index of this batch; uint(i)&63 only picks its bit in the null word
				st[gids[j]].add(float64(fixed[i]), false)
			}
		}
	}
}

// --- corr, covar_pop, covar_samp ---------------------------------------------

type covAcc struct {
	extBase
	sx, sy int
	fx, fy bool // float columns; otherwise int
	fns    []string
	st     []cov
}

func (a *covAcc) grow()              { a.st = append(a.st, cov{}) }
func (a *covAcc) shape(int) outShape { return outFixed }
func (a *covAcc) fixed(k, g int) (int64, bool) {
	v, null := a.st[g].result(a.fns[k])
	return floatBits(v), null
}

func (a *covAcc) failure(k, g int, s Spec) error {
	if a.fns[k] == "corr" {
		c := &a.st[g]
		if c.cn >= 2 && c.cxm*c.cym == 0 {
			return fmt.Errorf("DIVIDE_BY_ZERO: corr(%s, ...) over a column with no spread; "+
				"Spark in ANSI mode raises here rather than answering NULL", s.Column)
		}
	}
	return nil
}

func (a *covAcc) accumulate(cols []frame.ColumnData, rows, gids []int32) {
	x, y := cols[a.sx], cols[a.sy]
	st := a.st
	for j, i := range rows {
		if x.Nulls[i>>6]&(1<<(uint(i)&63)) != 0 || y.Nulls[i>>6]&(1<<(uint(i)&63)) != 0 { // #nosec G115 -- i is a non-negative int32 row index of this batch; uint(i)&63 only picks its bit in the null word
			continue
		}
		xv, yv := float64(x.Fixed[i]), float64(y.Fixed[i])
		if a.fx {
			xv = math.Float64frombits(uint64(x.Fixed[i])) // #nosec G115 -- the float column stores IEEE-754 bits in int64; uint64 reinterprets the same 64 bits for Float64frombits
		}
		if a.fy {
			yv = math.Float64frombits(uint64(y.Fixed[i])) // #nosec G115 -- the float column stores IEEE-754 bits in int64; uint64 reinterprets the same 64 bits for Float64frombits
		}
		st[gids[j]].add(xv, yv)
	}
}

// --- bool_and, bool_or, every, any -------------------------------------------

type boolAcc struct {
	extBase
	slot int
	fns  []string
	seen []uint8 // bit 0: a true was seen; bit 1: a false
}

func (a *boolAcc) grow()              { a.seen = append(a.seen, 0) }
func (a *boolAcc) shape(int) outShape { return outFixed }
func (a *boolAcc) fixed(k, g int) (int64, bool) {
	s := a.seen[g]
	if s == 0 {
		return 0, true
	}
	switch a.fns[k] {
	case "bool_and", "every":
		return b2i(s&2 == 0), false
	}
	return b2i(s&1 != 0), false
}

func b2i(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

func (a *boolAcc) accumulate(cols []frame.ColumnData, rows, gids []int32) {
	col := cols[a.slot]
	nulls, fixed, seen := col.Nulls, col.Fixed, a.seen
	for j, i := range rows {
		if nulls[i>>6]&(1<<(uint(i)&63)) == 0 { // #nosec G115 -- i is a non-negative int32 row index of this batch; uint(i)&63 only picks its bit in the null word
			if fixed[i] != 0 {
				seen[gids[j]] |= 1
			} else {
				seen[gids[j]] |= 2
			}
		}
	}
}

// --- min, max of text, dates and timestamps -------------------------------------

// extremeAcc keeps the smallest and largest value of one column per group, for
// the kinds colAcc does not fold: strings, ordered as the row path orders them
// (byte order of the text), and dates and timestamps, ordered by their stored
// instants. Nulls are skipped; a group with no value answers null.
type extremeAcc struct {
	extBase
	slot  int
	text_ bool
	fns   []string // "min" or "max", per sub-aggregate
	has   []bool
	mnI   []int64
	mxI   []int64
	mnS   []string
	mxS   []string
}

func (a *extremeAcc) grow() {
	a.has = append(a.has, false)
	if a.text_ {
		a.mnS, a.mxS = append(a.mnS, ""), append(a.mxS, "")
	} else {
		a.mnI, a.mxI = append(a.mnI, 0), append(a.mxI, 0)
	}
}

func (a *extremeAcc) shape(int) outShape {
	if a.text_ {
		return outText
	}
	return outFixed
}

func (a *extremeAcc) fixed(k, g int) (int64, bool) {
	if !a.has[g] {
		return 0, true
	}
	if a.fns[k] == "min" {
		return a.mnI[g], false
	}
	return a.mxI[g], false
}

func (a *extremeAcc) text(k, g int) (string, bool) {
	if !a.has[g] {
		return "", true
	}
	if a.fns[k] == "min" {
		return a.mnS[g], false
	}
	return a.mxS[g], false
}

func (a *extremeAcc) accumulate(cols []frame.ColumnData, rows, gids []int32) {
	col := cols[a.slot]
	nulls, has := col.Nulls, a.has
	if a.text_ {
		text := col.Text
		for j, i := range rows {
			if nulls[i>>6]&(1<<(uint(i)&63)) != 0 { // #nosec G115 -- i is a non-negative int32 row index of this batch; uint(i)&63 only picks its bit in the null word
				continue
			}
			g, v := gids[j], text[i]
			if !has[g] {
				has[g], a.mnS[g], a.mxS[g] = true, v, v
				continue
			}
			if v < a.mnS[g] {
				a.mnS[g] = v
			}
			if v > a.mxS[g] {
				a.mxS[g] = v
			}
		}
		return
	}
	fixed := col.Fixed
	for j, i := range rows {
		if nulls[i>>6]&(1<<(uint(i)&63)) != 0 { // #nosec G115 -- i is a non-negative int32 row index of this batch; uint(i)&63 only picks its bit in the null word
			continue
		}
		g, v := gids[j], fixed[i]
		if !has[g] {
			has[g], a.mnI[g], a.mxI[g] = true, v, v
			continue
		}
		if v < a.mnI[g] {
			a.mnI[g] = v
		}
		if v > a.mxI[g] {
			a.mxI[g] = v
		}
	}
}

// --- first, last, any_value ---------------------------------------------------

type firstAcc struct {
	extBase
	slot        int
	text_       bool // string column
	last        bool
	ignoreNulls bool
	state       []uint8 // bit 0: a row was taken; bit 1: it was NULL
	fx          []int64
	tx          []string
}

func (a *firstAcc) grow() {
	a.state = append(a.state, 0)
	if a.text_ {
		a.tx = append(a.tx, "")
	} else {
		a.fx = append(a.fx, 0)
	}
}

func (a *firstAcc) shape(int) outShape {
	if a.text_ {
		return outText
	}
	return outFixed
}

func (a *firstAcc) fixed(_, g int) (int64, bool) { return a.fx[g], a.state[g] != 1 }
func (a *firstAcc) text(_, g int) (string, bool) { return a.tx[g], a.state[g] != 1 }

func (a *firstAcc) accumulate(cols []frame.ColumnData, rows, gids []int32) {
	col := cols[a.slot]
	for j, i := range rows {
		g := gids[j]
		null := col.Nulls[i>>6]&(1<<(uint(i)&63)) != 0 // #nosec G115 -- i is a non-negative int32 row index of this batch; uint(i)&63 only picks its bit in the null word
		if null && a.ignoreNulls {
			continue
		}
		if !a.last && a.state[g] != 0 {
			continue
		}
		if null {
			a.state[g] = 3
			continue
		}
		a.state[g] = 1
		if a.text_ {
			a.tx[g] = col.Text[i]
		} else {
			a.fx[g] = col.Fixed[i]
		}
	}
}

// --- max_by, min_by -----------------------------------------------------------

// byState is one group's best ordering value so far and the value that
// travelled with it. Ties go to the later row, which is what Spark does
// (distinct_test.go, TestMaxByMinByTiesAndNulls).
type byState struct {
	have    bool
	valNull bool
	ordI    int64
	ordF    float64
	valI    int64
	valS    string
}

type byAcc struct {
	extBase
	val, ord int
	text_    bool
	float    bool // the ordering column is a float
	max      bool
	st       []byState
}

func (a *byAcc) grow() { a.st = append(a.st, byState{}) }
func (a *byAcc) shape(int) outShape {
	if a.text_ {
		return outText
	}
	return outFixed
}
func (a *byAcc) fixed(_, g int) (int64, bool) {
	s := &a.st[g]
	return s.valI, !s.have || s.valNull
}
func (a *byAcc) text(_, g int) (string, bool) {
	s := &a.st[g]
	return s.valS, !s.have || s.valNull
}

// cmpFloat orders as Spark orders doubles: NaN above everything, equal to
// itself; -0 equal to 0.
func cmpFloat(x, y float64) int {
	xn, yn := x != x, y != y
	switch {
	case xn && yn:
		return 0
	case xn:
		return 1
	case yn:
		return -1
	case x < y:
		return -1
	case y < x:
		return 1
	}
	return 0
}

func (a *byAcc) accumulate(cols []frame.ColumnData, rows, gids []int32) {
	vc, oc := cols[a.val], cols[a.ord]
	for j, i := range rows {
		if oc.Nulls[i>>6]&(1<<(uint(i)&63)) != 0 { // #nosec G115 -- i is a non-negative int32 row index of this batch; uint(i)&63 only picks its bit in the null word
			continue // a NULL ordering value is ignored
		}
		s := &a.st[gids[j]]
		var c int
		if a.float {
			o := math.Float64frombits(uint64(oc.Fixed[i])) // #nosec G115 -- the float column stores IEEE-754 bits in int64; uint64 reinterprets the same 64 bits for Float64frombits
			if s.have {
				c = cmpFloat(o, s.ordF)
			}
			if !s.have || (a.max && c >= 0) || (!a.max && c <= 0) {
				s.ordF = o
			} else {
				continue
			}
		} else {
			o := oc.Fixed[i]
			if s.have {
				switch {
				case o < s.ordI:
					c = -1
				case o > s.ordI:
					c = 1
				}
			}
			if !s.have || (a.max && c >= 0) || (!a.max && c <= 0) {
				s.ordI = o
			} else {
				continue
			}
		}
		s.have = true
		s.valNull = vc.Nulls[i>>6]&(1<<(uint(i)&63)) != 0 // #nosec G115 -- i is a non-negative int32 row index of this batch; uint(i)&63 only picks its bit in the null word
		if !s.valNull {
			if a.text_ {
				s.valS = vc.Text[i]
			} else {
				s.valI = vc.Fixed[i]
			}
		}
	}
}

// --- gathered: every non-null value of a group, then a pass per group ---------

// run is one group's non-null values in row order: packed cells, or strings.
type run struct {
	f []int64
	s []string
}

func (r run) len() int {
	if r.s != nil {
		return len(r.s)
	}
	return len(r.f)
}

// gatherer is one aggregate answered from a group's whole run.
type gatherer interface {
	begin(groups int)
	group(g int, r run)
	shape() outShape
	fixed(g int) (int64, bool)
	text(g int) (string, bool)
	list(g int, out *frame.Column)
	failure(g int, s Spec) error
}

// gatherAcc records (group, value) for every non-null value of one column,
// puts them in group order with a counting sort (which keeps row order inside
// a group, the order the row path would have fed them in), and hands each
// group's run to the aggregates that asked for this column. Several aggregates
// of one column share the one buffer.
type gatherAcc struct {
	extBase
	slot  int
	text_ bool
	want  int // rows the partition will see, to size the buffers
	subs  []gatherer
	buf   pairBuf
	begun bool
}

func (a *gatherAcc) grow()                        {}
func (a *gatherAcc) shape(k int) outShape         { return a.subs[k].shape() }
func (a *gatherAcc) fixed(k, g int) (int64, bool) { return a.subs[k].fixed(g) }
func (a *gatherAcc) text(k, g int) (string, bool) { return a.subs[k].text(g) }
func (a *gatherAcc) list(k, g int, out *frame.Column) {
	a.subs[k].list(g, out)
}
func (a *gatherAcc) failure(k, g int, s Spec) error { return a.subs[k].failure(g, s) }

func (a *gatherAcc) accumulate(cols []frame.ColumnData, rows, gids []int32) {
	if !a.begun {
		a.begun = true
		a.buf = pairBuf{text: a.text_, first: a.want}
	}
	col := cols[a.slot]
	nulls := col.Nulls
	if a.text_ {
		for j, i := range rows {
			if nulls[i>>6]&(1<<(uint(i)&63)) == 0 { // #nosec G115 -- i is a non-negative int32 row index of this batch; uint(i)&63 only picks its bit in the null word
				a.buf.addText(gids[j], col.Text[i])
			}
		}
		return
	}
	for j, i := range rows {
		if nulls[i>>6]&(1<<(uint(i)&63)) == 0 { // #nosec G115 -- i is a non-negative int32 row index of this batch; uint(i)&63 only picks its bit in the null word
			a.buf.addFixed(gids[j], col.Fixed[i])
		}
	}
}

func (a *gatherAcc) finish(groups int) {
	b := &a.buf
	b.done()
	off := make([]int32, groups+1)
	for _, gs := range b.gid {
		for _, g := range gs {
			off[g+1]++
		}
	}
	for g := 0; g < groups; g++ {
		off[g+1] += off[g]
	}
	pos := make([]int32, groups)
	copy(pos, off[:groups])
	var sf []int64
	var st []string
	if a.text_ {
		st = make([]string, b.n)
		for c, gs := range b.gid {
			ts := b.tx[c]
			for i, g := range gs {
				st[pos[g]] = ts[i]
				pos[g]++
			}
			b.release(c)
		}
	} else {
		sf = make([]int64, b.n)
		for c, gs := range b.gid {
			xs := b.fx[c]
			for i, g := range gs {
				sf[pos[g]] = xs[i]
				pos[g]++
			}
			b.release(c)
		}
	}
	b.reset()
	for _, s := range a.subs {
		s.begin(groups)
	}
	shareSorts(a.subs)
	for g := 0; g < groups; g++ {
		var r run
		if a.text_ {
			r.s = st[off[g]:off[g+1]:off[g+1]]
			if r.s == nil {
				r.s = []string{}
			}
		} else {
			r.f = sf[off[g]:off[g+1]:off[g+1]]
			if r.f == nil {
				r.f = []int64{}
			}
		}
		for _, s := range a.subs {
			s.group(g, r)
		}
	}
}

// shareSorts links the median and the float percentile_approx of one column
// to one sortShare, when there is a median and at least one of the latter.
func shareSorts(subs []gatherer) {
	var med, apx []*sketch
	for _, s := range subs {
		if k, ok := s.(*sketch); ok && !k.int_ {
			if k.median {
				med = append(med, k)
			} else {
				apx = append(apx, k)
			}
		}
	}
	if len(med) == 0 || len(apx) == 0 {
		return
	}
	sh := &sortShare{g: -1}
	for _, k := range append(med, apx...) {
		k.share = sh
	}
}

type gbase struct{}

func (gbase) fixed(int) (int64, bool) { return 0, true }
func (gbase) text(int) (string, bool) { return "", true }
func (gbase) list(int, *frame.Column) {}
func (gbase) failure(int, Spec) error { return nil }

// --- distinct sets ------------------------------------------------------------

// keyBits is the packed cell's identity for DISTINCT and the collectors: its
// bits, except that every NaN is one value (Value.Key renders them all "NaN").
func keyBits(float bool, x int64) int64 {
	if float && x&0x7fffffffffffffff > 0x7ff0000000000000 {
		return 0x7ff8000000000000
	}
	return x
}

// fixedSet is an open-addressing set of int64 for one group at a time. The
// table is reused from group to group: a slot belongs to the current group
// when its stamp equals the current epoch, so starting a group costs nothing.
type fixedSet struct {
	keys  []int64
	stamp []uint32
	epoch uint32
	mask  uint64
}

func (s *fixedSet) begin(n int) {
	c := 16
	for c < 2*n {
		c <<= 1
	}
	if c > len(s.keys) {
		s.keys = make([]int64, c)
		s.stamp = make([]uint32, c)
		s.epoch = 0
	}
	s.mask = uint64(c - 1) // #nosec G115 -- c is a power of two >= 16, so c-1 is positive
	s.epoch++
	if s.epoch == 0 {
		clear(s.stamp)
		s.epoch = 1
	}
}

// add inserts k and reports whether it was new.
func (s *fixedSet) add(k int64) bool {
	i := mix(k) & s.mask
	for {
		if s.stamp[i] != s.epoch {
			s.stamp[i], s.keys[i] = s.epoch, k
			return true
		}
		if s.keys[i] == k {
			return false
		}
		i = (i + 1) & s.mask
	}
}

// textSet is fixedSet for strings.
type textSet struct {
	keys  []string
	stamp []uint32
	epoch uint32
	mask  uint64
}

func (s *textSet) begin(n int) {
	c := 16
	for c < 2*n {
		c <<= 1
	}
	if c > len(s.keys) {
		s.keys = make([]string, c)
		s.stamp = make([]uint32, c)
		s.epoch = 0
	}
	s.mask = uint64(c - 1) // #nosec G115 -- c is a power of two >= 16, so c-1 is positive
	s.epoch++
	if s.epoch == 0 {
		clear(s.stamp)
		s.epoch = 1
	}
}

func (s *textSet) add(k string) bool {
	i := (maphash.String(dictSeed, k) * 0x9e3779b97f4a7c15) >> 20 & s.mask
	for {
		if s.stamp[i] != s.epoch {
			s.stamp[i], s.keys[i] = s.epoch, k
			return true
		}
		if s.keys[i] == k {
			return false
		}
		i = (i + 1) & s.mask
	}
}

// smallRun is the run length up to which a group's distinct values are found
// by comparing against the ones already kept, without a table.
const smallRun = 12

// firstSeenFixed appends to dst the distinct cells of r in first-seen order.
// dst may already hold earlier groups' values, which end at from.
func firstSeenFixed(set *fixedSet, float bool, r []int64, dst []int64, from int) []int64 {
	if len(r) <= smallRun {
	next:
		for _, x := range r {
			x = keyBits(float, x)
			for _, y := range dst[from:] {
				if y == x {
					continue next
				}
			}
			dst = append(dst, x)
		}
		return dst
	}
	set.begin(len(r))
	for _, x := range r {
		x = keyBits(float, x)
		if set.add(x) {
			dst = append(dst, x)
		}
	}
	return dst
}

func firstSeenText(set *textSet, r []string, dst []string, from int) []string {
	if len(r) <= smallRun {
	next:
		for _, x := range r {
			for _, y := range dst[from:] {
				if y == x {
					continue next
				}
			}
			dst = append(dst, x)
		}
		return dst
	}
	set.begin(len(r))
	for _, x := range r {
		if set.add(x) {
			dst = append(dst, x)
		}
	}
	return dst
}

// countDistinct is count(DISTINCT x) and approx_count_distinct(x), which this
// engine answers exactly.
type countDistinct struct {
	gbase
	float bool
	fs    fixedSet
	ts    textSet
	n     []int64
	buf   []int64
	sbuf  []string
}

func (d *countDistinct) begin(groups int) { d.n = make([]int64, groups) }
func (d *countDistinct) shape() outShape  { return outFixed }
func (d *countDistinct) fixed(g int) (int64, bool) {
	return d.n[g], false
}

func (d *countDistinct) group(g int, r run) {
	if r.s != nil && len(r.s) >= bigRun {
		d.n[g] = int64(countDistinctText(r.s))
		return
	}
	if r.s == nil && len(r.f) >= bigRun {
		d.n[g] = int64(countDistinctFixed(r.f, d.float))
		return
	}
	if r.s != nil {
		d.sbuf = firstSeenText(&d.ts, r.s, d.sbuf[:0], 0)
		d.n[g] = int64(len(d.sbuf))
		return
	}
	d.buf = firstSeenFixed(&d.fs, d.float, r.f, d.buf[:0], 0)
	d.n[g] = int64(len(d.buf))
}

// sumDistinct is sum, avg, try_sum and try_avg over the distinct values of an
// integer or float column, added in first-seen order as the row path adds them.
type sumDistinct struct {
	gbase
	fn    string
	float bool
	fs    fixedSet
	buf   []int64
	n     []int64
	sumI  []int64
	sumF  []float64
	over  []bool
}

func (d *sumDistinct) begin(groups int) {
	d.n = make([]int64, groups)
	d.sumF = make([]float64, groups)
	if !d.float {
		d.sumI = make([]int64, groups)
		d.over = make([]bool, groups)
	}
}
func (d *sumDistinct) shape() outShape { return outFixed }

func (d *sumDistinct) group(g int, r run) {
	d.buf = firstSeenFixed(&d.fs, d.float, r.f, d.buf[:0], 0)
	d.n[g] = int64(len(d.buf))
	if d.float {
		var s binned
		for _, x := range d.buf {
			s.add(math.Float64frombits(uint64(x))) // #nosec G115 -- the float column stores IEEE-754 bits in int64; uint64 reinterprets the same 64 bits for Float64frombits
		}
		d.sumF[g] = s.float()
		return
	}
	var si int64
	var sf float64
	over := false
	for _, x := range d.buf {
		sf += float64(x)
		if !over {
			if s := si + x; (s > si) == (x > 0) {
				si = s
			} else {
				over = true
			}
		}
	}
	d.sumI[g], d.sumF[g], d.over[g] = si, sf, over
}

func (d *sumDistinct) fixed(g int) (int64, bool) {
	if d.n[g] == 0 {
		return 0, true
	}
	sum := d.fn == "sum" || d.fn == "try_sum"
	if d.float {
		if sum {
			return floatBits(d.sumF[g]), false
		}
		return floatBits(d.sumF[g] / float64(d.n[g])), false
	}
	if sum {
		if d.over[g] {
			return 0, true
		}
		return d.sumI[g], false
	}
	return floatBits(d.sumF[g] / float64(d.n[g])), false
}

func (d *sumDistinct) failure(g int, s Spec) error {
	if !d.float && s.Fn == "sum" && d.over != nil && d.over[g] {
		return overflowError(s.Fn, s.Column)
	}
	return nil
}

// sketch is median and percentile_approx.
type sketch struct {
	gbase
	median bool
	int_   bool // percentile_approx of an integer column answers an integer
	pct    float64
	rel    float64
	q      *quantileSummaries
	vals   []float64
	res    []float64
	has    []bool
	share  *sortShare
}

// sortShare is one group's values as floats, sorted once for the median and
// the percentile_approx of the same column. Both sort the same sequence with
// the same sort (the sketch's fold sorts its buffer, and a group below the
// buffer size is folded exactly once, whole), so the sorted copy is the
// same array bit for bit, -0 against 0 included; the median reads it and the
// sketch is handed it as an already sorted buffer. On the aggregate_wide
// shape the two sorts were 0.85 s of a 1.2 s single-thread finish.
type sortShare struct {
	g      int
	vals   []float64
	sorted []float64
}

// get returns the group's values sorted, converting and sorting only the
// first time the group is asked for.
func (s *sortShare) get(g int, r run) []float64 {
	if s.g == g {
		return s.sorted
	}
	s.g = g
	v := s.vals[:0]
	for _, x := range r.f {
		v = append(v, math.Float64frombits(uint64(x))) // #nosec G115 -- the float column stores IEEE-754 bits in int64; uint64 reinterprets the same 64 bits for Float64frombits
	}
	s.vals = v
	slices.Sort(v)
	s.sorted = v
	return v
}

func (d *sketch) begin(groups int) {
	d.res = make([]float64, groups)
	d.has = make([]bool, groups)
}
func (d *sketch) shape() outShape { return outFixed }

func (d *sketch) group(g int, r run) {
	if len(r.f) == 0 {
		return
	}
	d.has[g] = true
	if d.median && d.share != nil {
		v := d.share.get(g, r)
		mid := len(v) / 2
		if len(v)%2 == 0 {
			d.res[g] = (v[mid-1] + v[mid]) / 2
		} else {
			d.res[g] = v[mid]
		}
		return
	}
	if d.median {
		v := d.vals[:0]
		for _, x := range r.f {
			v = append(v, math.Float64frombits(uint64(x))) // #nosec G115 -- the float column stores IEEE-754 bits in int64; uint64 reinterprets the same 64 bits for Float64frombits
		}
		d.vals = v
		slices.Sort(v)
		mid := len(v) / 2
		if len(v)%2 == 0 {
			d.res[g] = (v[mid-1] + v[mid]) / 2
		} else {
			d.res[g] = v[mid]
		}
		return
	}
	if d.q == nil {
		d.q = newQuantileSummaries(d.rel)
	}
	q := d.q
	q.sampled, q.count, q.head = q.sampled[:0], 0, q.head[:0]
	if d.share != nil && len(r.f) < defaultHeadSize {
		q.head = append(q.head, d.share.get(g, r)...)
		q.headSorted = true
		q.compress()
		v, ok := q.query(d.pct)
		d.has[g], d.res[g] = ok, v
		return
	}
	vals := d.vals[:0]
	for _, x := range r.f {
		if d.int_ {
			vals = append(vals, float64(x))
		} else {
			vals = append(vals, math.Float64frombits(uint64(x))) // #nosec G115 -- the float column stores IEEE-754 bits in int64; uint64 reinterprets the same 64 bits for Float64frombits
		}
	}
	d.vals = vals
	q.insertAll(vals)
	q.compress()
	v, ok := q.query(d.pct)
	d.has[g], d.res[g] = ok, v
}

func (d *sketch) fixed(g int) (int64, bool) {
	if !d.has[g] {
		return 0, true
	}
	if d.int_ {
		return int64(d.res[g]), false
	}
	return floatBits(d.res[g]), false
}

// collector is collect_list and collect_set.
type collector struct {
	gbase
	set   bool
	float bool
	text_ bool
	fs    fixedSet
	ts    textSet
	off   []int32
	cf    []int64
	ct    []string
}

func (d *collector) begin(groups int) {
	d.off = make([]int32, 1, groups+1)
	d.cf, d.ct = d.cf[:0], d.ct[:0]
}
func (d *collector) shape() outShape { return outList }

func (d *collector) group(g int, r run) {
	switch {
	case d.text_ && d.set:
		d.ct = firstSeenText(&d.ts, r.s, d.ct, len(d.ct))
	case d.text_:
		d.ct = append(d.ct, r.s...)
	case d.set:
		d.cf = firstSeenFixed(&d.fs, d.float, r.f, d.cf, len(d.cf))
	default:
		d.cf = append(d.cf, r.f...)
	}
	n := len(d.cf)
	if d.text_ {
		n = len(d.ct)
	}
	d.off = append(d.off, int32(n)) // #nosec G115 -- n counts the values collected, at most one per input row, and input rows are capped at MaxInt32 (vectorisable, FeedPrepared)
}

func (d *collector) list(g int, out *frame.Column) {
	lo, hi := d.off[g], d.off[g+1]
	if d.text_ {
		out.AppendListText(d.ct[lo:hi])
		return
	}
	out.AppendListFixed(d.cf[lo:hi])
}

// listaggOf is listagg: the group's values joined by the delimiter, once, at
// the end.
type listaggOf struct {
	gbase
	kind  frame.Kind
	delim string
	res   []string
	has   []bool
	buf   []byte
}

func (d *listaggOf) begin(groups int) {
	d.res = make([]string, groups)
	d.has = make([]bool, groups)
}
func (d *listaggOf) shape() outShape { return outText }

func (d *listaggOf) group(g int, r run) {
	n := r.len()
	if n == 0 {
		return
	}
	d.has[g] = true
	if d.kind == frame.KindString && n == 1 {
		d.res[g] = r.s[0]
		return
	}
	b := d.buf[:0]
	for i := 0; i < n; i++ {
		if i > 0 {
			b = append(b, d.delim...)
		}
		switch d.kind {
		case frame.KindString:
			b = append(b, r.s[i]...)
		case frame.KindInt:
			b = strconv.AppendInt(b, r.f[i], 10)
		default: // bool
			b = strconv.AppendBool(b, r.f[i] != 0)
		}
	}
	d.buf = b
	d.res[g] = string(b)
}

func (d *listaggOf) text(g int) (string, bool) { return d.res[g], !d.has[g] }
