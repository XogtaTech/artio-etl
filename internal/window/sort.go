package window

import (
	"math"
	"slices"
)

// The window's ordering, typed.
//
// A window orders rows by (partition key, order keys, input position). The
// first version sorted each partition with a comparator closure that went
// through frame.Value for every comparison; this one lowers an order column
// to an unsigned 64-bit key whose numeric order is the column's order, and
// sorts (key, row) pairs. Two orders are equal exactly when their keys and
// null flags are, so the same pair also answers "are these peers".
//
// Ties keep their input order — in the pair sort the row index is the last
// tiebreak and the radix passes are stable — in both directions: DESC flips
// the key, never the row.

// sortPair is one row of a partition lowered to its sort key. null is the
// rank of the row's null flag: under ASC a null sorts first (0), under DESC
// last (1), which is Spark's default (nulls are smaller than any value).
type sortPair struct {
	key  uint64
	row  int32
	null uint8
}

func pairLess(a, b sortPair) bool {
	if a.null != b.null {
		return a.null < b.null
	}
	if a.key != b.key {
		return a.key < b.key
	}
	return a.row < b.row
}

func pairCmp(a, b sortPair) int {
	switch {
	case pairLess(a, b):
		return -1
	case pairLess(b, a):
		return 1
	}
	return 0
}

// floatKey maps a float64 to an unsigned key ordered as Spark orders doubles:
// -0 equals 0 and NaN is larger than everything, itself included once.
func floatKey(f float64) uint64 {
	switch {
	case f != f:
		return math.MaxUint64
	case f == 0:
		f = 0
	}
	b := math.Float64bits(f)
	if b>>63 != 0 {
		return ^b
	}
	return b | 1<<63
}

// sortScratch is one worker's reusable buffers.
type sortScratch struct {
	pairs, alt []sortPair
}

// sortPairs orders p by (null, key, row). Small runs are insertion sorted —
// the common partition is a few dozen rows — mid-sized runs go to pdqsort and
// large ones to an LSD radix sort that skips every byte position on which all
// keys agree.
func sortPairs(p []sortPair, sc *sortScratch) {
	m := len(p)
	switch {
	case m < 2:
		return
	case m <= 24:
		for i := 1; i < m; i++ {
			x := p[i]
			j := i
			for j > 0 && pairLess(x, p[j-1]) {
				p[j] = p[j-1]
				j--
			}
			p[j] = x
		}
		return
	case m < 2048:
		slices.SortFunc(p, pairCmp)
		return
	}
	if cap(sc.alt) < m {
		sc.alt = make([]sortPair, m)
	}
	src, dst := p, sc.alt[:m]
	var hist [8][256]int32
	anyNull := false
	for _, x := range p {
		k := x.key
		for b := 0; b < 8; b++ {
			hist[b][byte(k>>(8*b))]++ // #nosec G115 -- radix digit b of the 64-bit key: truncation to the byte is the point
		}
		if x.null != 0 {
			anyNull = true
		}
	}
	for b := 0; b < 8; b++ {
		h := &hist[b]
		if h[byte(src[0].key>>(8*b))] == int32(m) { // #nosec G115 -- radix digit b of the key (byte truncation intended); m is one partition's length, <= the block's MaxInt32 rows
			continue
		}
		var sum int32
		for i := range h {
			c := h[i]
			h[i] = sum
			sum += c
		}
		for _, x := range src {
			d := byte(x.key >> (8 * b)) // #nosec G115 -- radix digit b of the 64-bit key: truncation to the byte is the point
			dst[h[d]] = x
			h[d]++
		}
		src, dst = dst, src
	}
	if anyNull {
		var zeros int32
		for _, x := range src {
			if x.null == 0 {
				zeros++
			}
		}
		z, o := int32(0), zeros
		for _, x := range src {
			if x.null == 0 {
				dst[z] = x
				z++
			} else {
				dst[o] = x
				o++
			}
		}
		src, dst = dst, src
	}
	if &src[0] != &p[0] {
		copy(p, src)
	}
}
