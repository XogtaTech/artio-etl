package aggregate

import "math"

// A float sum whose bits do not depend on the order its values are added in.
//
// Adding doubles is not associative, so a sum over rows dealt out to workers,
// or cut into batches at different places, can differ in its last digit from
// one run to the next. DuckDB documents this of its parallel sum and average;
// Polars' streaming engine has the same. This engine's answer is the binned
// (indexed) floating-point number of Ahrens, Demmel and Nguyen (ReproBLAS,
// "Algorithms for Efficient Reproducible Floating Point Summation", 2020): a
// value is split by exponent into bins 40 bits wide and each bin's part is
// added exactly into a fixed-width accumulator of three bins ("folds") with a
// carry each, so two sums of the same values in any order, or merged from any
// partial sums, hold the same bits and convert to the same double. The result
// is accurate to within a few units in the last place of the exact sum (far
// closer than a plain running sum, which loses a digit per decade of rows),
// and it is the same on one core or forty-eight.
//
// This is a port of ReproBLAS's double-precision binned routines (dmdupdate,
// dmddeposit, dmrenorm, dmdmadd, ddmconv), with the fold fixed at three.
// Requires round-to-nearest, which Go has.
//
// Source: ReproBLAS v2.1.0 (https://github.com/willow-ahrens/ReproBLAS),
// Copyright (c) 2016, University of California, under a three-clause BSD
// licence whose notice and text are reproduced in THIRD_PARTY_NOTICES.md.
type binned struct {
	pri [binnedFold]float64
	car [binnedFold]float64
	// pending counts the deposits since the last renorm: a bin takes
	// binnedEndurance of them before its primary must be renormalised, so a
	// running sum renormalises once per thousands of rows, not per row.
	pending uint16
}

const (
	binnedFold = 3
	// the bins: 40 bits wide, over the double's exponent range
	binnedWidth    = 40
	binnedMantissa = 53
	binnedMaxExp   = 1024
	binnedExpBias  = binnedMaxExp - 2
	binnedMaxIndex = ((binnedMaxExp + 1021 + binnedMantissa - 1) / binnedWidth) - 1 // 51
	binnedMaxFold  = binnedMaxIndex + 1
	// binnedEndurance is how many deposits a bin takes before it must be
	// renormalised: 2^(53-40-2).
	binnedEndurance   = 1 << (binnedMantissa - binnedWidth - 2)
	binnedCompression = 1.0 / (1 << (binnedMantissa - binnedWidth + 1))
	binnedExpansion   = 1.0 * (1 << (binnedMantissa - binnedWidth + 1))
)

// binnedBins[i] is the reference value of bin i: 0.75 times a power of two,
// whose top bits anchor the bin's primary so that additions below it round
// exactly.
var binnedBins = func() [binnedMaxIndex + binnedMaxFold]float64 {
	var b [binnedMaxIndex + binnedMaxFold]float64
	b[0] = 2.0 * math.Ldexp(0.75, binnedMaxExp-1)
	i := 1
	for ; i <= binnedMaxIndex; i++ {
		b[i] = math.Ldexp(0.75, binnedMaxExp+binnedMantissa-binnedWidth+1-i*binnedWidth)
	}
	for ; i < len(b); i++ {
		b[i] = b[i-1]
	}
	return b
}()

func expBits(x float64) int {
	return int((math.Float64bits(x) >> (binnedMantissa - 1)) & (2*binnedMaxExp - 1))
}
func nanInf(x float64) bool { return expBits(x) == 2*binnedMaxExp-1 }

// indexByExp is indexOf by the double's exponent bits, for a normal double.
var indexByExp = func() [2 * binnedMaxExp]int8 {
	var t [2 * binnedMaxExp]int8
	for e := range t {
		t[e] = int8(((binnedMaxExp + binnedExpBias) - e) / binnedWidth)
	}
	return t
}()

// indexOf is the bin a double belongs in; higher indices are smaller bins.
func indexOf(x float64) int {
	e := expBits(x)
	if e == 0 {
		if x == 0 {
			return binnedMaxIndex
		}
		_, e2 := math.Frexp(x)
		return min((binnedMaxExp-e2)/binnedWidth, binnedMaxIndex)
	}
	return int(indexByExp[e])
}

// index is the bin the accumulator's first fold stands in.
func (b *binned) index() int {
	return ((binnedMaxExp + binnedMantissa - binnedWidth + 1 + binnedExpBias) - expBits(b.pri[0])) / binnedWidth
}

func (b *binned) index0() bool { return expBits(b.pri[0]) == binnedMaxExp+binnedExpBias }

// update moves the accumulator to bins that can take x (dmdupdate).
func (b *binned) update(x float64) {
	if nanInf(b.pri[0]) {
		return
	}
	xi := indexOf(x)
	if b.pri[0] == 0 {
		for i := 0; i < binnedFold; i++ {
			b.pri[i], b.car[i] = binnedBins[xi+i], 0
		}
		return
	}
	shift := b.index() - xi
	if shift > 0 {
		i := binnedFold - 1
		for ; i >= shift; i-- {
			b.pri[i], b.car[i] = b.pri[i-shift], b.car[i-shift]
		}
		for j := 0; j < i+1; j++ {
			b.pri[j], b.car[j] = binnedBins[xi+j], 0
		}
	}
}

// deposit adds x, whose index is not below the accumulator's (dmddeposit).
// After at most binnedEndurance deposits the accumulator must renorm.
func (b *binned) deposit(x float64) {
	if nanInf(x) || nanInf(b.pri[0]) {
		b.pri[0] += x
		return
	}
	odd := func(v float64) float64 { return math.Float64frombits(math.Float64bits(v) | 1) }
	i := 0
	if b.index0() {
		m := b.pri[0]
		q := odd(x*binnedCompression) + m
		b.pri[0] = q
		m -= q
		m *= binnedExpansion * 0.5
		x += m
		x += m
		i = 1
	}
	for ; i < binnedFold-1; i++ {
		m := b.pri[i]
		q := odd(x) + m
		b.pri[i] = q
		m -= q
		x += m
	}
	b.pri[binnedFold-1] += odd(x)
}

// renorm moves what the primaries have gathered into the carries (dmrenorm).
func (b *binned) renorm() {
	if b.pri[0] == 0 || nanInf(b.pri[0]) {
		return
	}
	for i := 0; i < binnedFold; i++ {
		bits := math.Float64bits(b.pri[i])
		b.car[i] += float64(int((bits>>(binnedMantissa-3))&3) - 2)
		bits &^= 1 << (binnedMantissa - 3)
		bits |= 1 << (binnedMantissa - 2)
		b.pri[i] = math.Float64frombits(bits)
	}
}

// add is b += x. The accumulator is renormalised only when a larger value
// moves its bins, when a bin has taken binnedEndurance deposits, and before
// it is merged or read.
func (b *binned) add(x float64) {
	if b.pri[0] == 0 || indexOf(x) < b.index() {
		b.settle()
		b.update(x)
	}
	b.deposit(x)
	b.pending++
	if b.pending >= binnedEndurance {
		b.settle()
	}
}

// settle renormalises after any pending deposits.
func (b *binned) settle() {
	if b.pending != 0 {
		b.renorm()
		b.pending = 0
	}
}

// merge is b += o (dmdmadd).
func (b *binned) merge(o *binned) {
	b.settle()
	o.settle()
	if o.pri[0] == 0 {
		return
	}
	if b.pri[0] == 0 {
		*b = *o
		return
	}
	if nanInf(o.pri[0]) || nanInf(b.pri[0]) {
		b.pri[0] += o.pri[0]
		return
	}
	oi, bi := o.index(), b.index()
	shift := bi - oi
	if shift > 0 {
		bins := binnedBins[bi:]
		for i := binnedFold - 1; i >= shift; i-- {
			b.pri[i] = o.pri[i] + (b.pri[i-shift] - bins[i-shift])
			b.car[i] = o.car[i] + b.car[i-shift]
		}
		for i := 0; i < shift && i < binnedFold; i++ {
			b.pri[i], b.car[i] = o.pri[i], o.car[i]
		}
	} else {
		bins := binnedBins[oi:]
		for i := -shift; i < binnedFold; i++ {
			b.pri[i] += o.pri[i+shift] - bins[i+shift]
			b.car[i] += o.car[i+shift]
		}
	}
	b.renorm()
}

// float is the sum as a double (ddmconv).
func (b *binned) float() float64 {
	b.settle()
	if nanInf(b.pri[0]) {
		return b.pri[0]
	}
	if b.pri[0] == 0 {
		return 0
	}
	xi := b.index()
	bins := binnedBins[xi:]
	y := 0.0
	i := 0
	if xi <= (3*binnedMantissa)/binnedWidth {
		scaleDown := math.Ldexp(0.5, 1-(2*binnedMantissa-binnedWidth))
		scaleUp := math.Ldexp(0.5, 1+(2*binnedMantissa-binnedWidth))
		scaled := max(min(binnedFold, (3*binnedMantissa)/binnedWidth-xi), 0)
		if xi == 0 {
			y += b.car[0] * ((bins[0] / 6.0) * scaleDown * binnedExpansion)
			y += b.car[1] * ((bins[1] / 6.0) * scaleDown)
			y += (b.pri[0] - bins[0]) * scaleDown * binnedExpansion
			i = 2
		} else {
			y += b.car[0] * ((bins[0] / 6.0) * scaleDown)
			i = 1
		}
		for ; i < scaled; i++ {
			y += b.car[i] * ((bins[i] / 6.0) * scaleDown)
			y += (b.pri[i-1] - bins[i-1]) * scaleDown
		}
		if i == binnedFold {
			y += (b.pri[binnedFold-1] - bins[binnedFold-1]) * scaleDown
			return y * scaleUp
		}
		if math.IsInf(y*scaleUp, 0) {
			return y * scaleUp
		}
		y *= scaleUp
		for ; i < binnedFold; i++ {
			y += b.car[i] * (bins[i] / 6.0)
			y += b.pri[i-1] - bins[i-1]
		}
		y += b.pri[binnedFold-1] - bins[binnedFold-1]
		return y
	}
	y += b.car[0] * (bins[0] / 6.0)
	for i = 1; i < binnedFold; i++ {
		y += b.car[i] * (bins[i] / 6.0)
		y += b.pri[i-1] - bins[i-1]
	}
	y += b.pri[binnedFold-1] - bins[binnedFold-1]
	return y
}
