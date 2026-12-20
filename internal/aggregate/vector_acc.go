package aggregate

import (
	"math"

	"github.com/xogtatech/artio-etl/internal/decimal"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// colAcc is one column's state over a partition's groups, as arrays indexed
// by group id. Only the arrays the shape asks for are grown; the rest stay
// nil.
type colAcc struct {
	accShape
	n    []int64   // non-null count, always
	cif  []int64   // count_if's true tally
	sumI []int64   // int and decimal sums
	sumF []float64 // an int sum past int64, as a float
	sumB []binned  // float sums: the same bits whatever the order or the division (binned.go)
	big  []bool    // int: sumI overflowed and sumF holds the total; decimal: wide holds it
	// wide is a decimal group's total once it has left int64: 128 bits,
	// enough for any decimal(38,s) total, so a sum of decimal(18,2) amounts
	// past 9.2e16 keeps its exact answer. Keyed by group because a total
	// that large is rare, and the int64 loop stays as it was for the rest.
	// wideLost marks a total that left even 38 digits.
	wide     map[int32]decimal.Int128
	wideLost map[int32]bool
	minI     []int64
	maxI     []int64
	// Float min and max are kept over the non-NaN values, with nanFirst
	// recording that the group's first value was a NaN. That is the row
	// path's behaviour exactly: a NaN first makes both answers NaN for good,
	// because nothing compares below or above it, and a NaN later is ignored
	// for the same reason. Kept this way, two workers' partial answers merge
	// into the serial one; firstN says which partial saw the group first.
	minF     []float64
	maxF     []float64
	nanFirst []bool
	firstN   []int32
}

// reserve gives every array this accumulator keeps room for n groups.
func (a *colAcc) reserve(n int) {
	a.n = make([]int64, 0, n)
	if a.countIf {
		a.cif = make([]int64, 0, n)
	}
	if a.sum {
		if a.kind == frame.KindFloat {
			a.sumB = make([]binned, 0, n)
		} else {
			a.sumF = make([]float64, 0, n)
			a.sumI = make([]int64, 0, n)
			a.big = make([]bool, 0, n)
		}
	}
	if a.minmax {
		if a.kind == frame.KindFloat {
			a.minF = make([]float64, 0, n)
			a.maxF = make([]float64, 0, n)
			a.nanFirst = make([]bool, 0, n)
			a.firstN = make([]int32, 0, n)
		} else {
			a.minI = make([]int64, 0, n)
			a.maxI = make([]int64, 0, n)
		}
	}
}

// grow adds one group's slot to every array this accumulator keeps.
func (a *colAcc) grow() {
	a.n = append(a.n, 0)
	if a.countIf {
		a.cif = append(a.cif, 0)
	}
	if a.sum {
		if a.kind == frame.KindFloat {
			a.sumB = append(a.sumB, binned{})
		} else {
			a.sumI = append(a.sumI, 0)
			a.sumF = append(a.sumF, 0)
			a.big = append(a.big, false)
		}
	}
	if a.minmax {
		if a.kind == frame.KindFloat {
			a.minF = append(a.minF, math.Inf(1))
			a.maxF = append(a.maxF, math.Inf(-1))
			a.nanFirst = append(a.nanFirst, false)
			a.firstN = append(a.firstN, 0)
		} else {
			a.minI = append(a.minI, 0)
			a.maxI = append(a.maxI, 0)
		}
	}
}

// accumulate runs this column's loop over rows, in row order. One loop per
// shape, so the loop that runs carries no test for what it is keeping.
func (a *colAcc) accumulate(col frame.ColumnData, rows, gids []int32) {
	nulls := col.Nulls
	switch {
	case a.countIf:
		for j, i := range rows {
			if nulls[i>>6]&(1<<(uint(i)&63)) == 0 { // #nosec G115 -- i is a non-negative int32 row index of this batch; uint(i)&63 only picks its bit in the null word
				a.n[gids[j]]++
				if col.Fixed[i] != 0 {
					a.cif[gids[j]]++
				}
			}
		}
	case !a.sum && !a.minmax:
		for j, i := range rows {
			if nulls[i>>6]&(1<<(uint(i)&63)) == 0 { // #nosec G115 -- i is a non-negative int32 row index of this batch; uint(i)&63 only picks its bit in the null word
				a.n[gids[j]]++
			}
		}
	case a.kind == frame.KindFloat:
		a.accumulateFloat(col, rows, gids)
	default:
		a.accumulateInt(col, rows, gids)
	}
}

func (a *colAcc) accumulateInt(col frame.ColumnData, rows, gids []int32) {
	nulls := col.Nulls
	exact := a.kind == frame.KindDecimal
	// addSum is the overflow-aware step, out of line so the common loop
	// stays small; it is reached once per row only on the sum shapes.
	addSum := func(g int32, v int64) {
		if a.big[g] {
			if exact {
				a.addWide(g, decimal.I128(v))
			} else {
				a.sumF[g] += float64(v)
			}
			return
		}
		s, err := a.add(a.sumI[g], v)
		if err != nil {
			// Past int64. A decimal carries on exactly in 128 bits; an int
			// continues approximately, which is what the row path's float
			// accumulator did from the start.
			a.big[g] = true
			if exact {
				a.addWide(g, decimal.I128(a.sumI[g]))
				a.addWide(g, decimal.I128(v))
				return
			}
			a.sumF[g] = float64(a.sumI[g]) + float64(v)
			return
		}
		a.sumI[g] = s
	}
	switch {
	case a.sum && !a.minmax:
		for j, i := range rows {
			if nulls[i>>6]&(1<<(uint(i)&63)) != 0 { // #nosec G115 -- i is a non-negative int32 row index of this batch; uint(i)&63 only picks its bit in the null word
				continue
			}
			g := gids[j]
			a.n[g]++
			addSum(g, col.Fixed[i])
		}
	case !a.sum && a.minmax:
		for j, i := range rows {
			if nulls[i>>6]&(1<<(uint(i)&63)) != 0 { // #nosec G115 -- i is a non-negative int32 row index of this batch; uint(i)&63 only picks its bit in the null word
				continue
			}
			g := gids[j]
			v := col.Fixed[i]
			if a.n[g] == 0 {
				a.minI[g], a.maxI[g] = v, v
			} else {
				if v < a.minI[g] {
					a.minI[g] = v
				}
				if v > a.maxI[g] {
					a.maxI[g] = v
				}
			}
			a.n[g]++
		}
	default:
		for j, i := range rows {
			if nulls[i>>6]&(1<<(uint(i)&63)) != 0 { // #nosec G115 -- i is a non-negative int32 row index of this batch; uint(i)&63 only picks its bit in the null word
				continue
			}
			g := gids[j]
			v := col.Fixed[i]
			if a.n[g] == 0 {
				a.minI[g], a.maxI[g] = v, v
			} else {
				if v < a.minI[g] {
					a.minI[g] = v
				}
				if v > a.maxI[g] {
					a.maxI[g] = v
				}
			}
			a.n[g]++
			addSum(g, v)
		}
	}
}

func (a *colAcc) accumulateFloat(col frame.ColumnData, rows, gids []int32) {
	nulls := col.Nulls
	extremes := func(g int32, v float64, i int32) {
		if a.n[g] == 0 {
			a.firstN[g] = i
		}
		if v != v { // NaN
			if a.n[g] == 0 {
				a.nanFirst[g] = true
			}
			return
		}
		if v < a.minF[g] {
			a.minF[g] = v
		}
		if v > a.maxF[g] {
			a.maxF[g] = v
		}
	}
	switch {
	case a.sum && !a.minmax:
		for j, i := range rows {
			if nulls[i>>6]&(1<<(uint(i)&63)) != 0 { // #nosec G115 -- i is a non-negative int32 row index of this batch; uint(i)&63 only picks its bit in the null word
				continue
			}
			g := gids[j]
			a.n[g]++
			a.sumB[g].add(math.Float64frombits(uint64(col.Fixed[i]))) // #nosec G115 -- the float column stores IEEE-754 bits in int64; uint64 reinterprets the same 64 bits for Float64frombits
		}
	case !a.sum && a.minmax:
		for j, i := range rows {
			if nulls[i>>6]&(1<<(uint(i)&63)) != 0 { // #nosec G115 -- i is a non-negative int32 row index of this batch; uint(i)&63 only picks its bit in the null word
				continue
			}
			g := gids[j]
			extremes(g, math.Float64frombits(uint64(col.Fixed[i])), i) // #nosec G115 -- the float column stores IEEE-754 bits in int64; uint64 reinterprets the same 64 bits for Float64frombits
			a.n[g]++
		}
	default:
		for j, i := range rows {
			if nulls[i>>6]&(1<<(uint(i)&63)) != 0 { // #nosec G115 -- i is a non-negative int32 row index of this batch; uint(i)&63 only picks its bit in the null word
				continue
			}
			g := gids[j]
			v := math.Float64frombits(uint64(col.Fixed[i])) // #nosec G115 -- the float column stores IEEE-754 bits in int64; uint64 reinterprets the same 64 bits for Float64frombits
			extremes(g, v, i)
			a.n[g]++
			a.sumB[g].add(v)
		}
	}
}

// merge folds group s of src into group d of a. Exact for everything this
// accumulator is allowed to hold when merging: float sums never reach here.
func (a *colAcc) merge(d int, src *colAcc, s int) {
	if src.n[s] == 0 {
		return
	}
	first := a.n[d] == 0
	a.n[d] += src.n[s]
	if a.countIf {
		a.cif[d] += src.cif[s]
	}
	if a.sum {
		switch {
		case a.kind == frame.KindFloat:
			a.sumB[d].merge(&src.sumB[s])
		case a.kind == frame.KindDecimal && (a.big[d] || src.big[s]):
			from := src.wideTotal(int32(s)) // #nosec G115 -- group ids are assigned as int32 by groupTable.id and only widened to int here, so narrowing back is lossless
			if !a.big[d] {
				a.big[d] = true
				a.addWide(int32(d), decimal.I128(a.sumI[d])) // #nosec G115 -- group ids are assigned as int32 by groupTable.id and only widened to int here, so narrowing back is lossless
			}
			if src.wideLost[int32(s)] { // #nosec G115 -- group ids are assigned as int32 by groupTable.id and only widened to int here, so narrowing back is lossless
				a.loseWide(int32(d)) // #nosec G115 -- group ids are assigned as int32 by groupTable.id and only widened to int here, so narrowing back is lossless
			}
			a.addWide(int32(d), from) // #nosec G115 -- group ids are assigned as int32 by groupTable.id and only widened to int here, so narrowing back is lossless
		case a.big[d] || src.big[s]:
			a.sumF[d] = a.total(d) + src.total(s)
			a.big[d] = true
		default:
			sum, err := a.add(a.sumI[d], src.sumI[s])
			switch {
			case err == nil:
				a.sumI[d] = sum
			case a.kind == frame.KindDecimal:
				a.big[d] = true
				a.addWide(int32(d), decimal.I128(a.sumI[d]))   // #nosec G115 -- group ids are assigned as int32 by groupTable.id and only widened to int here, so narrowing back is lossless
				a.addWide(int32(d), decimal.I128(src.sumI[s])) // #nosec G115 -- group ids are assigned as int32 by groupTable.id and only widened to int here, so narrowing back is lossless
			default:
				a.big[d] = true
				a.sumF[d] = float64(a.sumI[d]) + float64(src.sumI[s])
			}
		}
	}
	if a.minmax {
		if a.kind == frame.KindFloat {
			if first || src.firstN[s] < a.firstN[d] {
				a.nanFirst[d], a.firstN[d] = src.nanFirst[s], src.firstN[s]
			}
			if src.minF[s] < a.minF[d] {
				a.minF[d] = src.minF[s]
			}
			if src.maxF[s] > a.maxF[d] {
				a.maxF[d] = src.maxF[s]
			}
			return
		}
		if first {
			a.minI[d], a.maxI[d] = src.minI[s], src.maxI[s]
			return
		}
		if src.minI[s] < a.minI[d] {
			a.minI[d] = src.minI[s]
		}
		if src.maxI[s] > a.maxI[d] {
			a.maxI[d] = src.maxI[s]
		}
	}
}

// add sums two stored integers within int64. A decimal total that leaves
// int64 moves to 128 bits (addWide); whether it fits its result type is
// decided once, at the end (decimalResult).
func (a *colAcc) add(x, y int64) (int64, error) {
	if s := x + y; (s > x) == (y > 0) {
		return s, nil
	}
	return 0, decimal.ErrOverflow
}

// addWide adds to group g's 128-bit decimal total.
func (a *colAcc) addWide(g int32, v decimal.Int128) {
	if a.wide == nil {
		a.wide = map[int32]decimal.Int128{}
	}
	s, ok := decimal.Add128(a.wide[g], v)
	if !ok || !s.FitsPrecision(decimal.MaxPrecision) {
		a.loseWide(g)
		return
	}
	a.wide[g] = s
}

func (a *colAcc) loseWide(g int32) {
	if a.wideLost == nil {
		a.wideLost = map[int32]bool{}
	}
	a.wideLost[g] = true
}

// wideTotal is a decimal group's total at full width, whichever store holds it.
func (a *colAcc) wideTotal(g int32) decimal.Int128 {
	if a.big[g] {
		return a.wide[g]
	}
	return decimal.I128(a.sumI[g])
}

// decimalResult is group g's decimal sum or avg in its Spark type, and false
// when there is none: no rows, or a total that does not fit the type.
func (a *colAcc) decimalResult(fn string, g int, inScale, outPrec, outScale int32) (frame.Value, bool) {
	if a.n[g] == 0 || a.wideLost[int32(g)] { // #nosec G115 -- g is a group id assigned as int32 by groupTable.id, so narrowing back is lossless
		return frame.Value{}, false
	}
	total := a.wideTotal(int32(g)) // #nosec G115 -- g is a group id assigned as int32 by groupTable.id, so narrowing back is lossless
	if fn == "sum" || fn == "try_sum" {
		if !total.FitsPrecision(outPrec) {
			return frame.Value{}, false
		}
		return frame.DecimalOf(total, outScale, outPrec), true
	}
	avg, err := decimal.ArithTo('/', decimal.Number{U: total, Scale: inScale, Prec: decimal.MaxPrecision},
		decimal.Number{U: decimal.I128(a.n[g]), Prec: 20}, outScale)
	if err != nil || !avg.FitsPrecision(outPrec) {
		return frame.Value{}, false
	}
	return frame.DecimalOf(avg, outScale, outPrec), true
}

// total is an int sum as a float, whichever array holds it.
func (a *colAcc) total(g int) float64 {
	if a.big[g] {
		return a.sumF[g]
	}
	return float64(a.sumI[g])
}

// result is group g's answer to fn as a packed cell, and whether it is null.
func (a *colAcc) result(fn string, g int, inScale, outPrec, outScale int32) (int64, bool) {
	n := a.n[g]
	switch fn {
	case "count":
		return n, false
	case "count_if":
		return a.cif[g], false
	case "min", "max":
		if n == 0 {
			return 0, true
		}
		if a.kind == frame.KindFloat {
			if a.nanFirst[g] {
				return frame.PackFloat(math.NaN()), false
			}
			if fn == "min" {
				return frame.PackFloat(a.minF[g]), false
			}
			return frame.PackFloat(a.maxF[g]), false
		}
		if fn == "min" {
			return a.minI[g], false
		}
		return a.maxI[g], false
	}
	if n == 0 {
		return 0, true
	}
	sum := fn == "sum" || fn == "try_sum"
	switch a.kind {
	case frame.KindDecimal:
		// Only reached for an answer that fits a word; see emitSpecs.
		v, ok := a.decimalResult(fn, g, inScale, outPrec, outScale)
		if !ok || v.Wide() {
			return 0, true
		}
		return v.I, false
	case frame.KindFloat:
		if sum {
			return frame.PackFloat(a.sumB[g].float()), false
		}
		return frame.PackFloat(a.sumB[g].float() / float64(n)), false
	default:
		if sum {
			// An integer total is an integer. Past int64 try_sum answers
			// NULL; plain sum was refused before this is asked.
			if a.big[g] {
				return 0, true
			}
			return a.sumI[g], false
		}
		return frame.PackFloat(a.total(g) / float64(n)), false
	}
}

// overflowed reports whether group g's plain sum or avg has no answer: the
// total left int64, or a decimal's left its result type. Spark in ANSI mode
// raises there, and try_sum / try_avg answer NULL, which result already does.
func (a *colAcc) overflowed(fn string, g int, inScale, outPrec, outScale int32) bool {
	if !a.sum || a.n[g] == 0 || a.kind == frame.KindFloat {
		return false
	}
	if a.kind == frame.KindDecimal {
		if fn != "sum" && fn != "avg" {
			return false
		}
		_, ok := a.decimalResult(fn, g, inScale, outPrec, outScale)
		return !ok
	}
	switch fn {
	case "sum":
		return a.big[g]
	}
	return false
}
