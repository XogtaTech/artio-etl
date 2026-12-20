package aggregate

import (
	"github.com/xogtatech/artio-etl/internal/frame"
)

// keyCodec turns the group key columns into the one int64 per row the
// partitions hash, and writes the key columns of the output from the int64 of
// each group.
type keyCodec struct {
	key  frame.ColumnData
	emit func(out *frame.Frame, codes []int64, nulls []bool)
}

// singleKey is the one-column case: an int, timestamp, date or bool is its own
// stored int64, a string is dictionary-encoded.
func singleKey(f *frame.Frame, idx, n, workers int) keyCodec {
	col := f.Col(idx)
	key := padNulls(col.Data(), n)
	var dict []string
	if col.Kind() == frame.KindString {
		key, dict = encodeStringKey(key, n, workers)
	}
	return keyCodec{key: key, emit: func(out *frame.Frame, vals []int64, nulls []bool) {
		nullAt := func(i int) bool { return nulls[i] }
		if dict != nil {
			texts := make([]string, len(vals))
			for i, id := range vals {
				if !nulls[i] {
					texts[i] = dict[id]
				}
			}
			out.Col(0).AppendText(texts, nullAt)
			return
		}
		out.Col(0).AppendFixed(vals, nullAt)
	}}
}

// keyColumn is one key column as dense codes: 0 for a null, and for a value
// code-1 indexes dict (strings) or uniq (dense-coded integers), or is
// value-lo (range-coded integers).
type keyColumn struct {
	codes []int64
	radix int64
	dict  []string
	uniq  []int64
	lo    int64
	text  bool
}

func (k *keyColumn) value(code int64) int64 {
	if k.uniq != nil {
		return k.uniq[code-1]
	}
	return k.lo + code - 1
}

// maxRadix bounds the product of the key columns' code ranges; past it the
// codes built so far are made dense before the next column is folded in.
const maxRadix = int64(1) << 62

// denseCodes replaces codes by 1+the order each distinct value was first seen
// in, returning the values by that order. Sequential: the table is the point
// of contact, and it costs a few nanoseconds a row.
func denseCodes(codes []int64, nulls []uint64) (dense []int64, uniq []int64) {
	t := newGroupTable()
	out := make([]int64, len(codes))
	for i, c := range codes {
		if isNull(nulls, i) {
			continue
		}
		id, created := t.id(c, int32(len(uniq))) // #nosec G115 -- uniq holds at most one value per row, and vectorisable caps rows at MaxInt32
		if created {
			uniq = append(uniq, c)
		}
		out[i] = int64(id) + 1
	}
	if uniq == nil {
		uniq = []int64{}
	}
	return out, uniq
}

// compositeKey folds several key columns into one int64 per row. Each column
// becomes dense codes (its range when that is small, else its distinct values
// in first-seen order), the codes combine as digits of a mixed-radix number,
// and a group's number is taken apart again to write the output columns.
func compositeKey(f *frame.Frame, keyIdx []int, n, workers int) keyCodec {
	p := Workers(workers)
	if n < vectorThreshold {
		p = 1
	}
	cols := make([]*keyColumn, len(keyIdx))
	for c, fi := range keyIdx {
		col := f.Col(fi)
		data := padNulls(col.Data(), n)
		kc := &keyColumn{codes: make([]int64, n)}
		if col.Kind() == frame.KindString {
			ids, dict := encodeStringKey(data, n, p)
			kc.text, kc.dict, kc.radix = true, dict, int64(len(dict))+1
			forMorsels(n, p, func(_, lo, hi int) {
				for i := lo; i < hi; i++ {
					if !isNull(data.Nulls, i) {
						kc.codes[i] = ids.Fixed[i] + 1
					}
				}
			})
		} else {
			los := make([]int64, p)
			his := make([]int64, p)
			seen := make([]bool, p)
			forMorsels(n, p, func(w, lo, hi int) {
				for i := lo; i < hi; i++ {
					if isNull(data.Nulls, i) {
						continue
					}
					v := data.Fixed[i]
					if !seen[w] {
						los[w], his[w], seen[w] = v, v, true
						continue
					}
					if v < los[w] {
						los[w] = v
					}
					if v > his[w] {
						his[w] = v
					}
				}
			})
			var lo, hi int64
			any := false
			for w := 0; w < p; w++ {
				if !seen[w] {
					continue
				}
				if !any {
					lo, hi, any = los[w], his[w], true
					continue
				}
				lo, hi = min(lo, los[w]), max(hi, his[w])
			}
			// hi >= lo, so the unsigned difference is the exact width of the
			// range even when it spans more than MaxInt64 (MinInt64..MaxInt64
			// is 2^64-1). The radix is that width plus the null code and the
			// value itself, tested before adding so it cannot wrap.
			diff := uint64(hi) - uint64(lo) // #nosec G115 -- hi >= lo, so the modular difference is the exact non-negative width of the range
			if diff <= 1<<32-2 {
				span := diff + 2
				kc.lo, kc.radix = lo, int64(span) // #nosec G115 -- span <= 1<<32, checked on the line above
				forMorsels(n, p, func(_, a, b int) {
					for i := a; i < b; i++ {
						if !isNull(data.Nulls, i) {
							kc.codes[i] = int64(uint64(data.Fixed[i])-uint64(lo)) + 1 // #nosec G115 -- v-lo < span <= 1<<32 (checked above), so the offset fits int64
						}
					}
				})
			} else {
				kc.codes, kc.uniq = denseCodes(data.Fixed, data.Nulls)
				kc.radix = int64(len(kc.uniq)) + 1
			}
		}
		cols[c] = kc
	}

	type op struct {
		col   int
		radix int64
		uniq  []int64 // a dense step: the number is an index into uniq
	}
	var ops []op
	cur, radix := cols[0].codes, cols[0].radix
	for c := 1; c < len(cols); c++ {
		r := cols[c].radix
		if radix > maxRadix/r {
			var uniq []int64
			cur, uniq = denseCodes(cur, nil)
			ops = append(ops, op{uniq: uniq})
			radix = int64(len(uniq)) + 1
		}
		next := cols[c].codes
		forMorsels(n, p, func(_, lo, hi int) {
			for i := lo; i < hi; i++ {
				cur[i] = cur[i]*r + next[i]
			}
		})
		radix *= r
		ops = append(ops, op{col: c, radix: r})
	}
	key := frame.ColumnData{Kind: frame.KindInt, N: n, Fixed: cur, Nulls: make([]uint64, (n+63)/64)}

	emit := func(out *frame.Frame, vals []int64, nulls []bool) {
		g := len(vals)
		codes := make([][]int64, len(cols))
		for c := range codes {
			codes[c] = make([]int64, g)
		}
		for i, v := range vals {
			for o := len(ops) - 1; o >= 0; o-- {
				if ops[o].uniq != nil {
					v = ops[o].uniq[v-1]
					continue
				}
				codes[ops[o].col][i] = v % ops[o].radix
				v /= ops[o].radix
			}
			codes[0][i] = v
		}
		for c, kc := range cols {
			isNullCode := func(i int) bool { return codes[c][i] == 0 }
			if kc.text {
				texts := make([]string, g)
				for i, code := range codes[c] {
					if code != 0 {
						texts[i] = kc.dict[code-1]
					}
				}
				out.Col(c).AppendText(texts, isNullCode)
				continue
			}
			fixed := make([]int64, g)
			for i, code := range codes[c] {
				if code != 0 {
					fixed[i] = kc.value(code)
				}
			}
			out.Col(c).AppendFixed(fixed, isNullCode)
		}
	}
	return keyCodec{key: key, emit: emit}
}
