package window

import (
	"fmt"

	"github.com/xogtatech/artio-etl/internal/transforms"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// Evaluating the window functions over a plan.
//
// Every function reads the sorted permutation and its partition boundaries and
// writes straight into typed arrays at the input row positions: int64 for the
// ranking family, float64 bits for percent_rank and cume_dist, and for the
// navigational family an index vector — "which input row supplies this row's
// answer" — that one gather turns into a column of the owner's own storage.
// No frame.Value is built per row. Partitions are independent, so the plan's
// chunks of whole partitions are evaluated concurrently.

// winArgs is a window call's literal arguments, validated before any sort.
type winArgs struct {
	k           int  // ntile buckets, nth_value position
	offset      int  // lag, lead
	ignoreNulls bool // first_value, last_value, nth_value
	dflt        dfltKind
	dfltCol     int
	dfltVal     frame.Value
}

type dfltKind uint8

const (
	dfltNull dfltKind = iota
	dfltLit
	dfltColumn
)

func literalInt(call transforms.Call, i int) (int, bool, error) {
	if len(call.Args) <= i {
		return 0, false, nil
	}
	a := call.Args[i]
	if a.Kind != transforms.ArgLiteral {
		return 0, false, fmt.Errorf(
			"ARGUMENT_TYPE: %s's argument must be a literal, not %q", call.Fn, a.Kind)
	}
	switch v := a.Value.(type) {
	case float64:
		return int(v), true, nil
	case int:
		return v, true, nil
	case int64:
		return int(v), true, nil
	case string:
		var f float64
		if _, err := fmt.Sscanf(v, "%g", &f); err == nil {
			return int(f), true, nil
		}
		return 0, false, fmt.Errorf("ARGUMENT_TYPE: %q is not a number", v)
	default:
		return 0, false, fmt.Errorf("ARGUMENT_TYPE: unsupported argument for %s", call.Fn)
	}
}

func literalBool(call transforms.Call, i int) (bool, error) {
	if len(call.Args) <= i {
		return false, nil
	}
	a := call.Args[i]
	if a.Kind != transforms.ArgLiteral {
		return false, fmt.Errorf(
			"ARGUMENT_TYPE: %s's ignoreNulls must be a literal, not %q", call.Fn, a.Kind)
	}
	switch v := a.Value.(type) {
	case bool:
		return v, nil
	case string:
		switch v {
		case "true":
			return true, nil
		case "false":
			return false, nil
		}
	}
	return false, fmt.Errorf(
		"ARGUMENT_TYPE: %s's ignoreNulls must be true or false, got %v", call.Fn, a.Value)
}

func parseWinArgs(call transforms.Call, index map[string]int) (winArgs, error) {
	var wa winArgs
	switch call.Fn {
	case "ntile":
		k, ok, err := literalInt(call, 0)
		if err != nil {
			return wa, err
		}
		if !ok || k < 1 {
			return wa, fmt.Errorf("ARGUMENT_COUNT: ntile needs a positive bucket count")
		}
		wa.k = k
	case "lag", "lead":
		wa.offset = 1
		if len(call.Args) >= 1 {
			o, ok, err := literalInt(call, 0)
			if err != nil {
				return wa, err
			}
			if !ok || o < 0 {
				return wa, fmt.Errorf("ARGUMENT_TYPE: %s needs a non-negative offset", call.Fn)
			}
			wa.offset = o
		}
		if len(call.Args) >= 2 {
			a := call.Args[1]
			switch {
			case a.Kind == transforms.ArgColumn:
				name, _ := a.Value.(string)
				j, ok := index[name]
				if !ok {
					return wa, fmt.Errorf("COLUMN_NOT_FOUND: %q is not on this node", name)
				}
				wa.dflt, wa.dfltCol = dfltColumn, j
			case a.Value == nil:
			default:
				wa.dflt, wa.dfltVal = dfltLit, transforms.LiteralValue(a.Value)
			}
		}
	case "first_value", "last_value", "nth_value":
		ignoreArg := 0
		wa.k = 1
		if call.Fn == "nth_value" {
			k, ok, err := literalInt(call, 0)
			if err != nil {
				return wa, err
			}
			if !ok || k < 1 {
				return wa, fmt.Errorf("ARGUMENT_TYPE: nth_value needs a positive position")
			}
			wa.k, ignoreArg = k, 1
		}
		b, err := literalBool(call, ignoreArg)
		if err != nil {
			return wa, err
		}
		wa.ignoreNulls = b
	}
	return wa, nil
}

// groupEnd is the exclusive end of the peer group starting at position i, or
// of the partition when the window is unordered (every row is then a peer).
func (pl *winPlan) groupEnd(i, e int) int {
	if pl.peer == nil {
		return e
	}
	j := i + 1
	for j < e && !pl.peer[j] {
		j++
	}
	return j
}

// forChunks evaluates fn over the plan's chunks concurrently.
func (pl *winPlan) forChunks(workers int, fn func(ch planChunk)) {
	parallelFor(len(pl.chunks), workers, func(c int) { fn(pl.chunks[c]) })
}

// partEval evaluates one function over one partition of the plan, writing its
// answers at the input row positions. It is the unit the fused pass composes:
// ranking and navigate each wrap one partEval in their own pass, and
// ComputeColumns runs several back to back per partition so that perm,
// starts and peer are read once while every output is being written.
//
// An evaluator writes row r's answer to buf[r*st+of]. Alone, st is 1 and the
// buffer is the column. Fused, the group's outputs share one buffer with st
// the number of outputs, so a row's answers sit side by side: the scatter at
// perm[i] is random, and writing eleven separate 40 MB arrays at random rows
// touched eleven times the pages the TLB can hold (measured on window_wide,
// 5M rows: three ranking columns in one pass took 12 ms against 2.5 ms for
// one), where one interleaved buffer is one line and one page per row. The
// columns are then split out by a sequential pass.
type partEval func(p int)

// rankingEval returns the per-partition evaluator for a ranking function,
// writing into out at stride st, offset of. percent_rank and cume_dist write
// the float's packed bits, which is what a float column stores.
func (pl *winPlan) rankingEval(fn string, wa winArgs, out *chunkedI64, st, of int) partEval {
	return rankingEvalT(pl, fn, wa, out, st, of)
}

// rankingEvalT is rankingEval over a store of either width. The fractional
// rankings pack a float64 and are only ever given an int64 store.
func rankingEvalT[T int32 | int64](pl *winPlan, fn string, wa winArgs, out *chunked[T], st, of int) partEval {
	perm, starts, peer := pl.perm, pl.starts, pl.peer
	if fn == "percent_rank" || fn == "cume_dist" {
		if fn == "percent_rank" {
			return func(p int) {
				s, e := int(starts[p]), int(starts[p+1])
				den := float64(max(e-s-1, 1)) // a single-row partition answers 0, not NaN
				rank := 1
				for i := s; i < e; i++ {
					if peer[i] {
						rank = i - s + 1
					}
					*out.at(perm[i], st, of) = T(frame.PackFloat(float64(rank-1) / den))
				}
			}
		}
		// cume_dist: the fraction of the partition at or below the row's peer
		// group, one division per group.
		return func(p int) {
			s, e := int(starts[p]), int(starts[p+1])
			m := e - s
			for i := s; i < e; {
				j := pl.groupEnd(i, e)
				frac := float64(j-s) / float64(m)
				for k := i; k < j; k++ {
					*out.at(perm[k], st, of) = T(frame.PackFloat(frac))
				}
				i = j
			}
		}
	}
	switch fn {
	case "row_number":
		return func(p int) {
			s, e := int(starts[p]), int(starts[p+1])
			for i := s; i < e; i++ {
				*out.at(perm[i], st, of) = T(i - s + 1)
			}
		}
	case "rank":
		return func(p int) {
			s, e := int(starts[p]), int(starts[p+1])
			var rank int64
			for i := s; i < e; i++ {
				if peer[i] {
					rank = int64(i - s + 1)
				}
				*out.at(perm[i], st, of) = T(rank)
			}
		}
	case "dense_rank":
		return func(p int) {
			s, e := int(starts[p]), int(starts[p+1])
			var d int64
			for i := s; i < e; i++ {
				if peer[i] {
					d++
				}
				*out.at(perm[i], st, of) = T(d)
			}
		}
	case "ntile":
		// Even split, bucket sizes differing by at most one, the larger
		// buckets first, as Spark does.
		return func(p int) {
			s, e := int(starts[p]), int(starts[p+1])
			m := e - s
			for i := s; i < e; i++ {
				*out.at(perm[i], st, of) = T(((i-s)*wa.k)/m + 1)
			}
		}
	}
	return func(int) {}
}

// ranking evaluates row_number, rank, dense_rank, percent_rank, cume_dist and
// ntile from run lengths alone.
func (pl *winPlan) ranking(fn string, wa winArgs, workers int) *frame.Column {
	out := newChunkedI64(pl.n, pl.n, 1)
	ev := pl.rankingEval(fn, wa, out, 1, 0)
	pl.forChunks(workers, func(ch planChunk) {
		for p := ch.p0; p < ch.p1; p++ {
			ev(p)
		}
	})
	return rankingColumn(fn, out.chunks[0])
}

// rankingColumn wraps a ranking output: the float family as a float column,
// the rest as int.
func rankingColumn(fn string, out []int64) *frame.Column {
	kind := frame.KindInt
	if fn == "percent_rank" || fn == "cume_dist" {
		kind = frame.KindFloat
	}
	c, _ := frame.ColumnFromData(frame.ColumnData{Kind: kind, N: len(out), Fixed: out})
	return c
}

const (
	idxNull    = -1 // the answer is null
	idxDefault = -2 // the answer is lag/lead's default
)

// navigateEval returns the per-partition evaluator for lag, lead, first_value,
// last_value and nth_value together with the index vector it fills.
//
// first_value, last_value and nth_value answer over Spark's default frame for
// an ordered window, RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW: the
// partition from its start through the last peer of the current row. So
// last_value is the last peer's value (the column itself when there are no
// ties), first_value the partition's first, and nth_value(k) the k-th row of
// the partition if the frame has reached it and null before that.
func (pl *winPlan) navigateEval(call transforms.Call, wa winArgs, owner *tcol, idx *chunkedI32, st, of int) partEval {
	perm, starts := pl.perm, pl.starts
	oob := int32(idxNull)
	if wa.dflt != dfltNull {
		oob = idxDefault
	}
	switch call.Fn {
	case "lag", "lead":
		step := -wa.offset
		if call.Fn == "lead" {
			step = wa.offset
		}
		return func(p int) {
			s, e := int(starts[p]), int(starts[p+1])
			for i := s; i < e; i++ {
				j := i + step
				if j < s || j >= e {
					*idx.at(perm[i], st, of) = oob
				} else {
					*idx.at(perm[i], st, of) = perm[j]
				}
			}
		}
	case "first_value":
		return func(p int) {
			s, e := int(starts[p]), int(starts[p+1])
			if !wa.ignoreNulls {
				first := perm[s]
				for i := s; i < e; i++ {
					*idx.at(perm[i], st, of) = first
				}
				return
			}
			first := -1 // position of the first non-null
			for i := s; i < e; i++ {
				if first < 0 && !owner.isNullAny(perm[i]) {
					first = i
				}
			}
			for i := s; i < e; {
				j := pl.groupEnd(i, e)
				v := int32(idxNull)
				if first >= 0 && first < j {
					v = perm[first]
				}
				for k := i; k < j; k++ {
					*idx.at(perm[k], st, of) = v
				}
				i = j
			}
		}
	case "last_value":
		return func(p int) {
			s, e := int(starts[p]), int(starts[p+1])
			last := -1 // position of the last non-null seen so far
			for i := s; i < e; {
				j := pl.groupEnd(i, e)
				v := int32(idxNull)
				if wa.ignoreNulls {
					for k := i; k < j; k++ {
						if !owner.isNullAny(perm[k]) {
							last = k
						}
					}
					if last >= 0 {
						v = perm[last]
					}
				} else {
					v = perm[j-1]
				}
				for k := i; k < j; k++ {
					*idx.at(perm[k], st, of) = v
				}
				i = j
			}
		}
	case "nth_value":
		return func(p int) {
			s, e := int(starts[p]), int(starts[p+1])
			kth, seen := -1, 0
			for i := s; i < e; {
				j := pl.groupEnd(i, e)
				v := int32(idxNull)
				if wa.ignoreNulls {
					for k := i; k < j && kth < 0; k++ {
						if !owner.isNullAny(perm[k]) {
							seen++
							if seen == wa.k {
								kth = k
							}
						}
					}
					if kth >= 0 {
						v = perm[kth]
					}
				} else if pos := s + wa.k - 1; pos < j {
					v = perm[pos]
				}
				for k := i; k < j; k++ {
					*idx.at(perm[k], st, of) = v
				}
				i = j
			}
		}
	}
	return func(int) {}
}

// navigate builds the index vector for lag, lead, first_value, last_value and
// nth_value: for every input row, the input row that supplies its answer.
func (pl *winPlan) navigate(call transforms.Call, wa winArgs, owner *tcol, workers int) []int32 {
	idx := newChunkedI32(pl.n, pl.n, 1)
	ev := pl.navigateEval(call, wa, owner, idx, 1, 0)
	pl.forChunks(workers, func(ch planChunk) {
		for p := ch.p0; p < ch.p1; p++ {
			ev(p)
		}
	})
	return idx.chunks[0]
}

func (t *tcol) isNullAny(r int32) bool {
	if t.flat {
		return t.isNull(r)
	}
	return t.col.IsNull(int(r))
}

// gatherColumn turns an index vector into the answer column. A flat owner is
// copied in chunks of whole bitmap words, in parallel; anything else (nested,
// widened, decimal) goes through AppendFrom, which is slower and exactly as
// correct.
func gatherColumn(idx []int32, owner *frame.Column, ot *tcol, wa winArgs, in *frame.Frame, field frame.Field, workers int) *frame.Column {
	n := len(idx)
	kind := owner.Kind()
	flatKind := false
	switch kind {
	case frame.KindInt, frame.KindFloat, frame.KindBool, frame.KindDate, frame.KindTimestamp, frame.KindString:
		flatKind = true
	}
	// The default, lowered to the owner's storage when it can be.
	var dnull bool
	var dfixed int64
	var dtext string
	var dt tcol
	fast := flatKind && ot.flat && field.Kind == kind && n > 0
	switch wa.dflt {
	case dfltLit:
		sc := frame.NewColumnFor(frame.Field{Kind: kind}, 1)
		if flatKind {
			sc.Append(wa.dfltVal)
			if !sc.Uniform() || sc.Kind() != kind {
				fast = false
			} else {
				d := sc.Data()
				dnull = sc.IsNull(0)
				if len(d.Fixed) > 0 {
					dfixed = d.Fixed[0]
				}
				if len(d.Text) > 0 {
					dtext = d.Text[0]
				}
			}
		}
	case dfltColumn:
		dc := in.Col(wa.dfltCol)
		dt = lower(dc, n)
		if !dt.flat || dc.Kind() != kind {
			fast = false
		}
	}
	if !fast {
		out := frame.NewColumnFor(field, n)
		for r, j := range idx {
			switch {
			case j >= 0:
				out.AppendFrom(owner, int(j))
			case j == idxDefault && wa.dflt == dfltLit:
				out.Append(wa.dfltVal)
			case j == idxDefault && wa.dflt == dfltColumn:
				out.AppendFrom(in.Col(wa.dfltCol), r)
			default:
				out.AppendNull()
			}
		}
		return out
	}

	var fixed []int64
	var text []string
	isText := kind == frame.KindString
	if isText {
		text = make([]string, n)
	} else {
		fixed = make([]int64, n)
	}
	nulls := make([]uint64, (n+63)/64)
	const rowsPerTask = 1 << 16
	parallelFor((n+rowsPerTask-1)/rowsPerTask, workers, func(c int) {
		lo, hi := c*rowsPerTask, min((c+1)*rowsPerTask, n)
		for r := lo; r < hi; r++ {
			j := idx[r]
			var null bool
			switch {
			case j >= 0:
				if ot.isNull(j) {
					null = true
				} else if isText {
					text[r] = ot.text[j]
				} else {
					fixed[r] = ot.fixed[j]
				}
			case j == idxDefault && wa.dflt == dfltLit:
				null = dnull
				if !null {
					if isText {
						text[r] = dtext
					} else {
						fixed[r] = dfixed
					}
				}
			case j == idxDefault && wa.dflt == dfltColumn:
				if dt.isNull(int32(r)) { // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
					null = true
				} else if isText {
					text[r] = dt.text[r]
				} else {
					fixed[r] = dt.fixed[r]
				}
			default:
				null = true
			}
			if null {
				nulls[r>>6] |= 1 << (uint(r) & 63)
			}
		}
	})
	return finishColumn(kind, n, fixed, text, nulls)
}

func finishColumn(kind frame.Kind, n int, fixed []int64, text []string, nulls []uint64) *frame.Column {
	for len(nulls) > 0 && nulls[len(nulls)-1] == 0 {
		nulls = nulls[:len(nulls)-1]
	}
	if len(nulls) == 0 {
		nulls = nil
	}
	c, err := frame.ColumnFromData(frame.ColumnData{Kind: kind, N: n, Fixed: fixed, Text: text, Nulls: nulls})
	if err != nil {
		panic(err)
	}
	return c
}

// packNulls turns a per-row null flag into a bitmap, in parallel by word.
func packNulls(nul []bool, workers int) []uint64 {
	n := len(nul)
	words := make([]uint64, (n+63)/64)
	const wordsPerTask = 1 << 10
	parallelFor((len(words)+wordsPerTask-1)/wordsPerTask, workers, func(c int) {
		for w := c * wordsPerTask; w < min((c+1)*wordsPerTask, len(words)); w++ {
			var x uint64
			for b := 0; b < 64 && w*64+b < n; b++ {
				if nul[w*64+b] {
					x |= 1 << uint(b)
				}
			}
			words[w] = x
		}
	})
	return words
}

// aggregateOver evaluates sum, avg, count, min and max over the window's frame:
// the whole partition when there is no ORDER BY, and otherwise Spark's default
// RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW, which includes every peer
// of the current row — so tied rows share one running value.
func (pl *winPlan) aggregateOver(fn string, owner *frame.Column, ot *tcol, workers int) (*frame.Column, error) {
	n := pl.n
	kind := owner.Kind()
	perm, starts := pl.perm, pl.starts
	if fn != "count" && (!ot.flat || kind == frame.KindDecimal) {
		return nil, fmt.Errorf(
			"DATATYPE_MISMATCH: %s over a window does not support a column of this type", fn)
	}
	if fn == "sum" || fn == "avg" {
		if kind != frame.KindInt && kind != frame.KindFloat {
			return nil, fmt.Errorf("DATATYPE_MISMATCH: %s needs a numeric column, not %s", fn, kind)
		}
	}
	nul := make([]bool, n)

	if kind == frame.KindString && (fn == "min" || fn == "max") {
		out := make([]string, n)
		pl.forChunks(workers, func(ch planChunk) {
			for p := ch.p0; p < ch.p1; p++ {
				s, e := int(starts[p]), int(starts[p+1])
				var best string
				have := false
				for i := s; i < e; {
					j := pl.groupEnd(i, e)
					for k := i; k < j; k++ {
						r := perm[k]
						if ot.isNull(r) {
							continue
						}
						v := ot.text[r]
						if !have || (fn == "min" && v < best) || (fn == "max" && v > best) {
							best, have = v, true
						}
					}
					for k := i; k < j; k++ {
						r := perm[k]
						if have {
							out[r] = best
						} else {
							nul[r] = true
						}
					}
					i = j
				}
			}
		})
		return finishColumn(kind, n, nil, out, packNulls(nul, workers)), nil
	}

	out := make([]int64, n)
	isFloat := kind == frame.KindFloat
	resKind := kind
	switch fn {
	case "count":
		resKind = frame.KindInt
	case "avg":
		resKind = frame.KindFloat
	}
	pl.forChunks(workers, func(ch planChunk) {
		for p := ch.p0; p < ch.p1; p++ {
			s, e := int(starts[p]), int(starts[p+1])
			var cnt, si, best int64
			var sf float64
			var bestKey uint64
			for i := s; i < e; {
				j := pl.groupEnd(i, e)
				for k := i; k < j; k++ {
					r := perm[k]
					if fn == "count" {
						if !owner.IsNull(int(r)) {
							cnt++
						}
						continue
					}
					if ot.isNull(r) {
						continue
					}
					v := ot.fixed[r]
					switch fn {
					case "sum", "avg":
						if isFloat {
							sf += frame.UnpackFloat(v)
						} else if fn == "avg" {
							sf += float64(v)
						} else {
							si += v
						}
					case "min", "max":
						if isFloat {
							key := floatKey(frame.UnpackFloat(v))
							if cnt == 0 || (fn == "min" && key < bestKey) || (fn == "max" && key > bestKey) {
								best, bestKey = v, key
							}
						} else if cnt == 0 || (fn == "min" && v < best) || (fn == "max" && v > best) {
							best = v
						}
					}
					cnt++
				}
				var res int64
				null := false
				switch fn {
				case "count":
					res = cnt
				case "sum":
					if cnt == 0 {
						null = true
					} else if isFloat {
						res = frame.PackFloat(sf)
					} else {
						res = si
					}
				case "avg":
					if cnt == 0 {
						null = true
					} else {
						res = frame.PackFloat(sf / float64(cnt))
					}
				default:
					if cnt == 0 {
						null = true
					} else {
						res = best
					}
				}
				for k := i; k < j; k++ {
					r := perm[k]
					out[r], nul[r] = res, null
				}
				i = j
			}
		}
	})
	return finishColumn(resKind, n, out, nil, packNulls(nul, workers)), nil
}

// A chunked buffer is a row-indexed store laid out in chunks of 2^shift
// rows, each chunk holding width values per row, so the fused pass's
// interleaved answers can be split and let go a chunk at a time, and the
// answers handed on in the same chunks: what is held at any moment is the
// chunks not yet written, not every answer of every row (fourteenth round,
// window_wide at 50M: 6.3 GB of answers and their interleaved copy at the
// peak before). A buffer of one chunk is the whole-frame form. The integer
// rankings (row_number, rank, dense_rank, ntile) are kept as int32 until a
// chunk's column is built, since a frame holds at most 2^31 rows; the two
// fractional ones carry packed float64.
type chunked[T int32 | int64] struct {
	chunks [][]T
	shift  uint
	mask   int
}

type chunkedI64 = chunked[int64]
type chunkedI32 = chunked[int32]

// chunkShift is the power of two of a chunk of chunkRows rows, or 62 for a
// single chunk of any size (so r>>shift is 0 and r&mask is r).
func chunkShift(n, chunkRows int) (shift uint, mask int, chunks int) {
	if chunkRows <= 0 || chunkRows >= n {
		return 62, 1<<62 - 1, 1
	}
	shift = 0
	for 1<<shift < chunkRows {
		shift++
	}
	return shift, 1<<shift - 1, (n + 1<<shift - 1) >> shift
}

func newChunked[T int32 | int64](n, chunkRows, width int) *chunked[T] {
	shift, mask, k := chunkShift(n, chunkRows)
	c := &chunked[T]{chunks: make([][]T, k), shift: shift, mask: mask}
	for i := range c.chunks {
		rows := n - i<<shift
		if k > 1 {
			rows = min(1<<shift, rows)
		}
		c.chunks[i] = make([]T, rows*width)
	}
	return c
}

func newChunkedI64(n, chunkRows, width int) *chunkedI64 {
	return newChunked[int64](n, chunkRows, width)
}
func newChunkedI32(n, chunkRows, width int) *chunkedI32 {
	return newChunked[int32](n, chunkRows, width)
}

func (c *chunked[T]) at(r int32, st, of int) *T {
	return &c.chunks[int(r)>>c.shift][(int(r)&c.mask)*st+of]
}

// rankingInt32 says whether fn's answer fits an int32 store.
func rankingInt32(fn string) bool {
	return fn != "percent_rank" && fn != "cume_dist"
}

// rankingColumnI32 is rankingColumn for an int32 chunk: the int64 column a
// frame holds is built here, when the chunk is wanted.
func rankingColumnI32(out []int32) *frame.Column {
	w := make([]int64, len(out))
	for i, v := range out {
		w[i] = int64(v)
	}
	return rankingColumn("row_number", w)
}
