package transforms

// The window functions: row_number, rank, dense_rank, percent_rank,
// cume_dist, ntile, lag, lead, nth_value.
//
// These are not in the scalar registry and deliberately so. A scalar function
// answers one row at a time; a window function answers a question about a
// row's *position among its peers* — which row came before, how many rank
// above, which bucket of n it falls in. That needs the whole partition in
// hand, so it cannot run inside the per-row Apply loop, and the planner
// materialises any block that declares one before its projection runs.
//
// Semantics follow Spark:
//
//   - Ordering is required. Every function here answers a positional
//     question, and without an ORDER BY there is no position.
//   - Nulls order as larger than any value — last under ASC, first under
//     DESC — Spark's default null ordering.
//   - Ties keep their input order (the sort is stable), so two runs of one
//     input produce identical output.
//   - rank counts peers ahead of you; dense_rank does not leave gaps;
//     percent_rank scales rank to [0, 1]; cume_dist is the fraction of the
//     partition at or below your peer group.

import (
	"fmt"
	"sort"
	"strings"

	"github.com/xogtatech/snook-etl/internal/frame"
)

// Window is this package's own shape for an OVER clause, deliberately
// separate from the contract's declaration of one: importing the contract
// here would make every filter expression depend on the document schema,
// and a cycle with it.
type Window struct {
	PartitionBy []string
	OrderBy     []WindowOrder
}

// WindowOrder orders one column inside a partition.
type WindowOrder struct {
	Column string
	Desc   bool
}

// windowNames are the registered window functions.
//
// They live in a list rather than a switch so that something can enumerate
// them. internal/envelope states how many operations this engine supports and
// checks that claim against the registries; a set that can only be asked about
// one name at a time cannot be counted, and an engine that cannot count its
// own operations cannot honestly declare them.
var windowNames = []string{
	"row_number", "rank", "dense_rank", "percent_rank", "cume_dist",
	"ntile", "lag", "lead", "nth_value", "first_value", "last_value",
}

// WindowNames lists the registered window functions.
func WindowNames() []string {
	out := make([]string, len(windowNames))
	copy(out, windowNames)

	return out
}

// WindowKnown reports whether fn is one of the registered window functions.
func WindowKnown(fn string) bool {
	for _, name := range windowNames {
		if name == fn {
			return true
		}
	}

	return false
}

// WindowResultKind is the type a window function produces. The navigational
// three carry their input column's kind; the ranking family produce numbers.
func WindowResultKind(fn string, input frame.Kind) frame.Kind {
	switch fn {
	case "row_number", "rank", "dense_rank", "ntile":
		return frame.KindInt
	case "percent_rank", "cume_dist":
		return frame.KindFloat
	default:
		return input
	}
}

type windowOrderCol struct {
	idx  int
	desc bool
}

type orderedPartition struct {
	rows  []int
	order []windowOrderCol
}

// ComputeWindow evaluates call under its OVER clause across the whole frame,
// returning one value per row in the frame's own order.
//
// ownerIdx positions the owning column; index maps column names to positions,
// exactly as the per-row Apply takes them, so column arguments resolve the
// same way both paths go.
func ComputeWindow(
	call Call, w Window, ownerIdx int,
	in *frame.Frame, index map[string]int,
) ([]frame.Value, error) {
	if len(w.OrderBy) == 0 {
		return nil, fmt.Errorf(
			"WINDOW_INVALID: %s requires an orderBy; every window function answers a question about position", call.Fn)
	}
	if !WindowKnown(call.Fn) {
		return nil, fmt.Errorf("UNKNOWN_TRANSFORM: %q is not a window function", call.Fn)
	}
	if call.Fn != "row_number" && call.Fn != "ntile" &&
		call.Fn != "rank" && call.Fn != "dense_rank" {
		// every function reads the owner; nothing extra to check here, but
		// the navigational family below relies on it existing.
		_ = ownerIdx
	}

	orderIdx := make([]windowOrderCol, len(w.OrderBy))
	for i, o := range w.OrderBy {
		j, ok := index[o.Column]
		if !ok {
			return nil, fmt.Errorf(
				"COLUMN_NOT_FOUND: window orderBy references unknown column %q", o.Column)
		}
		orderIdx[i] = windowOrderCol{idx: j, desc: o.Desc}
	}
	partIdx := make([]int, len(w.PartitionBy))
	for i, name := range w.PartitionBy {
		j, ok := index[name]
		if !ok {
			return nil, fmt.Errorf(
				"COLUMN_NOT_FOUND: window partitionBy references unknown column %q", name)
		}
		partIdx[i] = j
	}

	out := make([]frame.Value, in.NumRows())
	for _, part := range partitionRows(in, partIdx, orderIdx) {
		if err := evalPartition(call, part, ownerIdx, in, index, out); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// partitionRows groups row indexes by partition key and sorts each group into
// its ordered position.
func partitionRows(in *frame.Frame, partIdx []int, order []windowOrderCol) []*orderedPartition {
	var groups [][]int
	if g, ok := packedPartitions(in, partIdx); ok && packedWindows {
		groups = g
	} else {
		keys := map[string][]int{}
		var b strings.Builder
		for r := 0; r < in.NumRows(); r++ {
			b.Reset()
			for _, pi := range partIdx {
				v := in.Col(pi).At(r)
				part := "\x00null"
				if k, ok := v.Key(); ok {
					part = k
				}
				frame.WriteKeyPart(&b, part)
			}
			keys[b.String()] = append(keys[b.String()], r)
		}
		for _, rows := range keys {
			groups = append(groups, rows)
		}
	}

	less := orderLess(in, order)
	out := make([]*orderedPartition, 0, len(groups))
	for _, rows := range groups {
		sort.SliceStable(rows, func(a, c int) bool { return less(rows[a], rows[c]) })
		out = append(out, &orderedPartition{rows: rows, order: order})
	}
	return out
}

// packedWindows is the test hook that forces the rendered partitioning, so
// the two can be compared.
var packedWindows = true

// packedPartitions groups rows by a single partition column whose stored
// int64 is one-to-one with its rendered key — int, timestamp, bool — through
// a flat table rather than a rendered string per row. Rendering the key was
// three quarters of a window over five million rows; the flat table is the
// one the grouping operator uses. Nulls form their own partition, as they do
// on the rendered path.
func packedPartitions(in *frame.Frame, partIdx []int) ([][]int, bool) {
	if len(partIdx) != 1 {
		return nil, false
	}
	c := in.Col(partIdx[0])
	if !c.Uniform() {
		return nil, false
	}
	switch c.Kind() {
	case frame.KindInt, frame.KindTimestamp, frame.KindBool:
	default:
		return nil, false
	}
	n := in.NumRows()
	d := c.Data()
	if len(d.Fixed) != n {
		return nil, false
	}
	// Open addressing on the key, group ids in creation order, which is the
	// order the rendered path's map would iterate only by accident; the
	// output is per row, so partition order never shows.
	capacity := 1024
	for capacity < n/2 {
		capacity <<= 1
	}
	keys := make([]int64, capacity)
	ids := make([]int32, capacity) // group + 1
	mask := uint64(capacity - 1)
	var groups [][]int
	nullGroup := -1
	for r := 0; r < n; r++ {
		if c.IsNull(r) {
			if nullGroup < 0 {
				nullGroup = len(groups)
				groups = append(groups, nil)
			}
			groups[nullGroup] = append(groups[nullGroup], r)
			continue
		}
		k := d.Fixed[r]
		x := uint64(k) + 0x9e3779b97f4a7c15
		x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
		x = (x ^ (x >> 27)) * 0x94d049bb133111eb
		s := (x ^ (x >> 31)) & mask
		for {
			if ids[s] == 0 {
				keys[s], ids[s] = k, int32(len(groups))+1
				groups = append(groups, []int{r})
				break
			}
			if keys[s] == k {
				g := ids[s] - 1
				groups[g] = append(groups[g], r)
				break
			}
			s = (s + 1) & mask
		}
	}
	return groups, true
}

// orderLess is the window's ordering over row indexes. When every order
// column is a uniform int, float or timestamp it compares the stored values
// directly, with the same results compareValues gives — numbers as float64,
// nulls last — and otherwise it goes through compareValues per comparison.
func orderLess(in *frame.Frame, order []windowOrderCol) func(a, c int) bool {
	type packed struct {
		fixed []int64
		col   *frame.Column
		kind  frame.Kind
		desc  bool
	}
	cols := make([]packed, len(order))
	fast := true
	for i, o := range order {
		col := in.Col(o.idx)
		d := col.Data()
		cols[i] = packed{fixed: d.Fixed, col: col, kind: col.Kind(), desc: o.desc}
		if !col.Uniform() || len(d.Fixed) != in.NumRows() {
			fast = false
			continue
		}
		switch col.Kind() {
		case frame.KindInt, frame.KindFloat, frame.KindTimestamp, frame.KindDate:
		default:
			fast = false
		}
	}
	if !fast {
		return func(a, c int) bool {
			for _, o := range order {
				cmp := compareValues(in.Col(o.idx).At(a), in.Col(o.idx).At(c))
				if cmp == 0 {
					continue
				}
				if o.desc {
					return cmp > 0
				}
				return cmp < 0
			}
			return false
		}
	}
	return func(a, c int) bool {
		for _, p := range cols {
			an, cn := p.col.IsNull(a), p.col.IsNull(c)
			var cmp int
			switch {
			case an && cn:
				continue
			case an:
				cmp = 1
			case cn:
				cmp = -1
			default:
				av, cv := p.fixed[a], p.fixed[c]
				switch p.kind {
				case frame.KindFloat:
					af, cf := frame.UnpackFloat(av), frame.UnpackFloat(cv)
					if af < cf {
						cmp = -1
					} else if af > cf {
						cmp = 1
					}
				case frame.KindInt:
					// As float64, which is how compareValues sees an int.
					af, cf := float64(av), float64(cv)
					if af < cf {
						cmp = -1
					} else if af > cf {
						cmp = 1
					}
				default: // timestamp, date: microseconds order as instants do
					if av < cv {
						cmp = -1
					} else if av > cv {
						cmp = 1
					}
				}
			}
			if cmp == 0 {
				continue
			}
			if p.desc {
				return cmp > 0
			}
			return cmp < 0
		}
		return false
	}
}

func (p *orderedPartition) size() int               { return len(p.rows) }
func (p *orderedPartition) at(pos int) int          { return p.rows[pos] }
func (p *orderedPartition) ownerCol() *frame.Column { return nil } // unused; see evalPartition

// peer reports whether two positions are full peers: equal on every order
// column. Equality ignores direction, so desc flags change ordering only.
func (p *orderedPartition) peer(a, b int, in *frame.Frame) bool {
	for _, o := range p.order {
		if compareValues(in.Col(o.idx).At(p.rows[a]), in.Col(o.idx).At(p.rows[b])) != 0 {
			return false
		}
	}
	return true
}

// evalPartition fills out[rows[i]] for one ordered partition.
func evalPartition(
	call Call, p *orderedPartition, ownerIdx int, in *frame.Frame, index map[string]int, out []frame.Value,
) error {
	n := p.size()
	owner := func(pos int) frame.Value { return in.Col(ownerIdx).At(p.at(pos)) }

	argLiteralInt := func(i int) (int, bool, error) {
		if len(call.Args) <= i {
			return 0, false, nil
		}
		a := call.Args[i]
		if a.Kind != ArgLiteral {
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

	argLiteralBool := func(i int) (bool, error) {
		if len(call.Args) <= i {
			return false, nil
		}
		a := call.Args[i]
		if a.Kind != ArgLiteral {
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

	// pick answers the k-th value of the partition, counting from one, from
	// either end. With ignoreNulls set it counts only the values that are not
	// null, which is what Spark's third argument to these three means: not
	// "return null if the answer is null" but "do not count nulls at all".
	//
	// first_value, last_value and nth_value are one operation between them —
	// first is the first from the front, last the first from the back, nth the
	// k-th from the front — so they share this rather than three walks that
	// could drift apart.
	pick := func(k int, ignoreNulls, fromEnd bool) (frame.Value, bool) {
		seen := 0
		for i := 0; i < n; i++ {
			pos := i
			if fromEnd {
				pos = n - 1 - i
			}
			v := owner(pos)
			if ignoreNulls && v.Null {
				continue
			}
			seen++
			if seen == k {
				return v, true
			}
		}
		return frame.Value{}, false
	}

	// Rank, dense rank and peer extents in one pass over the sorted partition.
	rankOf := make([]int, n)
	denseOf := make([]int, n)
	runStart := make([]int, n)
	curRank, curDense := 0, 0
	start := 0
	for i := 0; i < n; i++ {
		if i == 0 || !p.peer(i, i-1, in) {
			curRank = i + 1
			curDense++
			start = i
		}
		rankOf[i], denseOf[i], runStart[i] = curRank, curDense, start
	}

	switch call.Fn {
	case "row_number":
		for i := 0; i < n; i++ {
			out[p.at(i)] = frame.Int(int64(i + 1))
		}
	case "rank":
		for i := 0; i < n; i++ {
			out[p.at(i)] = frame.Int(int64(rankOf[i]))
		}
	case "dense_rank":
		for i := 0; i < n; i++ {
			out[p.at(i)] = frame.Int(int64(denseOf[i]))
		}
	case "percent_rank":
		den := float64(n - 1)
		if den == 0 {
			den = 1 // a single-row partition answers 0, not NaN
		}
		for i := 0; i < n; i++ {
			out[p.at(i)] = frame.Float(float64(rankOf[i]-1) / den)
		}
	case "cume_dist":
		{
			// The fraction of the partition at or below this row's peer group;
			// computed per run rather than per row.
			end := 0
			for i := 0; i < n; i++ {
				if i+1 > end {
					end = i + 1
				}
				if i == n-1 || !p.peer(i, i+1, in) {
					frac := float64(end) / float64(n)
					for j := runStart[i]; j <= i; j++ {
						out[p.at(j)] = frame.Float(frac)
					}
					end = i + 1
				}
			}
		}
	case "ntile":
		k, ok, err := argLiteralInt(0)
		if err != nil {
			return err
		}
		if !ok || k < 1 {
			return fmt.Errorf("ARGUMENT_COUNT: ntile needs a positive bucket count")
		}
		for i := 0; i < n; i++ {
			// Even distribution: bucket sizes differ by at most one, smaller
			// buckets first, matching Spark's split.
			out[p.at(i)] = frame.Int(int64((i*k)/n + 1))
		}
	case "lag", "lead":
		offset := 1
		if len(call.Args) >= 1 {
			o, ok, err := argLiteralInt(0)
			if err != nil {
				return err
			}
			if !ok || o < 0 {
				return fmt.Errorf("ARGUMENT_TYPE: %s needs a non-negative offset", call.Fn)
			}
			offset = o
		}
		step := -offset
		if call.Fn == "lead" {
			step = offset
		}
		kind := WindowResultKind(call.Fn, in.Col(ownerIdx).Kind())
		for i := 0; i < n; i++ {
			pos := i + step
			switch {
			case pos < 0 || pos >= n:
				if len(call.Args) >= 2 {
					a := call.Args[1]
					if a.Kind == ArgColumn {
						name, _ := a.Value.(string)
						j, ok := index[name]
						if !ok {
							return fmt.Errorf("COLUMN_NOT_FOUND: %q is not on this node", name)
						}
						out[p.at(i)] = in.Col(j).At(p.at(i))
					} else if a.Value == nil {
						out[p.at(i)] = frame.NullOf(kind)
					} else {
						out[p.at(i)] = resolved{raw: a.Value, lit: true}.asValue()
					}
					continue
				}
				out[p.at(i)] = frame.NullOf(kind)
			default:
				out[p.at(i)] = owner(pos)
			}
		}
	case "first_value", "last_value", "nth_value":
		// The frame this answers over is the whole partition, which is worth
		// stating because Spark's default frame is not. Given an orderBy and no
		// explicit frame, Spark reads `range between unbounded preceding and
		// current row`, under which last_value returns the *current* row —
		// famously, the column back unchanged. This contract has no way to
		// declare a frame, so the choice is between that and the whole
		// partition, and the whole partition is both the useful reading and
		// the one nth_value already took. Stated in README and PARITY.md §9.
		// The owner column is not in Args, so ignoreNulls sits at index 0 for
		// first_value and last_value, and after the position for nth_value.
		k, ignoreArg := 1, 0
		if call.Fn == "nth_value" {
			var ok bool
			var err error
			k, ok, err = argLiteralInt(0)
			if err != nil {
				return err
			}
			if !ok || k < 1 {
				return fmt.Errorf("ARGUMENT_TYPE: nth_value needs a positive position")
			}
			ignoreArg = 1
		}
		ignoreNulls, err := argLiteralBool(ignoreArg)
		if err != nil {
			return err
		}
		v, found := pick(k, ignoreNulls, call.Fn == "last_value")
		if !found {
			v = frame.NullOf(in.Col(ownerIdx).Kind())
		}
		for i := 0; i < n; i++ {
			out[p.at(i)] = v
		}
	default:
		return fmt.Errorf("UNKNOWN_TRANSFORM: %q is not a window function", call.Fn)
	}
	return nil
}

// compareValues orders two non-null values of any kind: numerics numerically,
// times chronologically, booleans false-before-true, everything else as text.
// Nulls count as larger than any value, Spark's default null ordering, so an
// ascending sort leaves them last and a descending one first.
func compareValues(a, b frame.Value) int {
	if a.Null && b.Null {
		return 0
	}
	if a.Null {
		return 1
	}
	if b.Null {
		return -1
	}
	af, aok := a.AsFloat()
	bf, bok := b.AsFloat()
	if aok && bok {
		switch {
		case af < bf:
			return -1
		case af > bf:
			return 1
		}
		return 0
	}
	if a.Kind == frame.KindDate || a.Kind == frame.KindTimestamp {
		as, bs := a.T.UnixNano(), b.T.UnixNano()
		switch {
		case as < bs:
			return -1
		case as > bs:
			return 1
		}
		return 0
	}
	return strings.Compare(a.String(), b.String())
}
