// Package aggregate implements grouping over a materialised frame.
//
// The contract puts `groupBy` and `aggregates` on a join rather than on a
// separate node (ADR 0008), so grouping happens after the join produces its
// rows. The output is the group keys followed by the aggregates, in that order.
//
// Null handling follows SQL, and it differs per function in a way that is easy
// to get wrong:
//
//   - `count` counts rows where the column is *not null*. A group of five rows
//     with two null emails counts three.
//   - `sum`, `avg`, `stddev` and `variance` ignore nulls. A group whose values
//     are all null yields null, not zero — zero would be a claim the data does
//     not make.
//   - `min` and `max` ignore nulls and return null only when every value is.
//
// A null group *key*, unlike a null join key, does form a group. Grouping asks
// "which rows share this value" and all-null is a legitimate answer; joining
// asks "does this row match that one" and null matches nothing.
package aggregate

import (
	"fmt"
	"math"
	"sort"
	"strings"

	"github.com/xogtatech/etl-engine-go/internal/frame"
)

// Spec is one aggregation. The owning column is the implicit and only argument.
type Spec struct {
	Column string
	Fn     string
	Alias  string
}

// OutputName is `alias ?? fn_column`, matching the PySpark engine. Spark's own
// default of `sum(amount)` is legal but awkward downstream, so both engines use
// an identifier.
func (s Spec) OutputName() string {
	if s.Alias != "" {
		return s.Alias
	}
	return fmt.Sprintf("%s_%s", s.Fn, s.Column)
}

// Supported lists the registered aggregate names, matching the `aggregates`
// array in transform-registry.json.
//
// The set is the scalar-compatible slice of Spark's aggregate list. The ones
// missing — collect_list, collect_set, percentile (it takes a fraction
// argument this Spec cannot carry), and the histogram family — either return
// types this frame does not have or need arguments plumbed through the
// contract; declaring one is a typed refusal, not an approximation.
var Supported = map[string]bool{
	"any": true, "approx_count_distinct": true, "avg": true,
	"bit_and": true, "bit_or": true, "bit_xor": true,
	"bool_and": true, "bool_or": true, "count": true,
	"every": true, "first": true, "kurtosis": true,
	"last": true, "max": true, "median": true, "min": true, "mode": true,
	"skewness": true, "stddev": true, "stddev_pop": true, "stddev_samp": true, "sum": true,
	"variance": true, "var_pop": true, "var_samp": true,
}

// resultKind is the type an aggregate produces.
func resultKind(fn string, input frame.Kind) frame.Kind {
	switch fn {
	case "count", "approx_count_distinct", "bit_and", "bit_or", "bit_xor":
		return frame.KindInt
	case "avg", "stddev", "variance", "sum",
		"stddev_pop", "stddev_samp", "var_pop", "var_samp", "skewness", "kurtosis":
		return frame.KindFloat
	case "bool_and", "bool_or", "every", "any":
		return frame.KindBool
	default: // min, max, median, mode, first, last keep the column's type
		return input
	}
}

// OutputFields is the schema a grouping produces, from the input schema alone.
//
// Nothing here reads a row. A grouping's shape is the group keys followed by
// the aggregates, the keys keeping their column's type and each aggregate
// taking the type its function produces — all of which the declaration and the
// input schema settle between them. That makes a grouped node's schema
// derivable at plan time like every other node's, so an aggregate naming a
// column that does not exist is a refusal before anything is read rather than a
// failure after the join has already run.
func OutputFields(in []frame.Field, groupBy []string, specs []Spec) ([]frame.Field, error) {
	fields, _, _, err := resolve(in, groupBy, specs)
	return fields, err
}

// resolve computes the output schema and the input positions the grouping reads.
func resolve(
	in []frame.Field, groupBy []string, specs []Spec,
) (fields []frame.Field, keyIdx, specIdx []int, err error) {
	index := func(name string) int {
		for i, fl := range in {
			if fl.Name == name {
				return i
			}
		}
		return -1
	}

	keyIdx = make([]int, len(groupBy))
	for i, name := range groupBy {
		j := index(name)
		if j < 0 {
			return nil, nil, nil, fmt.Errorf(
				"COLUMN_NOT_FOUND: group key %q is not on this node", name)
		}
		keyIdx[i] = j
	}

	specIdx = make([]int, len(specs))
	for i, s := range specs {
		if !Supported[s.Fn] {
			return nil, nil, nil, fmt.Errorf(
				"UNKNOWN_AGGREGATE: %q is not a registered aggregate", s.Fn)
		}
		j := index(s.Column)
		if j < 0 {
			return nil, nil, nil, fmt.Errorf(
				"COLUMN_NOT_FOUND: aggregate column %q is not on this node", s.Column)
		}
		specIdx[i] = j
	}

	// Output schema: the keys, then the aggregates.
	fields = make([]frame.Field, 0, len(groupBy)+len(specs))
	seen := map[string]bool{}
	for i, name := range groupBy {
		fields = append(fields, frame.Field{Name: name, Kind: in[keyIdx[i]].Kind})
		seen[name] = true
	}
	for i, s := range specs {
		name := s.OutputName()
		if seen[name] {
			return nil, nil, nil, fmt.Errorf(
				"DUPLICATE_COLUMN: %q collides with a group key or another aggregate; alias it", name)
		}
		seen[name] = true
		fields = append(fields, frame.Field{Name: name, Kind: resultKind(s.Fn, in[specIdx[i]].Kind)})
	}
	return fields, keyIdx, specIdx, nil
}

// Apply groups the frame and computes the aggregates.
func Apply(f *frame.Frame, groupBy []string, specs []Spec) (*frame.Frame, error) {
	fields, keyIdx, specIdx, err := resolve(f.Fields, groupBy, specs)
	if err != nil {
		return nil, err
	}

	type group struct {
		key   []frame.Value
		accum []*accumulator
		order int
	}
	groups := map[string]*group{}
	var ordered []*group

	for _, row := range f.Rows() {
		// A null key participates in grouping, unlike a null join key, so the
		// key encoding must distinguish "null" from any real value rather than
		// refusing to produce one.
		var b strings.Builder
		key := make([]frame.Value, len(keyIdx))
		for n, ki := range keyIdx {
			v := row[ki]
			key[n] = v
			if n > 0 {
				b.WriteByte(0x1f)
			}
			// A null key participates in grouping, unlike a null join key, so
			// the key encoding must distinguish "null" from any real value
			// rather than refusing to produce one. The component is written
			// length-prefixed (frame.WriteKeyPart) so a value carrying the
			// delimiter byte cannot merge two distinct groups.
			part := "\x00null"
			if k, ok := v.Key(); ok {
				part = k
			}
			frame.WriteKeyPart(&b, part)
		}
		gk := b.String()

		g, ok := groups[gk]
		if !ok {
			g = &group{key: key, accum: make([]*accumulator, len(specs)), order: len(ordered)}
			for i := range specs {
				g.accum[i] = newAccumulator(specs[i].Fn)
			}
			groups[gk] = g
			ordered = append(ordered, g)
		}
		for i, si := range specIdx {
			g.accum[i].add(row[si])
		}
	}

	// Deterministic output order, so two runs of the same pipeline produce
	// byte-identical files and a diff means something.
	sort.SliceStable(ordered, func(i, j int) bool { return ordered[i].order < ordered[j].order })

	out := frame.New(fields)
	for _, g := range ordered {
		row := make([]frame.Value, 0, len(fields))
		row = append(row, g.key...)
		for i, s := range specs {
			row = append(row, g.accum[i].result(s.Fn, fields[len(groupBy)+i].Kind))
		}
		if err := out.Append(row); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// accumulator collects the running state every supported aggregate needs.
//
// The common state (counts, sums, Welford's mean and M2, min, max) is carried
// by every accumulator; the function-specific state below it is allocated only
// when a spec actually names that function, so a pipeline grouping by
// sum(amount) does not pay for median's value buffer.
type accumulator struct {
	fn    string // which aggregate this is for; add() consults it at the edges
	n     int64  // non-null count
	nf    int64  // non-null numeric count, which avg and variance divide by
	sum   float64
	mean  float64 // Welford's running mean
	m2    float64 // Welford's sum of squared deviations from the mean
	min   frame.Value
	max   frame.Value
	seen  bool
	num   bool // whether any non-null value was numeric

	// median's values, kept sorted at result time. This is a memory-bound
	// aggregate: every non-null value in the group is resident until Apply
	// returns.
	vals []float64

	// mode counts renderings of each distinct value. Ties resolve to the first
	// value that reached the winning count, so two runs of one input agree.
	counts map[string]int
	bestV  frame.Value
	bestN  int

	wantFirst  bool        // set by newAccumulator for `first`
	firstV     frame.Value
	seenFirst  bool
	wantLast   bool        // set for `last`
	lastV      frame.Value
	seenLast   bool

	bitAcc  int64
	haveBit bool

	// Third and fourth central moments, updated alongside Welford's mean and
	// M2 whenever a spec names skewness or kurtosis. moment arms them.
	m3, m4 float64
	moment bool

	trues, falses int64

	distinct map[string]struct{}
}

func newAccumulator(fn string) *accumulator {
	a := &accumulator{fn: fn}
	switch fn {
	case "median":
		a.vals = make([]float64, 0, 16)
	case "mode":
		a.counts = map[string]int{}
	case "approx_count_distinct":
		a.distinct = map[string]struct{}{}
	case "first":
		a.wantFirst = true
	case "last":
		a.wantLast = true
	case "bit_and", "bit_or", "bit_xor":
		a.bitAcc = -1 // AND's identity is all ones; OR/XOR overwrite on first sight
	case "bool_and", "every", "bool_or", "any":
		a.trues, a.falses = -1, -1 // -1 marks "no non-null boolean seen yet"
	case "skewness", "kurtosis":
		a.moment = true
	}
	return a
}

func (a *accumulator) add(v frame.Value) {
	if v.Null {
		return
	}
	a.n++
	if f, ok := v.AsFloat(); ok {
		a.num = true
		a.nf++
		a.sum += f
		// Welford's online algorithm, generalised to the third and fourth
		// central moments (Pebay's update) when a spec names skewness or
		// kurtosis. The textbook `sumSq − n·mean²` form subtracts two nearly
		// equal numbers for low-variance data, and for large magnitudes it
		// loses so much precision that a column of values around 1e8 yields a
		// negative or zero variance from genuinely spread data.
		d := f - a.mean
		deltaN := d / float64(a.nf)
		prevM2, prevM3 := a.m2, a.m3
		a.mean += deltaN
		term1 := d * deltaN * float64(a.nf-1)
		a.m2 += term1
		if a.moment {
			n := float64(a.nf)
			a.m3 += term1*deltaN*(n-2) - 3*deltaN*prevM2
			a.m4 += term1*deltaN*deltaN*(n*n-3*n+3) +
				6*deltaN*deltaN*prevM2 - 4*deltaN*prevM3
		}
	}
	if !a.seen {
		a.min, a.max, a.seen = v, v, true
	} else {
		if less(v, a.min) {
			a.min = v
		}
		if less(a.max, v) {
			a.max = v
		}
	}

	switch {
	case a.vals != nil:
		if f, ok := v.AsFloat(); ok {
			a.vals = append(a.vals, f)
		}
	case a.counts != nil:
		k := v.String()
		a.counts[k]++
		if c := a.counts[k]; c > a.bestN {
			a.bestN = c
			a.bestV = v
		}
	}
	if a.wantFirst && !a.seenFirst {
		a.firstV = v
		a.seenFirst = true
	}
	if a.wantLast {
		a.lastV = v
		a.seenLast = true
	}
	if a.fn == "bit_and" || a.fn == "bit_or" || a.fn == "bit_xor" {
		x, _ := v.AsFloat()
		b := int64(x)
		if !a.haveBit {
			a.bitAcc, a.haveBit = b, true
		} else {
			switch a.fn {
			case "bit_and":
				a.bitAcc &= b
			case "bit_or":
				a.bitAcc |= b
			case "bit_xor":
				a.bitAcc ^= b
			}
		}
	}
	switch a.fn {
	case "bool_and", "every", "bool_or", "any":
		var b bool
		ok := false
		if v.Kind == frame.KindBool {
			b, ok = v.B, true
		} else if f, isF := v.AsFloat(); isF {
			b, ok = f != 0, true
		}
		if ok {
			if a.trues < 0 {
				a.trues, a.falses = 0, 0
			}
			if b {
				a.trues++
			} else {
				a.falses++
			}
		}
	}
	if a.distinct != nil {
		a.distinct[v.String()] = struct{}{}
	}
}

func (a *accumulator) result(fn string, kind frame.Kind) frame.Value {
	switch fn {
	case "count":
		return frame.Int(a.n)
	case "min":
		if !a.seen {
			return frame.NullOf(kind)
		}
		return a.min
	case "max":
		if !a.seen {
			return frame.NullOf(kind)
		}
		return a.max
	}

	switch fn {
	case "median":
		if len(a.vals) == 0 {
			return frame.NullOf(frame.KindFloat)
		}
		sort.Float64s(a.vals)
		mid := len(a.vals) / 2
		if len(a.vals)%2 == 0 {
			return frame.Float((a.vals[mid-1] + a.vals[mid]) / 2)
		}
		return frame.Float(a.vals[mid])
	case "mode":
		if a.bestN == 0 {
			return frame.NullOf(kind)
		}
		return a.bestV
	case "first":
		if !a.seenFirst {
			return frame.NullOf(kind)
		}
		return a.firstV
	case "last":
		if !a.seenLast {
			return frame.NullOf(kind)
		}
		return a.lastV
	case "bit_and", "bit_or", "bit_xor":
		if !a.haveBit {
			return frame.NullOf(frame.KindInt)
		}
		return frame.Int(a.bitAcc)
	case "bool_and", "every":
		if a.trues < 0 {
			return frame.NullOf(frame.KindBool)
		}
		return frame.Bool(a.falses == 0)
	case "bool_or", "any":
		if a.trues < 0 {
			return frame.NullOf(frame.KindBool)
		}
		return frame.Bool(a.trues > 0)
	case "skewness":
		// Adjusted Fisher–Pearson skewness, matching Spark. m2, m3 and m4 are
		// un-normalized deviation sums, so the biased ratio is m3/n over
		// (m2/n)^1.5 — which simplifies to the form below.
		if a.nf < 3 || a.m2 == 0 {
			return frame.NullOf(frame.KindFloat)
		}
		n := float64(a.nf)
		g1 := a.m3 / math.Pow(a.m2, 1.5)
		return frame.Float(n * math.Sqrt(n-1) / (n - 2) * g1)
	case "kurtosis":
		// Excess kurtosis with the same size correction; undefined below four
		// observations or without any spread.
		if a.nf < 4 || a.m2 == 0 {
			return frame.NullOf(frame.KindFloat)
		}
		n := float64(a.nf)
		g2 := n*a.m4/(a.m2*a.m2) - 3
		return frame.Float((n - 1) / ((n - 2) * (n - 3)) * ((n+1)*g2 + 6))
	case "approx_count_distinct":
		// Exact under the approximation's name: this engine counts the
		// distinct values rather than estimating them. Spark's answer is an
		// estimate around this number; the count here is the truth it
		// approximates, and never more than the group's row count.
		return frame.Int(int64(len(a.distinct)))
	}

	// The remaining functions are numeric. A group with no non-null numeric
	// value yields null rather than zero.
	if a.nf == 0 || !a.num {
		return frame.NullOf(frame.KindFloat)
	}
	switch fn {
	case "sum":
		return frame.Float(a.sum)
	case "avg":
		return frame.Float(a.sum / float64(a.nf))
	case "variance", "var_samp", "stddev", "stddev_samp":
		if a.nf < 2 {
			// Sample statistics are undefined for one observation.
			return frame.NullOf(frame.KindFloat)
		}
		// Sample variance, n-1 denominator, matching Spark's `variance`.
		v := a.m2 / float64(a.nf-1)
		return finishVariance(v, fn == "stddev" || fn == "stddev_samp")
	case "var_pop", "stddev_pop":
		if a.nf < 1 {
			return frame.NullOf(frame.KindFloat)
		}
		v := a.m2 / float64(a.nf)
		return finishVariance(v, fn == "stddev_pop")
	}
	return frame.NullOf(frame.KindFloat)
}

func finishVariance(v float64, sqrt bool) frame.Value {
	if v < 0 {
		v = 0 // guard the floating-point edge near zero variance
	}
	if sqrt {
		return frame.Float(math.Sqrt(v))
	}
	return frame.Float(v)
}

// less orders two non-null values of the same column.
func less(a, b frame.Value) bool {
	if af, ok := a.AsFloat(); ok {
		if bf, ok2 := b.AsFloat(); ok2 {
			return af < bf
		}
	}
	switch a.Kind {
	case frame.KindDate, frame.KindTimestamp:
		return a.T.Before(b.T)
	default:
		return a.String() < b.String()
	}
}
