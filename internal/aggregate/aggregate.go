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
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"

	"github.com/xogtatech/snook-etl/internal/decimal"
	"github.com/xogtatech/snook-etl/internal/frame"
)

// Spec is one aggregation. The owning column is the implicit and only argument.
type Spec struct {
	Column string
	Fn     string
	Alias  string
	// Args are the aggregate's declared arguments beyond the column it owns.
	// percentile_approx needs a percentage and optionally an accuracy; nothing
	// else reads them yet. Kept as tagged values rather than parsed fields so
	// the two-column aggregates — the regression and covariance family — can
	// name a second column here without another change to this shape.
	Args []Arg
}

// ArgKind distinguishes a literal argument from one naming a column, exactly
// as the transform registry's own argument does.
type ArgKind string

const (
	ArgLiteral ArgKind = "literal"
	ArgColumn  ArgKind = "column"
)

// Arg is one declared argument. This package defines its own rather than
// taking the contract's, for the reason internal/transforms gives: importing
// the document schema here would make grouping depend on it, and the
// dependency runs the other way.
type Arg struct {
	Kind  ArgKind
	Value any
}

// Float reads a literal argument as a number.
func (a Arg) Float() (float64, bool) {
	switch v := a.Value.(type) {
	case float64:
		return v, true
	case float32:
		return float64(v), true
	case int:
		return float64(v), true
	case int64:
		return float64(v), true
	case json.Number:
		f, err := v.Float64()
		return f, err == nil
	}
	return 0, false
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
// The set is the scalar-compatible slice of Spark's aggregate list, plus the
// two collectors, which return a list of the column they read. The ones still
// missing — the regression and covariance family (they read two columns where
// a Spec names one) and the histogram family — need more plumbed through the
// contract before they can be declared at all; declaring one is a typed
// refusal, not an approximation.
var Supported = map[string]bool{
	"any": true, "approx_count_distinct": true, "avg": true,
	"bit_and": true, "bit_or": true, "bit_xor": true,
	"bool_and": true, "bool_or": true, "collect_list": true,
	"collect_set": true, "count": true, "percentile_approx": true,
	"every": true, "first": true, "kurtosis": true,
	"last": true, "max": true, "median": true, "min": true, "mode": true,
	"skewness": true, "stddev": true, "stddev_pop": true, "stddev_samp": true, "sum": true,
	"variance": true, "var_pop": true, "var_samp": true,
}

// defaultAccuracy is Spark's, and it is high enough that a moderate column
// answers exactly: the sketch only starts losing values once the retained set
// is compressed, which at 1/10000 relative error takes a lot of rows. A lower
// accuracy is the knob that trades that exactness for space.
const defaultAccuracy = 10000

// percentileArgs reads the percentage and accuracy off a spec.
//
// Spark's signature is percentile_approx(col, percentage [, accuracy]). The
// percentage is required and must be in [0,1]; accuracy is optional, defaults
// to 10000, and is the reciprocal of the relative error the sketch holds to.
func percentileArgs(s Spec) (percentage float64, accuracy float64, err error) {
	if len(s.Args) == 0 {
		return 0, 0, fmt.Errorf(
			"MISSING_ARGUMENT: %s needs a percentage argument in [0,1]", s.Fn)
	}
	p, ok := s.Args[0].Float()
	if !ok || math.IsNaN(p) {
		return 0, 0, fmt.Errorf(
			"INVALID_ARGUMENT: %s percentage must be a number, got %v", s.Fn, s.Args[0].Value)
	}
	if p < 0 || p > 1 {
		return 0, 0, fmt.Errorf(
			"INVALID_ARGUMENT: %s percentage must be in [0,1], got %v", s.Fn, p)
	}
	acc := float64(defaultAccuracy)
	if len(s.Args) > 1 {
		a, ok := s.Args[1].Float()
		if !ok || a < 1 {
			return 0, 0, fmt.Errorf(
				"INVALID_ARGUMENT: %s accuracy must be a number of at least 1, got %v",
				s.Fn, s.Args[1].Value)
		}
		acc = a
	}
	if len(s.Args) > 2 {
		return 0, 0, fmt.Errorf(
			"TOO_MANY_ARGUMENTS: %s takes a percentage and an optional accuracy, got %d",
			s.Fn, len(s.Args))
	}
	return p, acc, nil
}

// resultKind is the type an aggregate produces.
func resultKind(fn string, input frame.Kind) frame.Kind {
	switch fn {
	case "count", "approx_count_distinct", "bit_and", "bit_or", "bit_xor":
		return frame.KindInt
	case "sum", "avg":
		// An exact column stays exact through its total and its mean. The
		// other moments genuinely need floats and say so below.
		if input == frame.KindDecimal {
			return frame.KindDecimal
		}

		return frame.KindFloat
	case "stddev", "variance",
		"stddev_pop", "stddev_samp", "var_pop", "var_samp", "skewness", "kurtosis":
		return frame.KindFloat
	case "bool_and", "bool_or", "every", "any":
		return frame.KindBool
	default: // min, max, median, mode, first, last keep the column's type
		return input
	}
}

// aggField is the output field an aggregate produces from the field it reads.
//
// Most aggregates produce a scalar, for which a Kind is the whole answer. The
// collectors produce a list, and a list field is incomplete without Elem: the
// column cannot be built at all without knowing what it holds, so these two
// need the input Field rather than just its Kind.
func aggField(name, fn string, in frame.Field) frame.Field {
	switch fn {
	case "collect_list", "collect_set":
		elem := in
		elem.Name = ""
		return frame.Field{Name: name, Kind: frame.KindList, Elem: &elem}
	}
	kind := resultKind(fn, in.Kind)
	if kind == frame.KindDecimal {
		// The scale travels with the type. Without it the column is built at
		// scale zero and the unscaled integer is what a reader sees: a total
		// of 1000.00 rendered as 100000, which is not a rounding error but a
		// hundredfold one.
		precision, scale := in.Precision, in.Scale
		if fn == "avg" {
			// avg divides to four more places; see decimalResult.
			if scale+4 <= decimal.MaxPrecision {
				scale += 4
			} else {
				scale = decimal.MaxPrecision
			}
			precision = decimal.MaxPrecision
		}

		return frame.Field{Name: name, Kind: kind, Precision: precision, Scale: scale}
	}

	return frame.Field{Name: name, Kind: kind}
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
		// Arguments are checked here so a percentage of 2 is refused before a
		// row is read, like every other thing this function settles.
		if s.Fn == "percentile_approx" {
			if _, _, err := percentileArgs(s); err != nil {
				return nil, nil, nil, err
			}
		} else if len(s.Args) > 0 {
			return nil, nil, nil, fmt.Errorf(
				"UNEXPECTED_ARGUMENTS: %s takes no arguments", s.Fn)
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
		fields = append(fields, aggField(name, s.Fn, in[specIdx[i]]))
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
				g.accum[i] = newAccumulator(specs[i])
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

	// Written a column at a time rather than a row at a time. A collected list
	// has no frame.Value that could carry it through Append: a Value's
	// container view is a read-only window onto a column that already holds the
	// elements, so the only way to produce a list cell is to append it to its
	// column directly.
	out := frame.New(fields)
	for _, g := range ordered {
		for i, v := range g.key {
			out.AppendValueAt(i, v)
		}
		for i, s := range specs {
			c := len(groupBy) + i
			if a := g.accum[i]; a.collect {
				out.Col(c).AppendList(a.collected)
				continue
			}
			out.AppendValueAt(c, g.accum[i].result(s, fields[c].Kind))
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
	fn   string // which aggregate this is for; add() consults it at the edges
	n    int64  // non-null count
	nf   int64  // non-null numeric count, which avg and variance divide by
	sum  float64
	mean float64 // Welford's running mean
	m2   float64 // Welford's sum of squared deviations from the mean
	min  frame.Value
	max  frame.Value
	seen bool
	num  bool // whether any non-null value was numeric

	// The exact side, for a decimal column. Money is summed as an integer
	// count of its smallest unit, never through float64: adding a column of
	// pennies as floats drifts, and drifts identically everywhere, so three
	// clouds agreeing on the wrong total proves nothing.
	dec      bool  // a decimal was seen
	decSum   int64 // unscaled, at decScale
	decScale int32
	decLost  bool // the exact sum overflowed, so there is no answer to give

	// median's values, kept sorted at result time. This is a memory-bound
	// aggregate: every non-null value in the group is resident until Apply
	// returns.
	vals []float64

	// mode counts renderings of each distinct value. Ties resolve to the first
	// value that reached the winning count, so two runs of one input agree.
	counts map[string]int
	bestV  frame.Value
	bestN  int

	wantFirst bool // set by newAccumulator for `first`
	firstV    frame.Value
	seenFirst bool
	wantLast  bool // set for `last`
	lastV     frame.Value
	seenLast  bool

	bitAcc  int64
	haveBit bool

	// Third and fourth central moments, updated alongside Welford's mean and
	// M2 whenever a spec names skewness or kurtosis. moment arms them.
	m3, m4 float64
	moment bool

	trues, falses int64

	distinct map[string]struct{}

	// collected holds what a collector keeps, in the order the values were
	// seen. collect arms the branch in add, in the style of moment above, so
	// the other aggregates do not pay a comparison per value. collectSeen
	// dedupes for collect_set and stays nil for collect_list, which keeps its
	// duplicates.
	collect     bool
	collected   []frame.Value
	collectSeen map[string]struct{}

	// qs is percentile_approx's sketch, allocated only when a spec names it.
	// Its memory is bounded where median's is not, but not from the first row:
	// values accumulate raw until the head buffer fills at 50,000, and only
	// past that does the retained set stay bounded while the group grows. A
	// group smaller than that holds every value, same as median.
	qs *quantileSummaries
}

func newAccumulator(s Spec) *accumulator {
	fn := s.Fn
	a := &accumulator{fn: fn}
	switch fn {
	case "percentile_approx":
		// resolve has already checked these, so the error cannot fire here.
		_, accuracy, _ := percentileArgs(s)
		a.qs = newQuantileSummaries(1 / accuracy)
	case "median":
		a.vals = make([]float64, 0, 16)
	case "collect_list", "collect_set":
		// Non-nil and empty: a group whose every value was null collects an
		// empty list, not a null one. Measured against Spark 4.2.
		a.collect = true
		a.collected = make([]frame.Value, 0, 16)
		if fn == "collect_set" {
			a.collectSeen = map[string]struct{}{}
		}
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
	if a.collect {
		a.collectAdd(v)
	}
	if a.qs != nil {
		if f, ok := v.AsFloat(); ok {
			a.qs.insert(f)
		}
	}
	if v.Kind == frame.KindDecimal {
		a.addDecimal(v)
	}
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

// collectAdd keeps one non-null value for a collector. collect_list keeps
// every value including duplicates and in input order; collect_set keeps the
// first sighting of each distinct value. Spark leaves collect_set's order
// unspecified — it collects into a hash set — so first-seen is this engine's
// choice, made because a pipeline that produces a different file on a rerun of
// the same input is not one a diff can be read against.
func (a *accumulator) collectAdd(v frame.Value) {
	if a.collectSeen != nil {
		k, ok := v.Key()
		if !ok {
			k = v.String()
		}
		if _, dup := a.collectSeen[k]; dup {
			return
		}
		a.collectSeen[k] = struct{}{}
	}
	a.collected = append(a.collected, v)
}

func (a *accumulator) result(s Spec, kind frame.Kind) frame.Value {
	fn := s.Fn
	if a.qs != nil {
		percentage, _, _ := percentileArgs(s)
		a.qs.compress()
		q, ok := a.qs.query(percentage)
		if !ok {
			// Every value in the group was null. Spark answers NULL here,
			// where the collectors answer an empty list.
			return frame.NullOf(kind)
		}
		// Spark hands back the input's own type: an integer column answers an
		// integer, because the value returned is one that was actually seen.
		if kind == frame.KindInt {
			return frame.Int(int64(q))
		}
		return frame.Float(q)
	}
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
		// Spark's skewness is the biased moment ratio over NORMALIZED
		// central moments — verified against Spark 4.2 by the aggregate
		// sweep. m2 and m3 are un-normalized deviation sums, so the ratio
		// (m3/n)/(m2/n)^1.5 simplifies to m3*sqrt(n)/m2^1.5.
		if a.nf < 3 || a.m2 == 0 {
			return frame.NullOf(frame.KindFloat)
		}
		return frame.Float(a.m3 * math.Sqrt(float64(a.nf)) / math.Pow(a.m2, 1.5))
	case "kurtosis":
		// Excess kurtosis over the same biased moments; null below four
		// observations or without any spread.
		if a.nf < 4 || a.m2 == 0 {
			return frame.NullOf(frame.KindFloat)
		}
		return frame.Float(float64(a.nf)*a.m4/(a.m2*a.m2) - 3)
	case "approx_count_distinct":
		// Exact under the approximation's name: this engine counts the
		// distinct values rather than estimating them. Spark's answer is an
		// estimate around this number; the count here is the truth it
		// approximates, and never more than the group's row count.
		return frame.Int(int64(len(a.distinct)))
	}

	// A decimal column answers sum and avg exactly, before the float path
	// below gets a chance to approximate them.
	if a.dec && (fn == "sum" || fn == "avg") {
		return a.decimalResult(fn)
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

// addDecimal accumulates one exact value.
//
// Values in a column share a scale by construction, but a frame can be handed
// a value that disagrees, so the wider scale wins and the running total is
// lifted to meet it rather than the new value being truncated to fit.
func (a *accumulator) addDecimal(v frame.Value) {
	if a.decLost {
		return
	}
	if !a.dec {
		a.dec, a.decScale, a.decSum = true, v.Scale, v.I

		return
	}
	unscaled, scale := v.I, v.Scale
	if scale != a.decScale {
		if scale > a.decScale {
			lifted, err := decimal.Rescale(a.decSum, a.decScale, scale)
			if err != nil {
				a.decLost = true

				return
			}
			a.decSum, a.decScale = lifted, scale
		} else {
			lifted, err := decimal.Rescale(unscaled, scale, a.decScale)
			if err != nil {
				a.decLost = true

				return
			}
			unscaled = lifted
		}
	}
	sum, err := decimal.Add(a.decSum, unscaled)
	if err != nil {
		// A total past eighteen digits has no exact answer here, and a
		// wrapped one would be a smaller number reported as the truth.
		a.decLost = true

		return
	}
	a.decSum = sum
}

// decimalResult answers sum and avg for a decimal column.
//
// avg divides, which cannot be exact, so the scale and rounding are declared:
// four more places than the column carries, rounded half-up, which is what
// Spark does for decimal division. A pipeline moved from that engine gets the
// same number rather than a differently-rounded one.
func (a *accumulator) decimalResult(fn string) frame.Value {
	// Guarded on the non-null count, not the numeric-float count: AsFloat
	// refuses decimals by design, so nf is zero for a decimal column and
	// using it here made every exact total report as null.
	if a.decLost || a.n == 0 {
		return frame.NullOf(frame.KindDecimal)
	}
	if fn == "sum" {
		return frame.Decimal(a.decSum, a.decScale)
	}
	target := a.decScale + 4
	if target > decimal.MaxPrecision {
		target = decimal.MaxPrecision
	}
	avg, err := decimal.Div(a.decSum, a.n, a.decScale, 0, target, decimal.HalfUp)
	if err != nil {
		return frame.NullOf(frame.KindDecimal)
	}

	return frame.Decimal(avg, target)
}
