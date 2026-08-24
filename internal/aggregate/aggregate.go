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
var Supported = map[string]bool{
	"avg": true, "count": true, "max": true, "min": true,
	"stddev": true, "sum": true, "variance": true,
}

// resultKind is the type an aggregate produces.
func resultKind(fn string, input frame.Kind) frame.Kind {
	switch fn {
	case "count":
		return frame.KindInt
	case "avg", "stddev", "variance", "sum":
		return frame.KindFloat
	default: // min, max keep the column's type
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
				g.accum[i] = &accumulator{}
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
type accumulator struct {
	n    int64 // non-null count
	nf   int64 // non-null numeric count, which avg and variance divide by
	sum  float64
	mean float64 // Welford's running mean
	m2   float64 // Welford's sum of squared deviations from the mean
	min  frame.Value
	max  frame.Value
	seen bool
	num  bool // whether any non-null value was numeric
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
		// Welford's online algorithm. The textbook `sumSq − n·mean²` form
		// subtracts two nearly equal numbers for low-variance data, and for
		// large magnitudes it loses so much precision that a column of
		// values around 1e8 yields a negative or zero variance from genuinely
		// spread data. Welford keeps the deviations small and never
		// cancels.
		d := f - a.mean
		a.mean += d / float64(a.nf)
		a.m2 += d * (f - a.mean)
	}
	if !a.seen {
		a.min, a.max, a.seen = v, v, true
		return
	}
	if less(v, a.min) {
		a.min = v
	}
	if less(a.max, v) {
		a.max = v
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
	case "variance", "stddev":
		if a.nf < 2 {
			// Sample statistics are undefined for one observation.
			return frame.NullOf(frame.KindFloat)
		}
		// Sample variance, n-1 denominator, matching Spark's `variance`.
		v := a.m2 / float64(a.nf-1)
		if v < 0 {
			v = 0 // guard the floating-point edge near zero variance
		}
		if fn == "variance" {
			return frame.Float(v)
		}
		return frame.Float(math.Sqrt(v))
	}
	return frame.NullOf(frame.KindFloat)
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
