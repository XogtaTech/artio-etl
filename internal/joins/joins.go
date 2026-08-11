// Package joins implements the eight join types the pipeline contract exposes,
// as hash joins over materialised frames.
//
// Two decisions here carry all the subtlety.
//
// First, a null key never matches — not the other side, and not another null.
// frame.Value.Key() refuses to produce a key for a null, and every code path
// treats that refusal as "this row participates in no pair". That single rule is
// what makes an inner join drop the null-customer order while an anti join keeps
// it, and it is the difference the fixture rows were built to expose.
//
// Second, an equi-join on named keys follows USING semantics: the key column is
// emitted once, from the side that has it. A cross join has no keys, so nothing
// collapses a duplicated name and the caller must alias one side. Rather than
// silently emitting two columns with the same name — which the writers would
// then disagree about — that case is a typed error.
package joins

import (
	"fmt"
	"strings"

	"github.com/xogtatech/etl-engine-go/internal/frame"
)

// Type is a join kind from the contract.
type Type string

const (
	Inner       Type = "inner"
	Left        Type = "left"
	Right       Type = "right"
	Full        Type = "full"
	Semi        Type = "semi"
	Anti        Type = "anti"
	Cross       Type = "cross"
	Passthrough Type = "passthrough"
)

// Valid reports whether t is a join type this engine implements.
func Valid(t Type) bool {
	switch t {
	case Inner, Left, Right, Full, Semi, Anti, Cross, Passthrough:
		return true
	}
	return false
}

// Spec describes one join: the two inputs, the type, and the key columns.
//
// LeftKeys and RightKeys are positionally paired. For Cross and Passthrough
// they are empty.
type Spec struct {
	Type      Type
	LeftKeys  []string
	RightKeys []string
	// Aliases renames an output column, applied after the join. It is how a
	// cross join resolves a name both sides carry.
	Aliases map[string]string
	// Workers caps the partitioned join's goroutines. 0 means GOMAXPROCS; 1
	// forces the serial path, which the tests use to prove the two agree.
	Workers int
}

// Result is the joined frame.
type Result struct {
	Frame *frame.Frame
}

// keyOf builds the composite hash key for a row, returning ok=false when any
// component is null. A composite key with one null component matches nothing,
// which is the same rule applied per-column.
func keyOf(row []frame.Value, idx []int) (string, bool) {
	var b strings.Builder
	for n, i := range idx {
		k, ok := row[i].Key()
		if !ok {
			return "", false
		}
		if n > 0 {
			b.WriteByte(0x1f) // unit separator: cannot occur in a rendered key
		}
		b.WriteString(k)
	}
	return b.String(), true
}

func resolveKeys(f *frame.Frame, names []string, side string) ([]int, error) {
	idx := make([]int, len(names))
	for i, n := range names {
		j := f.Index(n)
		if j < 0 {
			return nil, fmt.Errorf("COLUMN_NOT_FOUND: %s side has no column %q", side, n)
		}
		idx[i] = j
	}
	return idx, nil
}

// Execute runs the join and returns the resulting frame.
func Execute(left, right *frame.Frame, spec Spec) (*Result, error) {
	if !Valid(spec.Type) {
		return nil, fmt.Errorf("UNSUPPORTED_JOIN: %q", spec.Type)
	}
	if spec.Type == Passthrough {
		// One input and no second side; filters are applied by the caller.
		return &Result{Frame: cloneFrame(left, spec.Aliases)}, nil
	}
	if spec.Type == Cross {
		return crossJoin(left, right, spec)
	}
	if len(spec.LeftKeys) == 0 || len(spec.LeftKeys) != len(spec.RightKeys) {
		return nil, fmt.Errorf("JOIN_KEYS_INVALID: %s join needs matching left and right keys", spec.Type)
	}

	lIdx, err := resolveKeys(left, spec.LeftKeys, "left")
	if err != nil {
		return nil, err
	}
	rIdx, err := resolveKeys(right, spec.RightKeys, "right")
	if err != nil {
		return nil, err
	}

	// Partition when there is enough work to pay for it and the join type is
	// one the partitioned path implements.
	if w := workerCount(spec.Workers); w > 1 &&
		left.NumRows() >= parallelThreshold && canParallelise(spec.Type) {
		return parallelJoin(left, right, lIdx, rIdx, spec, w)
	}

	switch spec.Type {
	case Semi, Anti:
		return semiAnti(left, right, lIdx, rIdx, spec)
	case Right:
		// A right join is a left join with the sides swapped, then the columns
		// put back in declared order. Implementing it directly would duplicate
		// the outer-padding logic for no benefit.
		return rightJoin(left, right, lIdx, rIdx, spec)
	default:
		return hashJoin(left, right, lIdx, rIdx, spec)
	}
}

// outputSchema builds the joined schema: every left column, then every right
// column except the ones consumed as keys (USING semantics).
func outputSchema(left, right *frame.Frame, rIdx []int) ([]frame.Field, []int, error) {
	drop := make(map[int]bool, len(rIdx))
	for _, i := range rIdx {
		drop[i] = true
	}
	fields := make([]frame.Field, 0, len(left.Fields)+len(right.Fields))
	fields = append(fields, left.Fields...)

	keep := make([]int, 0, len(right.Fields))
	for i, fl := range right.Fields {
		if drop[i] {
			continue
		}
		keep = append(keep, i)
		fields = append(fields, fl)
	}
	if err := checkDuplicates(fields); err != nil {
		return nil, nil, err
	}
	return fields, keep, nil
}

func checkDuplicates(fields []frame.Field) error {
	seen := make(map[string]bool, len(fields))
	for _, fl := range fields {
		if seen[fl.Name] {
			return fmt.Errorf(
				"AMBIGUOUS_COLUMN: %q appears on both sides; alias one of them", fl.Name)
		}
		seen[fl.Name] = true
	}
	return nil
}

func project(row []frame.Value, keep []int) []frame.Value {
	out := make([]frame.Value, len(keep))
	for i, j := range keep {
		out[i] = row[j]
	}
	return out
}

func nullsFor(fields []frame.Field, keep []int) []frame.Value {
	out := make([]frame.Value, len(keep))
	for i, j := range keep {
		out[i] = frame.NullOf(fields[j].Kind)
	}
	return out
}

// hashJoin covers inner, left and full. The right side is built into a hash
// table; the left side probes it.
func hashJoin(left, right *frame.Frame, lIdx, rIdx []int, spec Spec) (*Result, error) {
	fields, keep, err := outputSchema(left, right, rIdx)
	if err != nil {
		return nil, err
	}
	out := frame.New(fields)

	table := make(map[string][]int, right.NumRows())
	for i, row := range right.Rows {
		if k, ok := keyOf(row, rIdx); ok {
			table[k] = append(table[k], i)
		}
		// A right row with a null key is unmatchable. For a full join it still
		// has to appear as an unmatched right row, which the sweep below does
		// by tracking matches rather than by consulting this table.
	}

	matchedRight := make([]bool, right.NumRows())
	for _, lrow := range left.Rows {
		k, ok := keyOf(lrow, lIdx)
		var hits []int
		if ok {
			hits = table[k]
		}
		if len(hits) == 0 {
			if spec.Type == Left || spec.Type == Full {
				row := append(append([]frame.Value{}, lrow...), nullsFor(right.Fields, keep)...)
				if err := out.Append(row); err != nil {
					return nil, err
				}
			}
			continue
		}
		for _, ri := range hits {
			matchedRight[ri] = true
			row := append(append([]frame.Value{}, lrow...), project(right.Rows[ri], keep)...)
			if err := out.Append(row); err != nil {
				return nil, err
			}
		}
	}

	if spec.Type == Full {
		leftNulls := left.NullRow()
		for i, rrow := range right.Rows {
			if matchedRight[i] {
				continue
			}
			// The key columns live on the left in the output schema, so an
			// unmatched right row carries its key values across into them.
			row := append([]frame.Value{}, leftNulls...)
			for n, li := range lIdx {
				row[li] = rrow[rIdx[n]]
			}
			row = append(row, project(rrow, keep)...)
			if err := out.Append(row); err != nil {
				return nil, err
			}
		}
	}

	return &Result{Frame: applyAliases(out, spec.Aliases)}, nil
}

// rightJoin emits every right row, padding the left side where there is no
// match. The output schema stays left-then-right so a pipeline can swap the
// join type without its targets changing shape.
func rightJoin(left, right *frame.Frame, lIdx, rIdx []int, spec Spec) (*Result, error) {
	fields, keep, err := outputSchema(left, right, rIdx)
	if err != nil {
		return nil, err
	}
	out := frame.New(fields)

	table := make(map[string][]int, left.NumRows())
	for i, row := range left.Rows {
		if k, ok := keyOf(row, lIdx); ok {
			table[k] = append(table[k], i)
		}
	}

	leftNulls := left.NullRow()
	for _, rrow := range right.Rows {
		k, ok := keyOf(rrow, rIdx)
		var hits []int
		if ok {
			hits = table[k]
		}
		if len(hits) == 0 {
			row := append([]frame.Value{}, leftNulls...)
			for n, li := range lIdx {
				row[li] = rrow[rIdx[n]]
			}
			row = append(row, project(rrow, keep)...)
			if err := out.Append(row); err != nil {
				return nil, err
			}
			continue
		}
		for _, li := range hits {
			row := append(append([]frame.Value{}, left.Rows[li]...), project(rrow, keep)...)
			if err := out.Append(row); err != nil {
				return nil, err
			}
		}
	}
	return &Result{Frame: applyAliases(out, spec.Aliases)}, nil
}

// semiAnti emits left rows only, with no right-hand columns at all.
func semiAnti(left, right *frame.Frame, lIdx, rIdx []int, spec Spec) (*Result, error) {
	present := make(map[string]bool, right.NumRows())
	for _, row := range right.Rows {
		if k, ok := keyOf(row, rIdx); ok {
			present[k] = true
		}
	}
	out := frame.New(append([]frame.Field{}, left.Fields...))
	for _, lrow := range left.Rows {
		k, ok := keyOf(lrow, lIdx)
		matched := ok && present[k]
		if (spec.Type == Semi) == matched {
			if err := out.Append(append([]frame.Value{}, lrow...)); err != nil {
				return nil, err
			}
		}
	}
	return &Result{Frame: applyAliases(out, spec.Aliases)}, nil
}

// crossJoin is the cartesian product. With no key there is nothing to collapse a
// shared column name, so a collision that an alias has not resolved is an error.
func crossJoin(left, right *frame.Frame, spec Spec) (*Result, error) {
	fields := append(append([]frame.Field{}, left.Fields...), right.Fields...)
	fields = aliasFields(fields, spec.Aliases)
	if err := checkDuplicates(fields); err != nil {
		return nil, err
	}
	out := frame.New(fields)
	for _, l := range left.Rows {
		for _, r := range right.Rows {
			row := append(append([]frame.Value{}, l...), r...)
			if err := out.Append(row); err != nil {
				return nil, err
			}
		}
	}
	return &Result{Frame: out}, nil
}

func aliasFields(fields []frame.Field, aliases map[string]string) []frame.Field {
	if len(aliases) == 0 {
		return fields
	}
	out := make([]frame.Field, len(fields))
	copy(out, fields)
	// An alias applies to the first column with that name, so `cust_id -> o_cust_id`
	// renames the left side and leaves the right side to keep the bare name.
	for name, to := range aliases {
		for i := range out {
			if out[i].Name == name {
				out[i].Name = to
				break
			}
		}
	}
	return out
}

func applyAliases(f *frame.Frame, aliases map[string]string) *frame.Frame {
	if len(aliases) == 0 {
		return f
	}
	f.Fields = aliasFields(f.Fields, aliases)
	return f
}

func cloneFrame(f *frame.Frame, aliases map[string]string) *frame.Frame {
	out := frame.New(aliasFields(append([]frame.Field{}, f.Fields...), aliases))
	out.Rows = make([][]frame.Value, len(f.Rows))
	for i, r := range f.Rows {
		out.Rows[i] = append([]frame.Value{}, r...)
	}
	return out
}
