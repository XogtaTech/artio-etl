package transforms

// The array family, phase 2b: everything here reads and writes list cells
// through the same three shapes the vertical slice proved — produce a list,
// read a list, navigate a list. Equality across all of them goes through
// CompareValues, so a null element equals only another null element and
// numbers compare numerically whatever their rendering.

import (
	"fmt"
	"math"
	"sort"
	"strings"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// listElems materialises every element of a list cell. False for a null cell
// or a value that is not a list.
func listElems(o frame.Value) ([]frame.Value, bool) {
	if o.Null || o.Kind != frame.KindList {
		return nil, false
	}
	n := o.ListLen()
	out := make([]frame.Value, n)
	for i := range out {
		out[i] = o.ListAt(i)
	}
	return out, true
}

// firstNonNull scans a run of elements for the type the column should declare;
// an all-null list still declares string, the engine's least surprising type.
func init() {
	// array(v1, v2, ...): the constructor. The owning column is the first
	// element, matching the engine's convention that nothing is evaluated
	// outside a row.
	register("array", "array", frame.KindList, true, func(o frame.Value, args []resolved) (frame.Value, error) {
		vals := make([]frame.Value, 0, len(args)+1)
		vals = append(vals, o)
		for _, a := range args {
			vals = append(vals, a.asValue())
		}
		return listValue(vals), nil
	})

	contains := func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 1 {
			return frame.NullOf(frame.KindBool), nil
		}
		elems, ok := listElems(o)
		if !ok {
			return frame.NullOf(frame.KindBool), nil
		}
		want := args[0].asValue()
		for _, e := range elems {
			if CompareValues(e, want) == 0 {
				return frame.Bool(true), nil
			}
		}
		return frame.Bool(false), nil
	}
	register("array_contains", "array", frame.KindBool, false, contains)

	distinct := func(o frame.Value, _ []resolved) (frame.Value, error) {
		elems, ok := listElems(o)
		if !ok {
			return frame.NullOf(frame.KindList), nil
		}
		var out []frame.Value
		for _, e := range elems {
			dup := false
			for _, kept := range out {
				if CompareValues(e, kept) == 0 {
					dup = true
					break
				}
			}
			if !dup {
				out = append(out, e)
			}
		}
		return listValue(out), nil
	}
	register("array_distinct", "array", frame.KindList, false, distinct)

	// union keeps every occurrence from both sides; intersect and except
	// deduplicate their answers, matching Spark's set semantics.
	setOp := func(name string) {
		register(name, "array", frame.KindList, false, func(o frame.Value, args []resolved) (frame.Value, error) {
			if len(args) < 1 {
				return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: %s needs a second array", name)
			}
			left, ok := listElems(o)
			if !ok {
				return frame.NullOf(frame.KindList), nil
			}
			right, ok := listElems(args[0].asValue())
			if !ok {
				return frame.NullOf(frame.KindList), nil
			}
			inRight := func(e frame.Value) bool {
				for _, r := range right {
					if CompareValues(e, r) == 0 {
						return true
					}
				}
				return false
			}
			var out []frame.Value
			switch name {
			case "array_union":
				for _, e := range left {
					if !inRight(e) {
						out = append(out, e)
					}
				}
				out = append(out, right...)
			case "array_intersect":
				seen := map[string]bool{}
				for _, e := range left {
					if inRight(e) && !seen[e.String()] {
						out = append(out, e)
						seen[e.String()] = true
					}
				}
			default: // except
				for _, e := range left {
					if !inRight(e) {
						out = append(out, e)
					}
				}
			}
			return listValue(out), nil
		})
	}
	setOp("array_union")
	setOp("array_intersect")
	setOp("array_except")

	// array_join(list, delim [, nullReplacement]): strings join with the
	// delimiter; nulls vanish unless a replacement is given.
	register("array_join", "string", frame.KindString, true, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 1 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: array_join needs a delimiter")
		}
		if o.Null {
			return frame.NullOf(frame.KindString), nil
		}
		elems, ok := listElems(o)
		if !ok {
			return frame.NullOf(frame.KindString), nil
		}
		nullText := ""
		if len(args) > 1 && !args[1].isNull() {
			nullText = args[1].asString()
		}
		parts := make([]string, 0, len(elems))
		for _, e := range elems {
			if e.Null {
				parts = append(parts, nullText)
				continue
			}
			parts = append(parts, e.String())
		}
		return frame.Str(strings.Join(parts, args[0].asString())), nil
	})

	extreme := func(name string, better func(a, b frame.Value) bool) {
		register(name, "array", frame.KindString, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
			elems, ok := listElems(o)
			if !ok || len(elems) == 0 {
				return frame.NullOf(frame.KindString), nil
			}
			best := elems[0]
			for _, e := range elems[1:] {
				if better(e, best) {
					best = e
				}
			}
			return best, nil
		})
	}
	extreme("array_max", func(a, b frame.Value) bool { return CompareValues(a, b) > 0 })
	extreme("array_min", func(a, b frame.Value) bool { return CompareValues(a, b) < 0 })

	// array_position is 1-based; absent answers 0.
	register("array_position", "array", frame.KindInt, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 1 {
			return frame.NullOf(frame.KindInt), nil
		}
		elems, ok := listElems(o)
		if !ok || o.Null || args[0].isNull() {
			return frame.NullOf(frame.KindInt), nil
		}
		want := args[0].asValue()
		for i, e := range elems {
			if CompareValues(e, want) == 0 {
				return frame.Int(int64(i + 1)), nil
			}
		}
		return frame.Int(0), nil
	})

	register("array_remove", "array", frame.KindList, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 1 {
			return frame.NullOf(frame.KindList), nil
		}
		elems, ok := listElems(o)
		if !ok || o.Null || args[0].isNull() {
			return frame.NullOf(frame.KindList), nil
		}
		want := args[0].asValue()
		var out []frame.Value
		for _, e := range elems {
			if CompareValues(e, want) != 0 {
				out = append(out, e)
			}
		}
		return listValue(out), nil
	})

	register("array_repeat", "array", frame.KindList, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		n := 1
		if len(args) >= 1 {
			if v, ok := args[0].asInt(); ok {
				n = v
			}
		}
		if n < 0 {
			n = 0
		}
		if err := checkGrowth("array_repeat", int64(n), approxValueBytes(o)); err != nil {
			return frame.Value{}, err
		}
		out := make([]frame.Value, n)
		for i := range out {
			out[i] = o
		}
		elem := fieldOfValue("", o)
		return listValueTyped(out, &elem), nil
	})

	register("array_sort", "array", frame.KindList, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		elems, ok := listElems(o)
		if !ok {
			return frame.NullOf(frame.KindList), nil
		}
		sort.SliceStable(elems, func(a, b int) bool { return CompareValues(elems[a], elems[b]) < 0 })
		return listValueTyped(elems, elemFieldOf(elems)), nil
	})

	register("slice", "array", frame.KindList, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		elems, ok := listElems(o)
		if !ok || len(args) < 2 || args[0].isNull() || args[1].isNull() {
			return frame.NullOf(frame.KindList), nil
		}
		start, err := sliceIntArg(args[0], "start")
		if err != nil {
			return frame.Value{}, err
		}
		length, err := sliceIntArg(args[1], "length")
		if err != nil {
			return frame.Value{}, err
		}
		if err := sliceArgsValid(start, length); err != nil {
			return frame.Value{}, err
		}
		lo, hi := sliceBounds(start, length, len(elems))
		return listValueTyped(elems[lo:hi], elemFieldOf(elems)), nil
	})

	// sequence(start, stop): ascending (or descending) whole numbers inclusive
	// of both ends, stepping by one — the default Spark gives when no step is
	// declared. The owning column is start.
	register("sequence", "array", frame.KindList, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 1 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: sequence needs a stop value")
		}
		start, ok1 := o.AsFloat()
		stop, ok2 := args[0].asFloat()
		if !ok1 || !ok2 {
			return frame.NullOf(frame.KindList), nil
		}
		step := 1.0
		if stop < start {
			step = -1.0
		}
		var out []frame.Value
		for x := start; ; x += step {
			out = append(out, frame.Int(int64(x)))
			if (step > 0 && x >= stop) || (step < 0 && x <= stop) {
				break
			}
			if len(out) > 1_000_000 {
				return frame.Value{}, fmt.Errorf(
					"INVALID_RANGE: sequence would emit more than a million rows; declare a step or narrower bounds")
			}
		}
		return listValue(out), nil
	})

	register("flatten", "array", frame.KindList, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		elems, ok := listElems(o)
		if !ok {
			return frame.NullOf(frame.KindList), nil
		}
		var out []frame.Value
		elemField := frame.Field{Kind: frame.KindString}
		for _, inner := range elems {
			innerElems, ok := listElems(inner)
			if !ok {
				continue // a non-list member has nothing to flatten
			}
			out = append(out, innerElems...)
			if len(innerElems) > 0 && !innerElems[0].Null {
				elemField = frame.Field{Kind: innerElems[0].Kind}
			}
		}
		return listValueTyped(out, &elemField), nil
	})

	// reverse over a list mirrors elements; over a string it reverses runes.
	// One name, two inputs, so the registration replaces neither.
	register("reverse", "string", frame.KindString, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		if o.Kind == frame.KindList {
			elems, ok := listElems(o)
			if !ok {
				return frame.NullOf(frame.KindList), nil
			}
			out := make([]frame.Value, len(elems))
			for i, e := range elems {
				out[len(elems)-1-i] = e
			}
			return listValueTyped(out, elemFieldOf(elems)), nil
		}
		r := []rune(o.String())
		for i, j := 0, len(r)-1; i < j; i, j = i+1, j-1 {
			r[i], r[j] = r[j], r[i]
		}
		return frame.Str(string(r)), nil
	})

}

// sliceIntArg reads one of slice's start and length. Spark types both as INT,
// so a value outside the INT range is the overflow Spark's cast raises rather
// than a number wrapped or widened.
func sliceIntArg(r resolved, name string) (int, error) {
	n, ok := r.asInt()
	if !ok {
		return 0, fmt.Errorf("DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE: the %s of slice must be an INT", name)
	}
	if n < math.MinInt32 || n > math.MaxInt32 {
		return 0, fmt.Errorf("CAST_OVERFLOW: the %s of slice, %dL of the type \"BIGINT\", cannot be cast to \"INT\" due to an overflow", name, n)
	}
	return n, nil
}

// sliceArgsValid raises what Spark raises for a start of 0 (array positions
// start at 1) or a negative length.
func sliceArgsValid(start, length int) error {
	if start == 0 {
		return fmt.Errorf("INVALID_PARAMETER_VALUE.START: the value of parameter(s) `start` in `slice` is invalid: expects a positive or a negative value for `start`, but got 0")
	}
	if length < 0 {
		return fmt.Errorf("INVALID_PARAMETER_VALUE.LENGTH: the value of parameter(s) `length` in `slice` is invalid: expects `length` greater than or equal to 0, but got %d", length)
	}
	return nil
}

// sliceBounds is the 0-based [lo, hi) slice(x, start, length) takes from n
// elements, as Spark computes it: a positive start is a 1-based position, a
// negative one counts from the end, and a start before the first or after the
// last element answers an empty array. start and length are INT-range and
// sliceArgsValid holds, so nothing here overflows.
func sliceBounds(start, length, n int) (lo, hi int) {
	idx := start - 1
	if start < 0 {
		idx = start + n
	}
	if idx < 0 || idx >= n {
		return 0, 0
	}
	return idx, idx + min(length, n-idx)
}
