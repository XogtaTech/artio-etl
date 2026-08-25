package transforms

// The array family, phase 2b: everything here reads and writes list cells
// through the same three shapes the vertical slice proved — produce a list,
// read a list, navigate a list. Equality across all of them goes through
// compareValues, so a null element equals only another null element and
// numbers compare numerically whatever their rendering.

import (
	"fmt"
	"sort"
	"strings"

	"github.com/xogtatech/etl-engine-go/internal/frame"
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
			if compareValues(e, want) == 0 {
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
				if compareValues(e, kept) == 0 {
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
					if compareValues(e, r) == 0 {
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
	extreme("array_max", func(a, b frame.Value) bool { return compareValues(a, b) > 0 })
	extreme("array_min", func(a, b frame.Value) bool { return compareValues(a, b) < 0 })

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
			if compareValues(e, want) == 0 {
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
			if compareValues(e, want) != 0 {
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
		out := make([]frame.Value, n)
		for i := range out {
			out[i] = o
		}
		return listValueTyped(out, &frame.Field{Kind: o.Kind}), nil
	})

	register("array_sort", "array", frame.KindList, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		elems, ok := listElems(o)
		if !ok {
			return frame.NullOf(frame.KindList), nil
		}
		sort.SliceStable(elems, func(a, b int) bool { return compareValues(elems[a], elems[b]) < 0 })
		return listValueTyped(elems, elemFieldOf(elems)), nil
	})

	register("slice", "array", frame.KindList, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		elems, ok := listElems(o)
		if !ok || len(args) < 2 {
			return frame.NullOf(frame.KindList), nil
		}
		start, _ := args[0].asInt()
		length, _ := args[1].asInt()
		if length < 0 {
			return frame.NullOf(frame.KindList), nil
		}
		if start < 0 { // negative start counts from the end, as Spark does
			start += len(elems) + 1
		}
		if start < 1 {
			start = 1
		}
		if start > len(elems) {
			return listValueTyped(nil, elemFieldOf(elems)), nil
		}
		end := start - 1 + length
		if end > len(elems) {
			end = len(elems)
		}
		// start is a 1-based position; the slice underneath is 0-based.
		return listValueTyped(elems[start-1:end], elemFieldOf(elems)), nil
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

	// Every match of a capture group, as a list — the array-returning sibling
	// of regexp_extract that was waiting for list kinds to exist.
	register("regexp_extract_all", "string", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 1 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: regexp_extract_all needs a pattern")
		}
		re, err := compilePattern(args[0].asString())
		if err != nil {
			return frame.Value{}, err
		}
		idx := 1
		if len(args) > 1 {
			idx, _ = args[1].asInt()
		}
		matches := re.FindAllStringSubmatch(o.String(), -1)
		var out []frame.Value
		elem := frame.Field{Kind: frame.KindString}
		for _, m := range matches {
			if idx < 0 || idx >= len(m) {
				continue
			}
			out = append(out, frame.Str(m[idx]))
		}
		return listValueTyped(out, &elem), nil
	})
}

// elemFieldOf infers the declared element field from the first non-null
// element, falling back to string.
func elemFieldOf(elems []frame.Value) *frame.Field {
	for _, e := range elems {
		if !e.Null {
			return &frame.Field{Kind: e.Kind}
		}
	}
	return &frame.Field{Kind: frame.KindString}
}
