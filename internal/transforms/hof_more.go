package transforms

// The remaining higher-order functions: exists, forall, zip_with, map_filter,
// transform_keys, transform_values. They take a function *name* where Spark
// takes a lambda, exactly as array_transform, array_filter and array_aggregate
// do (see hof.go for why), and the named function receives what the lambda's
// parameters would be:
//
//	exists(arr, 'fn', extra...)         fn(element, extra...)        -> boolean
//	forall(arr, 'fn', extra...)         fn(element, extra...)        -> boolean
//	zip_with(a, b, 'fn', extra...)      fn(a_i, b_i, extra...)
//	map_filter(m, 'fn', extra...)       fn(key, value, extra...)     -> boolean
//	transform_keys(m, 'fn', extra...)   fn(key, value, extra...)     -> new key
//	transform_values(m, 'fn', extra...) fn(key, value, extra...)     -> new value
//
// For zip_with the second array is the first declared argument, then the name.
//
// The three-valued logic is Spark's: exists answers true if any predicate
// result is true, otherwise null if any was null, otherwise false; forall is
// the mirror (false if any is false, otherwise null if any is null, otherwise
// true). An empty array is false for exists and true for forall.

import (
	"fmt"

	"github.com/xogtatech/snook-etl/internal/frame"
)

// predicate calls the named function and insists on a boolean (or null).
func predicate(call, fn string, owner frame.Value, extra []resolved) (frame.Value, error) {
	r, err := callNamed(fn, owner, extra)
	if err != nil {
		return frame.Value{}, err
	}
	if !r.Null && r.Kind != frame.KindBool {
		return frame.Value{}, fmt.Errorf(
			"DATATYPE_MISMATCH: %s's function %q must answer a boolean, not %s", call, fn, kindWord(r))
	}
	return r, nil
}

// pairArgs is the (first, rest...) argument list for a named function that
// takes two leading values.
func pairArgs(second frame.Value, extra []resolved) []resolved {
	return append([]resolved{{val: second}}, extra...)
}

func init() {
	quantifier := func(name string, decisive bool) {
		register(name, "array", frame.KindBool, false, func(o frame.Value, args []resolved) (frame.Value, error) {
			fn, extra, err := namedFn(name, args)
			if err != nil {
				return frame.Value{}, err
			}
			if err := wantList(name, o, "first"); err != nil {
				return frame.Value{}, err
			}
			sawNull := false
			for i := 0; i < o.ListLen(); i++ {
				r, err := predicate(name, fn, o.ListAt(i), extra)
				if err != nil {
					return frame.Value{}, err
				}
				switch {
				case r.Null:
					sawNull = true
				case r.B == decisive:
					return frame.Bool(decisive), nil
				}
			}
			if sawNull {
				return frame.NullOf(frame.KindBool), nil
			}
			return frame.Bool(!decisive), nil
		})
	}
	quantifier("exists", true)
	quantifier("forall", false)

	register("zip_with", "array", frame.KindList, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 2 {
			return frame.Value{}, errNeeds("zip_with", "a second array and a function name")
		}
		right := args[0].asValue()
		fn, extra, err := namedFn("zip_with", args[1:])
		if err != nil {
			return frame.Value{}, err
		}
		if err := wantList("zip_with", o, "first"); err != nil {
			return frame.Value{}, err
		}
		if !right.Null {
			if err := wantList("zip_with", right, "second"); err != nil {
				return frame.Value{}, err
			}
		}
		if right.Null {
			return frame.NullOf(frame.KindList), nil
		}
		n := o.ListLen()
		if right.ListLen() > n {
			n = right.ListLen()
		}
		out := make([]frame.Value, n)
		for i := 0; i < n; i++ {
			l, r := frame.NullOf(frame.KindString), frame.NullOf(frame.KindString)
			if i < o.ListLen() {
				l = o.ListAt(i)
			}
			if i < right.ListLen() {
				r = right.ListAt(i)
			}
			out[i], err = callNamed(fn, l, pairArgs(r, extra))
			if err != nil {
				return frame.Value{}, err
			}
		}
		out = widenNumeric(out)
		return listValueTyped(out, elemFieldOf(out)), nil
	})

	register("map_filter", "map", frame.KindMap, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		fn, extra, err := namedFn("map_filter", args)
		if err != nil {
			return frame.Value{}, err
		}
		if err := wantMap("map_filter", o); err != nil {
			return frame.Value{}, err
		}
		entries := mapEntries(o)
		kf, vf := mapFields(entries)
		var keys, vals []frame.Value
		for _, e := range entries {
			r, err := predicate("map_filter", fn, e.k, pairArgs(e.v, extra))
			if err != nil {
				return frame.Value{}, err
			}
			if !r.Null && r.B {
				keys, vals = append(keys, e.k), append(vals, e.v)
			}
		}
		return mapValueFields(keys, vals, kf, vf), nil
	})

	register("transform_keys", "map", frame.KindMap, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		fn, extra, err := namedFn("transform_keys", args)
		if err != nil {
			return frame.Value{}, err
		}
		if err := wantMap("transform_keys", o); err != nil {
			return frame.Value{}, err
		}
		entries := mapEntries(o)
		keys := make([]frame.Value, len(entries))
		vals := make([]frame.Value, len(entries))
		for i, e := range entries {
			keys[i], err = callNamed(fn, e.k, pairArgs(e.v, extra))
			if err != nil {
				return frame.Value{}, err
			}
			vals[i] = e.v
		}
		if len(entries) == 0 {
			return mapValue(nil, nil), nil
		}
		return buildMap("transform_keys", keys, vals)
	})

	register("transform_values", "map", frame.KindMap, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		fn, extra, err := namedFn("transform_values", args)
		if err != nil {
			return frame.Value{}, err
		}
		if err := wantMap("transform_values", o); err != nil {
			return frame.Value{}, err
		}
		entries := mapEntries(o)
		keys := make([]frame.Value, len(entries))
		vals := make([]frame.Value, len(entries))
		for i, e := range entries {
			keys[i] = e.k
			vals[i], err = callNamed(fn, e.k, pairArgs(e.v, extra))
			if err != nil {
				return frame.Value{}, err
			}
		}
		kf, _ := mapFields(entries)
		vf := *elemFieldOf(vals)
		vf.Name = "value"
		return mapValueFields(keys, vals, kf, vf), nil
	})
}
