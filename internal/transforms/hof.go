package transforms

import (
	"fmt"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// Higher-order array functions, phase B of the extensibility plan in
// docs/ROADMAP.md: forms that take a *function name* where Spark takes a
// lambda.
//
//	array_transform(items, 'upper')
//	array_filter(entries, 'udf_is_recent', 30)
//	array_aggregate(amounts, 'try_add', 0)
//
// Lambda syntax is deliberately absent. The contract is shared with the PySpark
// engine, which cannot honour a lambda this engine invented, and cross-engine
// portability is the project's promise; a named function costs no new grammar
// and covers what lambdas are actually used for here. A Spark-routed document
// carrying a real lambda stays a typed refusal naming the feature.
//
// Semantics measured against Spark 4.2, and they are not uniform across the
// three: a null array answers NULL everywhere, but a null *element* is
// transformed like any other value, silently dropped by filter, and poisons an
// aggregate's accumulator.

// callNamed invokes a registered function on one element under the same null
// rule Apply uses, so an element inside array_transform behaves exactly as the
// same call on a column would.
func callNamed(fn string, owner frame.Value, extra []resolved) (frame.Value, error) {
	e, ok := registry[fn]
	if !ok {
		return frame.Value{}, notFound(fn)
	}
	if WindowKnown(fn) {
		return frame.Value{}, fmt.Errorf(
			"WINDOW_INVALID: %q is a window function and answers about position in a partition, not about one element", fn)
	}
	if owner.Null && !e.nullSafe {
		return frame.NullOf(e.kind), nil
	}
	return e.fn(owner, extra)
}

// namedFn reads the function-name argument shared by all three forms.
func namedFn(call string, args []resolved) (string, []resolved, error) {
	if len(args) < 1 {
		return "", nil, errNeeds(call, "a function name")
	}
	if !args[0].lit {
		return "", nil, fmt.Errorf(
			"ARGUMENT_TYPE: %s's function must be a literal name, not a column", call)
	}
	return args[0].asString(), args[1:], nil
}

func init() {
	// array_transform applies the named function to every element.
	//
	// A null element is passed to the function like any other value, so
	// array_transform(array('a', null), 'upper') answers ['A', null] — the null
	// comes from upper's own null rule, not from being skipped.
	register("array_transform", "array", frame.KindList, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		fn, extra, err := namedFn("array_transform", args)
		if err != nil {
			return frame.Value{}, err
		}
		if o.Kind != frame.KindList {
			return frame.Value{}, fmt.Errorf(
				"ARGUMENT_TYPE: array_transform needs an array, not %v", o.Kind)
		}
		out := make([]frame.Value, 0, o.ListLen())
		for i := 0; i < o.ListLen(); i++ {
			v, err := callNamed(fn, o.ListAt(i), extra)
			if err != nil {
				return frame.Value{}, err
			}
			out = append(out, v)
		}
		// The element type is the applied function's result type, which is
		// known even when every result came back null or the array was empty.
		elem := frame.Field{Kind: frame.KindString}
		if e, ok := registry[fn]; ok {
			elem = frame.Field{Kind: e.kind}
		}
		return listValueTyped(out, &elem), nil
	})

	// array_filter keeps the elements the named predicate answers true for.
	//
	// Only true keeps an element: a predicate answering null drops it, which is
	// Spark's behaviour and the reason filter(array(1,null,3), x -> x > 1)
	// answers [3] rather than [null, 3] or an error.
	register("array_filter", "array", frame.KindList, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		fn, extra, err := namedFn("array_filter", args)
		if err != nil {
			return frame.Value{}, err
		}
		if o.Kind != frame.KindList {
			return frame.Value{}, fmt.Errorf(
				"ARGUMENT_TYPE: array_filter needs an array, not %v", o.Kind)
		}
		kept := make([]frame.Value, 0, o.ListLen())
		for i := 0; i < o.ListLen(); i++ {
			el := o.ListAt(i)
			r, err := callNamed(fn, el, extra)
			if err != nil {
				return frame.Value{}, err
			}
			if r.Null {
				continue
			}
			if r.Kind != frame.KindBool {
				return frame.Value{}, fmt.Errorf(
					"PREDICATE_TYPE: array_filter's %q must answer a boolean, not %v", fn, r.Kind)
			}
			if r.B {
				kept = append(kept, el)
			}
		}
		// Filtering does not change the element type, so it comes from the
		// input rather than from what survived.
		elem := frame.Field{Kind: frame.KindString}
		if o.ListLen() > 0 {
			elem = frame.Field{Kind: o.ListAt(0).Kind}
		}
		return listValueTyped(kept, &elem), nil
	})

	// array_aggregate folds the array through the named function, which is
	// called as fn(accumulator, element) — the accumulator owns the call, the
	// element is its first argument, matching Spark's (acc, x) merge lambda.
	//
	// An empty array answers the start value. A null element propagates through
	// the accumulator, so a single null makes the whole fold null, exactly as
	// Spark's aggregate(array(1,null,3), 0, (acc,x) -> acc+x) answers NULL.
	register("array_aggregate", "array", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		fn, rest, err := namedFn("array_aggregate", args)
		if err != nil {
			return frame.Value{}, err
		}
		if len(rest) < 1 {
			return frame.Value{}, errNeeds("array_aggregate", "a start value")
		}
		if o.Kind != frame.KindList {
			return frame.Value{}, fmt.Errorf(
				"ARGUMENT_TYPE: array_aggregate needs an array, not %v", o.Kind)
		}
		acc := rest[0].asValue()
		extra := rest[1:]
		for i := 0; i < o.ListLen(); i++ {
			call := append([]resolved{{val: o.ListAt(i)}}, extra...)
			acc, err = callNamed(fn, acc, call)
			if err != nil {
				return frame.Value{}, err
			}
		}
		return acc, nil
	})
}

// The quantifiers, zip_with and the map forms: exists, forall, zip_with,
// map_filter, transform_keys, transform_values. They take a function *name*
// where Spark takes a lambda, exactly as array_transform, array_filter and
// array_aggregate do (see the top of this file for why), and the named function
// receives what the lambda's parameters would be:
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
