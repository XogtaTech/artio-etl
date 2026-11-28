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
		return frame.Value{}, fmt.Errorf(
			"TRANSFORM_NOT_FOUND: %q is not a curated function", fn)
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
