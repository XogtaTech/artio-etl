package transforms

// Functions over container values — the vertical slice proved with lists,
// now covering maps as well. split produces a list, size reads one,
// element_at navigates one; str_to_map produces a dictionary, map_keys and
// map_values read one. Every other list/map function follows these shapes.

import (
	"fmt"
	"strings"

	"github.com/xogtatech/etl-engine-go/internal/frame"
)

func init() {
	// split(str, delim): the plain-string form; a null answers null.
	register("split", "string", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 1 {
			return frame.Value{}, errNeeds("split", "a delimiter")
		}
		if o.Null || args[0].isNull() {
			return frame.NullOf(frame.KindList), nil
		}
		parts := strings.Split(o.String(), args[0].asString())
		vals := make([]frame.Value, len(parts))
		for i, p := range parts {
			vals[i] = frame.Str(p)
		}
		return listValue(vals), nil
	})

	// size / cardinality count a list's elements or a map's entries.
	sizeFn := func(o frame.Value, _ []resolved) (frame.Value, error) {
		if o.Null {
			return frame.NullOf(frame.KindInt), nil
		}
		if o.ContainerKind() == frame.KindMap {
			return frame.Int(int64(o.MapLen())), nil
		}
		return frame.Int(int64(o.ListLen())), nil
	}
	register("size", "array", frame.KindInt, false, sizeFn)
	register("cardinality", "array", frame.KindInt, false, sizeFn)

	// element_at(list, pos) is 1-based, negative from the end, null past the
	// edges; element_at(map, key) looks the key up.
	register("element_at", "array", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if o.ContainerKind() == frame.KindMap && len(args) >= 1 {
			v, ok := o.MapGet(args[0].asValue())
			if !ok {
				return frame.NullOf(frame.KindString), nil
			}
			return v, nil
		}
		if len(args) < 1 {
			return frame.NullOf(frame.KindString), nil
		}
		pos, ok := args[0].asInt()
		if !ok {
			return frame.NullOf(frame.KindString), nil
		}
		n := o.ListLen()
		if pos < 0 {
			pos += n + 1
		}
		if pos < 1 || pos > n {
			return frame.NullOf(frame.KindString), nil
		}
		return o.ListAt(pos - 1), nil
	})

	// str_to_map(s, pairDelim, kvDelim): every pair becomes one dictionary
	// entry; pairs without the key-value delimiter carry no entry.
	register("str_to_map", "map", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 2 {
			return frame.Value{}, errNeeds("str_to_map", "a pair delimiter and a key-value delimiter")
		}
		if o.Null {
			return frame.NullOf(frame.KindMap), nil
		}
		var keys, vals []frame.Value
		for _, pair := range strings.Split(o.String(), args[0].asString()) {
			k, v, found := strings.Cut(pair, args[1].asString())
			if !found {
				continue
			}
			keys = append(keys, frame.Str(k))
			vals = append(vals, frame.Str(v))
		}
		return mapValue(keys, vals), nil
	})

	// map_keys / map_values answer lists, composing with everything the list
	// family already does.
	mapPart := func(keys bool) func(frame.Value, []resolved) (frame.Value, error) {
		return func(o frame.Value, _ []resolved) (frame.Value, error) {
			if o.Null {
				return frame.NullOf(frame.KindList), nil
			}
			n := o.MapLen()
			out := make([]frame.Value, 0, n)
			for i := 0; i < n; i++ {
				if keys {
					out = append(out, o.MapKey(i))
				} else {
					out = append(out, o.MapValue(i))
				}
			}
			return listValueTyped(out, &frame.Field{Kind: frame.KindString}), nil
		}
	}
	register("map_keys", "map", frame.KindList, false, mapPart(true))
	register("map_values", "map", frame.KindList, false, mapPart(false))
}

func collect(o frame.Value, args []resolved, upsert func(frame.Value)) {
	upsert(o)
	for _, a := range args {
		if !a.isNull() {
			upsert(a.asValue())
		}
	}
}

func errNeeds(fn, what string) error {
	return fmt.Errorf("ARGUMENT_COUNT: %s needs %s", fn, what)
}

// listValue wraps already-materialised elements as a list value for the
// caller's row. The elements are copied into a fresh child column so the
// value owns its contents.
func listValue(vals []frame.Value) frame.Value {
	elem := frame.Field{Kind: frame.KindString}
	if len(vals) > 0 && !vals[0].Null {
		elem = frame.Field{Kind: vals[0].Kind}
	}
	return listValueTyped(vals, &elem)
}

func listValueTyped(vals []frame.Value, elem *frame.Field) frame.Value {
	c := frame.NewColumnFor(frame.Field{Kind: frame.KindList, Elem: elem}, len(vals))
	c.AppendList(vals)
	return c.At(0)
}

// mapValue wraps parallel key and value slices as one map value; both sides
// are declared string-typed, which is what str_to_map produces.
func mapValue(keys, vals []frame.Value) frame.Value {
	elem := frame.Field{Kind: frame.KindStruct, Child: []frame.Field{
		{Name: "key", Kind: frame.KindString},
		{Name: "value", Kind: frame.KindString},
	}}
	c := frame.NewColumnFor(frame.Field{Kind: frame.KindMap, Elem: &elem}, len(keys))
	c.AppendMap(keys, vals)
	return c.At(0)
}

// ---- the last of the tier-five stragglers ----------------------------------

func init() {
	// get(array, pos) is Spark's zero-based element_at for arrays.
	register("get", "array", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 1 {
			return frame.NullOf(frame.KindString), nil
		}
		pos, ok := args[0].asInt()
		if !ok {
			return frame.NullOf(frame.KindString), nil
		}
		n := o.ListLen()
		if pos < 0 || pos >= n {
			return frame.NullOf(frame.KindString), nil
		}
		return o.ListAt(pos), nil
	})

	// map_from_entries(list<struct<key,value>>): the decode direction of the
	// dictionary — entries land in one map cell.
	register("map_from_entries", "map", frame.KindList, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		elems, ok := listElems(o)
		if !ok || o.Null {
			return frame.NullOf(frame.KindMap), nil
		}
		var keys, vals []frame.Value
		for _, e := range elems {
			k, kok := e.StructGet("key")
			v, vok := e.StructGet("value")
			if !kok || !vok {
				continue // entries without key/value shapes carry nothing
			}
			keys = append(keys, k)
			vals = append(vals, v)
		}
		return mapValue(keys, vals), nil
	})

	// map_concat(m1, m2): later arguments win on duplicate keys — each key
	// keeps exactly one entry, the last one written.
	register("map_concat", "map", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 1 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: map_concat needs a second map")
		}
		var keys, vals []frame.Value
		upsert := func(m frame.Value) {
			for i := 0; i < m.MapLen(); i++ {
				k, v := m.MapKey(i), m.MapValue(i)
				replaced := false
				for j, existing := range keys {
					if compareValues(existing, k) == 0 {
						vals[j] = v
						replaced = true
						break
					}
				}
				if !replaced {
					keys = append(keys, k)
					vals = append(vals, v)
				}
			}
		}
		collect(o, args, upsert)
		return mapValue(keys, vals), nil
	})
}
