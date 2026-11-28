package transforms

// Constructors and mutators for the nested kinds: struct, named_struct, map,
// map_from_arrays, arrays_zip, array_append, array_prepend, array_insert,
// array_compact, array_size, arrays_overlap, try_element_at,
// map_contains_key, map_entries.
//
// Conventions, as for the array family in collections.go:
//
//   - The owning column is the implicit first argument. For a constructor that
//     is the first value (struct, array, map's first key); named_struct takes
//     its first *value* as the owner and the first name as the first declared
//     argument, since a name is a literal and a literal cannot own a call:
//     named_struct(n1, v1, n2, v2) is declared on v1 with arguments
//     [n1, n2, v2].
//   - A null container answers null (Spark's rule for every function here).
//   - A value of the wrong shape is a typed DATATYPE_MISMATCH, as Spark's
//     analyser would raise it, not a null and not a guess.
//   - Spark's ANSI errors keep their names: DUPLICATED_MAP_KEY, NULL_MAP_KEY,
//     INVALID_INDEX_OF_ZERO, COLLECTION_SIZE_LIMIT_EXCEEDED.

import (
	"fmt"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// maxArrayLength is Spark's ByteArrayMethods.MAX_ROUNDED_ARRAY_LENGTH.
const maxArrayLength = 2147483632

func mismatch(fn, why string) error {
	return fmt.Errorf("DATATYPE_MISMATCH: cannot resolve %s: %s", fn, why)
}

// wantList is the shared "first parameter requires ARRAY" check.
func wantList(fn string, v frame.Value, pos string) error {
	if v.Kind == frame.KindList {
		return nil
	}
	return mismatch(fn, fmt.Sprintf("UNEXPECTED_INPUT_TYPE: the %s parameter requires the ARRAY type, however the value has the type %s",
		pos, kindWord(v)))
}

func wantMap(fn string, v frame.Value) error {
	if v.Kind == frame.KindMap {
		return nil
	}
	return mismatch(fn, fmt.Sprintf("UNEXPECTED_INPUT_TYPE: the first parameter requires the MAP type, however the value has the type %s",
		kindWord(v)))
}

// wantInt32 checks an index argument: Spark's INT. A value outside the 32-bit
// range is necessarily a BIGINT there, which is refused the same way.
func wantInt32(fn string, v frame.Value, pos string) (int64, error) {
	if v.Kind != frame.KindInt || v.I < -2147483648 || v.I > 2147483647 {
		return 0, mismatch(fn, fmt.Sprintf("UNEXPECTED_INPUT_TYPE: the %s parameter requires the INT type, however the value has the type %s",
			pos, kindWordWide(v)))
	}
	return v.I, nil
}

func kindWordWide(v frame.Value) string {
	if v.Kind == frame.KindInt && (v.I < -2147483648 || v.I > 2147483647) {
		return "BIGINT"
	}
	if v.Kind == frame.KindInt {
		return "INT"
	}
	return kindWord(v)
}

func init() {
	// struct(v1, v2, ...): a field is named after the column it was read from
	// when the operand is a bare column reference (an argument of type column,
	// or the owner when the call carries OwnerName), and col1, col2, ... by
	// position otherwise, exactly as Spark names them.
	registerNamed("struct", "struct", frame.KindStruct, true, func(o frame.Value, args []resolved, colNames []string) (frame.Value, error) {
		vals := []frame.Value{o}
		for _, a := range args {
			vals = append(vals, a.asValue())
		}
		names := make([]string, len(vals))
		for i := range names {
			names[i] = colNames[i]
			if names[i] == "" {
				names[i] = fmt.Sprintf("col%d", i+1)
			}
		}
		return structValueOf(names, vals)
	})

	register("named_struct", "struct", frame.KindStruct, true, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args)%2 != 1 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: named_struct requires 2n (n > 0) parameters; "+
				"declared on the first value it takes its first name, then (name, value) pairs, but got %d declared arguments", len(args))
		}
		n := (len(args) + 1) / 2
		names := make([]string, n)
		vals := make([]frame.Value, n)
		vals[0] = o
		for i := 0; i < n; i++ {
			nameArg := args[0]
			if i > 0 {
				nameArg = args[2*i-1]
				vals[i] = args[2*i].asValue()
			}
			if !nameArg.lit {
				return frame.Value{}, mismatch("named_struct",
					"CREATE_NAMED_STRUCT_WITHOUT_FOLDABLE_STRING: only foldable STRING expressions are allowed at odd positions")
			}
			if nameArg.isNull() {
				return frame.Value{}, mismatch("named_struct", "UNEXPECTED_NULL: a field name must not be null")
			}
			nv := nameArg.asValue()
			if nv.Kind != frame.KindString {
				return frame.Value{}, mismatch("named_struct",
					"CREATE_NAMED_STRUCT_WITHOUT_FOLDABLE_STRING: only foldable STRING expressions are allowed at odd positions")
			}
			names[i] = nv.S
		}
		return structValueOf(names, vals)
	})

	// map(k1, v1, k2, v2, ...): declared on the first key. Spark coerces the
	// keys to one type and the values to one type; the coercions this engine
	// models are integer to double and integer to decimal, and any other mix
	// is refused rather than guessed.
	register("map", "map", frame.KindMap, true, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args)%2 != 1 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: map requires 2n (n > 0) parameters; "+
				"declared on the first key it takes the first value, then (key, value) pairs, but got %d declared arguments", len(args))
		}
		keys := []frame.Value{o}
		var vals []frame.Value
		for i, a := range args {
			if i%2 == 0 {
				vals = append(vals, a.asValue())
			} else {
				keys = append(keys, a.asValue())
			}
		}
		return buildMap("map", keys, vals)
	})

	register("map_from_arrays", "map", frame.KindMap, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) != 1 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: map_from_arrays needs a values array")
		}
		vs := args[0].asValue()
		if err := wantList("map_from_arrays", o, "first"); err != nil {
			return frame.Value{}, err
		}
		if !vs.Null {
			if err := wantList("map_from_arrays", vs, "second"); err != nil {
				return frame.Value{}, err
			}
		}
		if vs.Null {
			return frame.NullOf(frame.KindMap), nil
		}
		keys, _ := listElems(o)
		vals, _ := listElems(vs)
		if len(keys) != len(vals) {
			return frame.Value{}, fmt.Errorf("INVALID_ARGUMENT: the key array and value array of MapData must have the same length")
		}
		return buildMap("map_from_arrays", keys, vals)
	})

	// arrays_zip(a1, a2, ...): an array of structs, one per position up to the
	// longest input, shorter inputs padded with null. A field is named after
	// its source column for a bare column reference and "0", "1", ... by
	// position otherwise.
	registerNamed("arrays_zip", "array", frame.KindList, false, func(o frame.Value, args []resolved, colNames []string) (frame.Value, error) {
		srcs := []frame.Value{o}
		for _, a := range args {
			srcs = append(srcs, a.asValue())
		}
		pos := []string{"first", "second", "third", "fourth", "fifth", "sixth", "seventh", "eighth", "ninth"}
		for i, s := range srcs {
			if s.Null {
				continue
			}
			p := fmt.Sprintf("#%d", i+1)
			if i < len(pos) {
				p = pos[i]
			}
			if err := wantList("arrays_zip", s, p); err != nil {
				return frame.Value{}, err
			}
		}
		lists := make([][]frame.Value, len(srcs))
		longest := 0
		fields := make([]frame.Field, len(srcs))
		for i, s := range srcs {
			if s.Null {
				return frame.NullOf(frame.KindList), nil
			}
			lists[i], _ = listElems(s)
			if len(lists[i]) > longest {
				longest = len(lists[i])
			}
			f := *elemFieldOf(lists[i])
			f.Name = colNames[i]
			if f.Name == "" {
				f.Name = fmt.Sprint(i)
			}
			fields[i] = f
		}
		structField := frame.Field{Kind: frame.KindStruct, Child: fields}
		out := make([]frame.Value, longest)
		for r := 0; r < longest; r++ {
			row := make([]frame.Value, len(srcs))
			for i := range srcs {
				if r < len(lists[i]) {
					row[i] = lists[i][r]
				} else {
					row[i] = frame.NullOf(fields[i].Kind)
				}
			}
			sv, err := structValueFields(fields, row)
			if err != nil {
				return frame.Value{}, err
			}
			out[r] = sv
		}
		return listValueTyped(out, &structField), nil
	})

	// array_append / array_prepend: the element must have the array's element
	// type (Spark's ARRAY_FUNCTION_DIFF_TYPES otherwise), and a null element is
	// added like any other.
	register("array_append", "array", frame.KindList, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		return arrayAdd("array_append", o, args, false)
	})
	register("array_prepend", "array", frame.KindList, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		return arrayAdd("array_prepend", o, args, true)
	})

	// array_insert(arr, pos, elem): 1-based; a negative position counts from
	// the end (-1 appends); a position past the end pads with nulls; 0 is an
	// error. Spark 3.4+ semantics, without the legacy negative-index setting.
	register("array_insert", "array", frame.KindList, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) != 2 {
			return frame.Value{}, errNeeds("array_insert", "a position and an element")
		}
		if err := wantList("array_insert", o, "first"); err != nil {
			return frame.Value{}, err
		}
		posV, elem := args[0].asValue(), args[1].asValue()
		if !posV.Null {
			if _, err := wantInt32("array_insert", posV, "second"); err != nil {
				return frame.Value{}, err
			}
		}
		if err := elemMatches("array_insert", o, elem); err != nil {
			return frame.Value{}, err
		}
		if posV.Null {
			return frame.NullOf(frame.KindList), nil
		}
		pos := posV.I
		if pos == 0 {
			return frame.Value{}, fmt.Errorf("INVALID_INDEX_OF_ZERO: the index 0 is invalid. An index shall be either < 0 or > 0 (the first element has index 1)")
		}
		elems, _ := listElems(o)
		n := int64(len(elems))
		abs := pos
		if abs < 0 {
			abs = -abs
		}
		newLen := n + 1
		if abs > newLen {
			newLen = abs
		}
		if newLen > maxArrayLength {
			return frame.Value{}, fmt.Errorf("COLLECTION_SIZE_LIMIT_EXCEEDED: can't create array with %d elements which exceeding the array size limit %d, "+
				"unsuccessful try to create arrays in the function `array_insert`", newLen, maxArrayLength)
		}
		out := make([]frame.Value, 0, newLen)
		nullEl := frame.NullOf(elemFieldOf(append(append([]frame.Value{}, elems...), elem)).Kind)
		switch {
		case pos > 0:
			idx := pos - 1 // zero-based slot for the new element
			for int64(len(out)) < idx {
				if int64(len(out)) < n {
					out = append(out, elems[len(out)])
				} else {
					out = append(out, nullEl)
				}
			}
			out = append(out, elem)
			if idx < n {
				out = append(out, elems[idx:]...)
			}
		default:
			// Counting from the end: -1 lands after the last element.
			idx := n + pos + 1
			if idx < 0 {
				// Before the start: the element leads, nulls fill the gap.
				out = append(out, elem)
				for i := int64(0); i < -idx; i++ {
					out = append(out, nullEl)
				}
				out = append(out, elems...)
			} else {
				out = append(out, elems[:idx]...)
				out = append(out, elem)
				out = append(out, elems[idx:]...)
			}
		}
		out = widenNumeric(out)
		return listValueTyped(out, elemFieldOf(out)), nil
	})

	register("array_compact", "array", frame.KindList, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		if err := wantList("array_compact", o, "first"); err != nil {
			return frame.Value{}, err
		}
		elems, _ := listElems(o)
		out := make([]frame.Value, 0, len(elems))
		for _, e := range elems {
			if !e.Null {
				out = append(out, e)
			}
		}
		return listValueTyped(out, elemFieldOf(elems)), nil
	})

	register("array_size", "array", frame.KindInt, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		if err := wantList("array_size", o, "first"); err != nil {
			return frame.Value{}, err
		}
		return frame.Int(int64(o.ListLen())), nil
	})

	// arrays_overlap: true when a non-null element is in both; otherwise null
	// when a null on one side could still have matched something on the other,
	// and false when nothing could have.
	register("arrays_overlap", "array", frame.KindBool, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) != 1 {
			return frame.Value{}, errNeeds("arrays_overlap", "a second array")
		}
		b := args[0].asValue()
		if err := wantList("arrays_overlap", o, "first"); err != nil {
			return frame.Value{}, err
		}
		if !b.Null {
			if err := wantList("arrays_overlap", b, "second"); err != nil {
				return frame.Value{}, err
			}
			if !typesMatch(typeOfValue(o).kids[0], typeOfValue(b).kids[0], true) || decimalMeets(o, b) {
				return frame.Value{}, mismatch("arrays_overlap", "BINARY_ARRAY_DIFF_TYPES: both arguments should be ARRAY with the same element type")
			}
		}
		if b.Null {
			return frame.NullOf(frame.KindBool), nil
		}
		left, _ := listElems(o)
		right, _ := listElems(b)
		var nullL, nullR bool
		for _, l := range left {
			if l.Null {
				nullL = true
				continue
			}
			for _, r := range right {
				if !r.Null && keyEqual(l, r) {
					return frame.Bool(true), nil
				}
			}
		}
		for _, r := range right {
			if r.Null {
				nullR = true
			}
		}
		if (nullL && len(right) > 0) || (nullR && len(left) > 0) {
			return frame.NullOf(frame.KindBool), nil
		}
		return frame.Bool(false), nil
	})

	// try_element_at: element_at that answers null where element_at raises for
	// an index past the end. Index 0 stays an error, as in Spark.
	// element_at is the same lookup, and under ANSI (Spark 4's default) an
	// array index past either end raises INVALID_ARRAY_INDEX_IN_ELEMENT_AT.
	// A missing map key stays null in Spark, and so here.
	register("element_at", "array", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		return elementAt("element_at", false, o, args)
	})
	register("try_element_at", "array", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		return elementAt("try_element_at", true, o, args)
	})
	register("map_contains_key", "map", frame.KindBool, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) != 1 {
			return frame.Value{}, errNeeds("map_contains_key", "a key")
		}
		k := args[0].asValue()
		if o.Kind != frame.KindMap {
			return frame.Value{}, mismatch("map_contains_key", "MAP_FUNCTION_DIFF_TYPES: the first argument should be a MAP followed by a value of the key type")
		}
		if k.Null {
			return frame.NullOf(frame.KindBool), nil
		}
		if err := keyMatches("map_contains_key", o, k, true); err != nil {
			return frame.Value{}, err
		}
		for i := 0; i < o.MapLen(); i++ {
			if keyEqual(o.MapKey(i), k) {
				return frame.Bool(true), nil
			}
		}
		return frame.Bool(false), nil
	})

	register("map_entries", "map", frame.KindList, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		if err := wantMap("map_entries", o); err != nil {
			return frame.Value{}, err
		}
		entries := mapEntries(o)
		kf, vf := mapFields(entries)
		structField := frame.Field{Kind: frame.KindStruct, Child: []frame.Field{kf, vf}}
		out := make([]frame.Value, len(entries))
		for i, e := range entries {
			sv, err := structValueFields(structField.Child, []frame.Value{e.k, e.v})
			if err != nil {
				return frame.Value{}, err
			}
			out[i] = sv
		}
		return listValueTyped(out, &structField), nil
	})
}

// decimalMeets is true when one array holds decimals and the other holds
// something that is not a decimal: Spark does not widen across that line for
// array equality functions.
func decimalMeets(a, b frame.Value) bool {
	ta, tb := typeOfValue(a), typeOfValue(b)
	if len(ta.kids) == 0 || len(tb.kids) == 0 {
		return false
	}
	ea, eb := ta.kids[0], tb.kids[0]
	if ea.unknown || eb.unknown {
		return false
	}
	return (ea.kind == frame.KindDecimal) != (eb.kind == frame.KindDecimal)
}

// elemMatches checks that elem can live in arr's element type.
func elemMatches(fn string, arr, elem frame.Value) error {
	if elem.Null {
		return nil
	}
	if !typesMatch(typeOfValue(arr).kids[0], typeOfValue(elem), true) {
		return mismatch(fn, "ARRAY_FUNCTION_DIFF_TYPES: the array should be followed by a value with the same element type")
	}
	t := typeOfValue(arr).kids[0]
	if !t.unknown && (t.kind == frame.KindDecimal) != (elem.Kind == frame.KindDecimal) {
		return mismatch(fn, "ARRAY_FUNCTION_DIFF_TYPES: the array should be followed by a value with the same element type")
	}
	return nil
}

// keyMatches checks a lookup key against a map's key type. Numbers meet
// numbers (Spark coerces the key); a string never meets a number.
func keyMatches(fn string, m, k frame.Value, coerce bool) error {
	t := typeOfValue(m).kids[0]
	if t.unknown {
		return nil
	}
	isNum := func(kd frame.Kind) bool {
		return kd == frame.KindInt || kd == frame.KindFloat || kd == frame.KindDecimal
	}
	if t.kind == k.Kind || (coerce && isNum(t.kind) && isNum(k.Kind)) {
		if t.kind == frame.KindList || t.kind == frame.KindStruct || t.kind == frame.KindMap {
			if !typesMatch(t, typeOfValue(k), false) {
				return mismatch(fn, "MAP_FUNCTION_DIFF_TYPES: the map should be followed by a value with the same key type")
			}
		}
		return nil
	}
	return mismatch(fn, "MAP_FUNCTION_DIFF_TYPES: the map should be followed by a value with the same key type")
}

func arrayAdd(fn string, o frame.Value, args []resolved, front bool) (frame.Value, error) {
	if len(args) != 1 {
		return frame.Value{}, errNeeds(fn, "an element")
	}
	if err := wantList(fn, o, "first"); err != nil {
		return frame.Value{}, err
	}
	elem := args[0].asValue()
	if err := elemMatches(fn, o, elem); err != nil {
		return frame.Value{}, err
	}
	elems, _ := listElems(o)
	var out []frame.Value
	if front {
		out = append([]frame.Value{elem}, elems...)
	} else {
		out = append(elems, elem)
	}
	out = widenNumeric(out)
	return listValueTyped(out, elemFieldOf(out)), nil
}

// buildMap checks and assembles a map from parallel keys and values: keys are
// never null (NULL_MAP_KEY), never repeat (DUPLICATED_MAP_KEY), and each side
// has one type after the coercions map() applies.
func buildMap(fn string, keys, vals []frame.Value) (frame.Value, error) {
	for _, k := range keys {
		if k.Null {
			return frame.Value{}, fmt.Errorf("NULL_MAP_KEY: cannot use null as map key")
		}
	}
	if err := sameSide(fn, "key", keys); err != nil {
		return frame.Value{}, err
	}
	if err := sameSide(fn, "value", vals); err != nil {
		return frame.Value{}, err
	}
	var err error
	if keys, err = widenMapSide(keys); err != nil {
		return frame.Value{}, err
	}
	if vals, err = widenMapSide(vals); err != nil {
		return frame.Value{}, err
	}
	for i := range keys {
		for j := 0; j < i; j++ {
			if keyEqual(keys[i], keys[j]) {
				return frame.Value{}, fmt.Errorf("DUPLICATED_MAP_KEY: duplicate map key %s was found, please check the input data", keys[i].String())
			}
		}
	}
	return mapValueTyped(keys, vals), nil
}

// sameSide refuses a map side whose members do not share a type this engine
// can bring together.
func sameSide(fn, side string, vals []frame.Value) error {
	var first *vtype
	var firstV frame.Value
	for _, v := range vals {
		if v.Null {
			continue
		}
		t := typeOfValue(v)
		if first == nil {
			first, firstV = t, v
			continue
		}
		numeric := func(kd frame.Kind) bool {
			return kd == frame.KindInt || kd == frame.KindFloat || kd == frame.KindDecimal
		}
		if numeric(first.kind) && numeric(t.kind) {
			continue
		}
		if !typesMatch(first, t, true) {
			return mismatch(fn, fmt.Sprintf("DATA_DIFF_TYPES: the %ss should share one type, but found %s and %s", side, kindWord(firstV), kindWord(v)))
		}
	}
	return nil
}

func elementAt(fn string, try bool, o frame.Value, args []resolved) (frame.Value, error) {
	if len(args) != 1 {
		return frame.Value{}, errNeeds(fn, "an index or a key")
	}
	k := args[0].asValue()
	switch o.Kind {
	case frame.KindList:
		if k.Null {
			return frame.NullOf(frame.KindString), nil
		}
		pos, err := wantInt32(fn, k, "second")
		if err != nil {
			return frame.Value{}, err
		}
		if pos == 0 {
			return frame.Value{}, fmt.Errorf("INVALID_INDEX_OF_ZERO: the index 0 is invalid. An index shall be either < 0 or > 0 (the first element has index 1)")
		}
		n := int64(o.ListLen())
		want := pos
		if pos < 0 {
			pos += n + 1
		}
		if pos < 1 || pos > n {
			if !try {
				return frame.Value{}, fmt.Errorf("INVALID_ARRAY_INDEX_IN_ELEMENT_AT: the index %d is out of bounds. The array has %d elements. "+
					"Use `try_element_at` to tolerate accessing element at invalid index and return NULL instead", want, n)
			}
			return frame.NullOf(frame.KindString), nil
		}
		return o.ListAt(int(pos - 1)), nil
	case frame.KindMap:
		if k.Null {
			return frame.NullOf(frame.KindString), nil
		}
		if err := keyMatches(fn, o, k, false); err != nil {
			return frame.Value{}, err
		}
		for i := 0; i < o.MapLen(); i++ {
			if keyEqual(o.MapKey(i), k) {
				return o.MapValue(i), nil
			}
		}
		return frame.NullOf(frame.KindString), nil
	}
	return frame.Value{}, mismatch(fn, fmt.Sprintf(
		"UNEXPECTED_INPUT_TYPE: the first parameter requires the ARRAY or MAP type, however the value has the type %s", kindWord(o)))
}
