package transforms

// Building and comparing nested values for the functions that construct or
// mutate them.
//
// A frame.Value for a list, struct or map is a view over a column, and a
// column has to be built from a declared Field. These helpers derive that
// Field from the values themselves, so a function that returns a struct of a
// decimal, a list of lists or a map of structs describes what it holds
// instead of guessing "string". They are the shared floor under struct,
// named_struct, map, arrays_zip, array_insert and the higher-order family.

import (
	"fmt"
	"math"
	"strings"

	"github.com/xogtatech/artio-etl/internal/decimal"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// fieldOfValue is the declared field a column holding v would need. A null
// carries only its kind, so it falls back to the least surprising shape for it.
func fieldOfValue(name string, v frame.Value) frame.Field {
	switch v.Kind {
	case frame.KindDecimal:
		scale := v.Scale
		prec := int32(decimal.MaxPrecision)
		if v.Prec >= scale && v.Prec > 0 {
			prec = v.Prec
		}
		if scale > prec {
			scale = prec
		}
		return frame.DecimalField(name, prec, scale)
	case frame.KindList:
		f := frame.Field{Name: name, Kind: frame.KindList, Elem: &frame.Field{Kind: frame.KindString}}
		if !v.Null {
			elems := make([]frame.Value, v.ListLen())
			for i := range elems {
				elems[i] = v.ListAt(i)
			}
			f.Elem = elemFieldOf(elems)
		}
		return f
	case frame.KindMap:
		kf, vf := frame.Field{Name: "key", Kind: frame.KindString}, frame.Field{Name: "value", Kind: frame.KindString}
		if !v.Null {
			kf, vf = mapFields(mapEntries(v))
		}
		return frame.Field{Name: name, Kind: frame.KindMap,
			Elem: &frame.Field{Kind: frame.KindStruct, Child: []frame.Field{kf, vf}}}
	case frame.KindStruct:
		if v.Null {
			return frame.Field{Name: name, Kind: frame.KindString}
		}
		names := v.StructNames()
		child := make([]frame.Field, len(names))
		for i, n := range names {
			child[i] = fieldOfValue(n, v.StructAt(i))
		}
		if len(child) == 0 {
			return frame.Field{Name: name, Kind: frame.KindString}
		}
		return frame.Field{Name: name, Kind: frame.KindStruct, Child: child}
	}
	return frame.Field{Name: name, Kind: v.Kind}
}

// kv is one map entry.
type kv struct{ k, v frame.Value }

func mapEntries(m frame.Value) []kv {
	out := make([]kv, m.MapLen())
	for i := range out {
		out[i] = kv{m.MapKey(i), m.MapValue(i)}
	}
	return out
}

// mapFields derives the key and value fields from the first entry that tells
// them: the first non-null of each.
func mapFields(entries []kv) (frame.Field, frame.Field) {
	kf := frame.Field{Name: "key", Kind: frame.KindString}
	vf := frame.Field{Name: "value", Kind: frame.KindString}
	var keys, vals []frame.Value
	for _, e := range entries {
		keys, vals = append(keys, e.k), append(vals, e.v)
	}
	if len(keys) > 0 {
		kf = *elemFieldOf(keys)
		vf = *elemFieldOf(vals)
	}
	kf.Name, vf.Name = "key", "value"
	return kf, vf
}

// elemFieldOf infers the declared element field from the first non-null
// element, falling back to string.
func elemFieldOf(elems []frame.Value) *frame.Field {
	for _, e := range elems {
		if !e.Null {
			f := fieldOfValue("", e)
			return &f
		}
	}
	for _, e := range elems {
		// All null: the kind a typed null carries is still better than none,
		// unless it is a container whose shape a null cannot describe.
		switch e.Kind {
		case frame.KindList, frame.KindMap:
			f := fieldOfValue("", e)
			return &f
		case frame.KindStruct, frame.KindDecimal:
		default:
			return &frame.Field{Kind: e.Kind}
		}
	}
	return &frame.Field{Kind: frame.KindString}
}

// listValue wraps already-materialised elements as a list value for the
// caller's row. The elements are copied into a fresh child column so the
// value owns its contents.
func listValue(vals []frame.Value) frame.Value {
	return listValueTyped(vals, elemFieldOf(vals))
}

func listValueTyped(vals []frame.Value, elem *frame.Field) frame.Value {
	if vals == nil {
		vals = []frame.Value{}
	}
	c := frame.NewColumnFor(frame.Field{Kind: frame.KindList, Elem: elem}, len(vals))
	c.AppendList(vals)
	return c.At(0)
}

// mapValue wraps parallel key and value slices as one map value; both sides
// are declared string-typed, which is what str_to_map produces.
func mapValue(keys, vals []frame.Value) frame.Value {
	kf := frame.Field{Name: "key", Kind: frame.KindString}
	vf := frame.Field{Name: "value", Kind: frame.KindString}
	return mapValueFields(keys, vals, kf, vf)
}

// mapValueTyped declares the key and value fields from the entries.
func mapValueTyped(keys, vals []frame.Value) frame.Value {
	entries := make([]kv, len(keys))
	for i := range keys {
		entries[i] = kv{keys[i], vals[i]}
	}
	kf, vf := mapFields(entries)
	return mapValueFields(keys, vals, kf, vf)
}

func mapValueFields(keys, vals []frame.Value, kf, vf frame.Field) frame.Value {
	if keys == nil {
		keys, vals = []frame.Value{}, []frame.Value{}
	}
	elem := frame.Field{Kind: frame.KindStruct, Child: []frame.Field{kf, vf}}
	c := frame.NewColumnFor(frame.Field{Kind: frame.KindMap, Elem: &elem}, len(keys))
	c.AppendMap(keys, vals)
	return c.At(0)
}

// structValueFields builds one struct cell from declared fields.
func structValueFields(fields []frame.Field, vals []frame.Value) (frame.Value, error) {
	if len(fields) == 0 {
		return frame.Value{}, fmt.Errorf("DATATYPE_MISMATCH: a struct needs at least one field in this engine")
	}
	c := frame.NewColumnFor(frame.Field{Kind: frame.KindStruct, Child: fields}, 1)
	if err := c.AppendStruct(vals); err != nil {
		return frame.Value{}, err
	}
	return c.At(0), nil
}

// structValueOf builds one struct cell, declaring each field from its value.
func structValueOf(names []string, vals []frame.Value) (frame.Value, error) {
	fields := make([]frame.Field, len(vals))
	for i, v := range vals {
		fields[i] = fieldOfValue(names[i], v)
	}
	return structValueFields(fields, vals)
}

// ListOf, MapOf and StructOf are the exported constructors the conformance
// harness uses to hand a function the nested operand a case describes.
func ListOf(vals []frame.Value) frame.Value { return listValue(vals) }

func MapOf(keys, vals []frame.Value) frame.Value { return mapValueTyped(keys, vals) }

func StructOf(names []string, vals []frame.Value) (frame.Value, error) {
	return structValueOf(names, vals)
}

// NullOfType is a typed null for a SQL type name as a case spells it
// ("array<int>", "map<string,int>", "struct<a:int>", "int", "string"...).
func NullOfType(name string) frame.Value {
	n := strings.ToLower(strings.TrimSpace(name))
	switch {
	case strings.HasPrefix(n, "array"):
		return frame.NullOf(frame.KindList)
	case strings.HasPrefix(n, "map"):
		return frame.NullOf(frame.KindMap)
	case strings.HasPrefix(n, "struct"):
		return frame.NullOf(frame.KindStruct)
	}
	if k, ok := CastTargetKind(n); ok {
		return frame.NullOf(k)
	}
	return frame.NullOf(frame.KindString)
}

// ---- type compatibility ------------------------------------------------------

// vtype is the structural type of a value as far as the value can tell:
// unknown stands for a null or an empty container, which is compatible with
// anything because nothing about it contradicts anything.
type vtype struct {
	unknown bool
	kind    frame.Kind
	scale   int32
	kids    []*vtype // list: element; map: key, value; struct: fields
	names   []string
}

func typeOfValue(v frame.Value) *vtype {
	if v.Null {
		// A typed null of a scalar kind still says what it is; the harness's
		// untyped NULL arrives as a string null, which is read as "unknown".
		if v.Kind == frame.KindString || v.Kind == frame.KindList || v.Kind == frame.KindMap || v.Kind == frame.KindStruct {
			return &vtype{unknown: true}
		}
		return &vtype{kind: v.Kind}
	}
	t := &vtype{kind: v.Kind, scale: v.Scale}
	switch v.Kind {
	case frame.KindList:
		el := &vtype{unknown: true}
		for i := 0; i < v.ListLen(); i++ {
			if e := v.ListAt(i); !e.Null {
				el = typeOfValue(e)
				break
			}
		}
		t.kids = []*vtype{el}
	case frame.KindMap:
		k, val := &vtype{unknown: true}, &vtype{unknown: true}
		for i := 0; i < v.MapLen(); i++ {
			if !v.MapKey(i).Null {
				k = typeOfValue(v.MapKey(i))
				break
			}
		}
		for i := 0; i < v.MapLen(); i++ {
			if !v.MapValue(i).Null {
				val = typeOfValue(v.MapValue(i))
				break
			}
		}
		t.kids = []*vtype{k, val}
	case frame.KindStruct:
		t.names = v.StructNames()
		for i := range t.names {
			t.kids = append(t.kids, typeOfValue(v.StructAt(i)))
		}
	}
	return t
}

// typesMatch reports whether two values can share one array or map in Spark
// without a coercion this engine does not model. numeric lets an integer and a
// double meet (Spark widens them to double); a decimal meets only a decimal.
func typesMatch(a, b *vtype, numeric bool) bool {
	if a.unknown || b.unknown {
		return true
	}
	if a.kind != b.kind {
		if numeric {
			if (a.kind == frame.KindInt && b.kind == frame.KindFloat) || (a.kind == frame.KindFloat && b.kind == frame.KindInt) {
				return true
			}
			if (a.kind == frame.KindDate && b.kind == frame.KindTimestamp) || (a.kind == frame.KindTimestamp && b.kind == frame.KindDate) {
				return true
			}
		}
		return false
	}
	if a.kind == frame.KindDecimal && a.scale != b.scale {
		return false // Spark does not widen two decimals of different type for these functions
	}
	if len(a.kids) != len(b.kids) {
		return false
	}
	if a.kind == frame.KindStruct {
		for i := range a.names {
			if a.names[i] != b.names[i] {
				return false
			}
		}
	}
	for i := range a.kids {
		if !typesMatch(a.kids[i], b.kids[i], false) {
			return false
		}
	}
	return true
}

func kindWord(v frame.Value) string {
	switch v.Kind {
	case frame.KindInt:
		return "BIGINT"
	case frame.KindFloat:
		return "DOUBLE"
	case frame.KindDecimal:
		return "DECIMAL"
	case frame.KindBool:
		return "BOOLEAN"
	case frame.KindDate:
		return "DATE"
	case frame.KindTimestamp:
		return "TIMESTAMP"
	case frame.KindList:
		return "ARRAY"
	case frame.KindMap:
		return "MAP"
	case frame.KindStruct:
		return "STRUCT"
	}
	return "STRING"
}

// widenNumeric brings a run of elements to one type the way Spark's array
// functions do: an integer beside a double becomes a double, a date beside a
// timestamp becomes a timestamp. Everything else is left alone; callers have
// already refused kinds that do not match.
func widenNumeric(vals []frame.Value) []frame.Value {
	var hasInt, hasFloat, hasDate, hasTs bool
	for _, v := range vals {
		if v.Null {
			continue
		}
		switch v.Kind {
		case frame.KindInt:
			hasInt = true
		case frame.KindFloat:
			hasFloat = true
		case frame.KindDate:
			hasDate = true
		case frame.KindTimestamp:
			hasTs = true
		}
	}
	if !(hasInt && hasFloat) && !(hasDate && hasTs) {
		return vals
	}
	out := make([]frame.Value, len(vals))
	for i, v := range vals {
		out[i] = v
		if v.Null {
			continue
		}
		switch {
		case hasInt && hasFloat && v.Kind == frame.KindInt:
			out[i] = frame.Float(float64(v.I))
		case hasDate && hasTs && v.Kind == frame.KindDate:
			out[i] = frame.Time(v.T)
		}
	}
	return out
}

// widenMapSide is widenNumeric plus the integer-beside-decimal case that
// map() coerces: integers become decimals at the widest scale present.
func widenMapSide(vals []frame.Value) ([]frame.Value, error) {
	vals = widenNumeric(vals)
	var hasInt, hasDec, hasFloat bool
	var scale int32
	for _, v := range vals {
		if v.Null {
			continue
		}
		switch v.Kind {
		case frame.KindInt:
			hasInt = true
		case frame.KindFloat:
			hasFloat = true
		case frame.KindDecimal:
			hasDec = true
			if v.Scale > scale {
				scale = v.Scale
			}
		}
	}
	if !hasDec {
		return vals, nil
	}
	out := make([]frame.Value, len(vals))
	for i, v := range vals {
		out[i] = v
		if v.Null {
			continue
		}
		switch {
		case hasFloat && v.Kind == frame.KindDecimal:
			f, _ := v.AsApproximate()
			out[i] = frame.Float(f)
		case v.Kind == frame.KindInt && hasInt && !hasFloat:
			u, err := decimal.RescaleWide(decimal.I128(v.I), 0, scale)
			if err != nil {
				return nil, fmt.Errorf("ARITHMETIC_OVERFLOW: %d does not fit decimal scale %d", v.I, scale)
			}
			out[i] = frame.DecimalOf(u, scale, 0)
		case v.Kind == frame.KindDecimal && v.Scale != scale && !hasFloat:
			u, err := decimal.RescaleWide(v.Unscaled(), v.Scale, scale)
			if err != nil {
				return nil, fmt.Errorf("ARITHMETIC_OVERFLOW: decimal rescale overflow")
			}
			out[i] = frame.DecimalOf(u, scale, 0)
		}
	}
	return out, nil
}

// keyEqual is map-key and element equality for two values already checked to
// have matching types: nulls equal nulls, numbers compare by value.
func keyEqual(a, b frame.Value) bool {
	if a.Null || b.Null {
		return a.Null && b.Null
	}
	if a.Kind == frame.KindFloat && b.Kind == frame.KindFloat && math.IsNaN(a.F) && math.IsNaN(b.F) {
		return true // Spark treats NaN as equal to NaN in a set or a key
	}
	if a.Kind == frame.KindList || a.Kind == frame.KindMap || a.Kind == frame.KindStruct {
		return a.String() == b.String()
	}
	num := func(k frame.Kind) bool { return k == frame.KindInt || k == frame.KindFloat || k == frame.KindDecimal }
	if num(a.Kind) && num(b.Kind) && (a.Kind == frame.KindDecimal || b.Kind == frame.KindDecimal) {
		if a.Kind == frame.KindFloat || b.Kind == frame.KindFloat {
			fa, _ := a.AsApproximate()
			fb, _ := b.AsApproximate()
			if a.Kind == frame.KindInt {
				fa = float64(a.I)
			}
			if b.Kind == frame.KindInt {
				fb = float64(b.I)
			}
			return fa == fb
		}
		ra, _ := ratOf(a)
		rb, _ := ratOf(b)
		return ra != nil && rb != nil && ra.Cmp(rb) == 0
	}
	return compareValues(a, b) == 0
}
