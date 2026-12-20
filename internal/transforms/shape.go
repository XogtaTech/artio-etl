package transforms

import (
	"fmt"
	"strings"

	"github.com/xogtatech/artio-etl/internal/decimal"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// FieldFor is the declared output field of a call: its kind, and for a decimal
// its precision and scale, for a list its element, for a struct its children.
//
// KindFor answers only the kind, which is not enough to build a column: a
// decimal cast needs the target's precision (the input column's is a different
// number, or zero for a double), a list needs its element, a struct its fields.
// Taking those from the input column worked for the functions that return the
// shape they were given and failed, with a panic in the planner, for every
// other. Here the shape comes from the function and its arguments.
//
// schema resolves the type of a column named by a column argument; it may be
// nil, in which case such an argument is treated as the owner's type.
func FieldFor(fn string, in frame.Field, args []Arg, schema func(string) (frame.Field, bool)) (frame.Field, error) {
	return FieldForOwner(fn, in.Name, in, args, schema)
}

// FieldForOwner is FieldFor for a caller that knows the name of the column the
// call is declared on (Call.OwnerName), which struct and arrays_zip name their
// first field after. FieldFor uses the input field's own name, which is the
// column's alias when it has one.
func FieldForOwner(fn, ownerName string, in frame.Field, args []Arg, schema func(string) (frame.Field, bool)) (frame.Field, error) {
	kind, ok := KindFor(fn, in.Kind, args...)
	if !ok {
		if _, ok := Refused(fn); ok {
			return frame.Field{}, notFound(fn)
		}
		return frame.Field{}, fmt.Errorf("TRANSFORM_NOT_FOUND: %q", fn)
	}
	out := frame.Field{Kind: kind}
	argField := func(a Arg) (frame.Field, bool) {
		if a.Kind == ArgColumn {
			if schema != nil {
				if f, ok := schema(fmt.Sprint(a.Value)); ok {
					return f, true
				}
			}
			return in, true
		}
		return literalField(a.Value)
	}
	// common is the Spark common type of the owner and the listed arguments.
	common := func(withOwner bool, idx ...int) frame.Field {
		var acc *frame.Field
		if withOwner {
			f := in
			acc = &f
		}
		for _, i := range idx {
			if i >= len(args) {
				continue
			}
			f, ok := argField(args[i])
			if !ok {
				continue
			}
			if acc == nil {
				acc = &f
			} else {
				c := commonField(*acc, f)
				acc = &c
			}
		}
		if acc == nil {
			return frame.Field{Kind: frame.KindString}
		}
		return *acc
	}
	all := make([]int, len(args))
	for i := range all {
		all[i] = i
	}
	elemOf := func(f frame.Field) frame.Field {
		switch {
		case f.Kind == frame.KindList && f.Elem != nil:
			return *f.Elem
		case f.Kind == frame.KindMap && f.Elem != nil && len(f.Elem.Child) == 2:
			return f.Elem.Child[1]
		}
		return frame.Field{Kind: frame.KindString}
	}
	str := frame.Field{Kind: frame.KindString}
	listOf := func(e frame.Field) frame.Field {
		return frame.Field{Kind: frame.KindList, Elem: &e}
	}

	switch fn {
	case "cast", "try_cast":
		if len(args) > 0 && args[0].Kind == ArgLiteral {
			if name, ok := args[0].Value.(string); ok {
				t, err := castTargetOf(name)
				if err == nil && t.kind == frame.KindDecimal {
					return frame.DecimalField("", t.prec, t.scale), nil
				}
				if err != nil && decimalTypeRE.MatchString(strings.ToLower(strings.TrimSpace(name))) {
					return frame.Field{}, err
				}
			}
		}
	case "decimal":
		// Checked as int, before any narrowing: int32() first turned
		// decimal(x, 4294967306, 2) into decimal(10,2).
		p, s := 10, 0
		if len(args) == 2 {
			if pv, ok := litInt(args[0]); ok {
				p = pv
			}
			if sv, ok := litInt(args[1]); ok {
				s = sv
			}
		}
		if p < 1 || p > decimal.MaxPrecision || s < 0 || s > p {
			return frame.Field{}, fmt.Errorf("INVALID_TYPE: decimal(%d,%d) is not a type: precision must be between 1 and %d and scale between 0 and the precision", p, s, decimal.MaxPrecision)
		}
		return frame.DecimalField("", int32(p), int32(s)), nil // #nosec G115 -- p is in [1, 38] and s in [0, p], checked on the line above
	case "to_number", "try_to_number":
		if len(args) == 1 && args[0].Kind == ArgLiteral {
			if nf, err := parseNumFormat(fmt.Sprint(args[0].Value)); err == nil {
				// Clamped as int before narrowing: digit counts of the format string.
				p := min(max(nf.nInt+nf.nFrac, 1), decimal.MaxPrecision)
				sc := min(nf.nFrac, p)
				return frame.DecimalField("", int32(p), int32(sc)), nil // #nosec G115 -- p is clamped to [1, 38] and sc to [0, p] on the lines above
			}
		}
		return frame.DecimalField("", decimal.MaxPrecision, 0), nil
	case "coalesce", "nvl", "ifnull", "greatest", "least":
		return common(true, all...), nil
	case "nullif":
		return in, nil
	case "nvl2":
		return common(false, 0, 1), nil
	case "if":
		return common(false, 0, 1), nil
	case "element_at", "try_element_at", "get", "array_max", "array_min":
		return elemOf(in), nil
	case "split", "json_object_keys":
		return listOf(str), nil
	case "map_keys":
		if in.Kind == frame.KindMap && in.Elem != nil && len(in.Elem.Child) == 2 {
			return listOf(in.Elem.Child[0]), nil
		}
		return listOf(str), nil
	case "map_values":
		return listOf(elemOf(in)), nil
	case "array":
		return listOf(common(true, all...)), nil
	case "array_repeat":
		return listOf(in), nil
	case "sequence":
		return listOf(frame.Field{Kind: frame.KindInt}), nil
	case "regexp_extract_all":
		return listOf(str), nil
	case "sentences":
		return listOf(listOf(str)), nil
	case "reverse":
		if in.Kind == frame.KindList || in.Kind == frame.KindString {
			return in, nil
		}
		return str, nil
	case "nullifzero", "zeroifnull":
		// Numbers only in Spark; any other operand comes back as it is.
		if !isNumeric(in.Kind) {
			return in, nil
		}
	case "floor", "ceil", "ceiling":
		// With a scale argument a double stays a double (floor(2.567, 2) is
		// 2.56); without one, it answers a bigint as Java's (long) cast does.
		if len(args) >= 1 && in.Kind == frame.KindFloat {
			return frame.Field{Kind: frame.KindFloat}, nil
		}
		if in.Kind == frame.KindDecimal {
			return roundedDecimalField(in, args)
		}
	case "round", "bround":
		if in.Kind == frame.KindDecimal {
			return roundedDecimalField(in, args)
		}
	case "try_divide":
		// Two exact operands with a decimal among them divide as a decimal,
		// at Spark's result type; anything else is a double, as before.
		if len(args) == 1 && (in.Kind == frame.KindDecimal || in.Kind == frame.KindInt) {
			if f, ok := argField(args[0]); ok && (f.Kind == frame.KindDecimal || f.Kind == frame.KindInt) &&
				(f.Kind == frame.KindDecimal || in.Kind == frame.KindDecimal) {
				return decimalArithField(fn, in, f, args[0]), nil
			}
		}
	case "mod", "try_mod", "pmod", "try_add", "try_subtract", "try_multiply":
		// Arithmetic answers the common type of its operands: an integer
		// modulo a double is a double.
		if len(args) > 0 && isNumeric(in.Kind) {
			c, numeric := in, true
			for _, a := range args {
				f, ok := argField(a)
				if !ok {
					continue
				}
				if f.Kind == frame.KindString && a.Kind == ArgLiteral {
					// A numeric string operand is cast to double.
					if _, isNum := parseSparkDouble(fmt.Sprint(a.Value)); isNum {
						f = frame.Field{Kind: frame.KindFloat}
					}
				}
				if !isNumeric(f.Kind) {
					numeric = false
					break
				}
				c = commonField(c, f)
			}
			if numeric {
				if c.Kind == frame.KindDecimal && len(args) == 1 {
					if f, ok := argField(args[0]); ok {
						return decimalArithField(fn, in, f, args[0]), nil
					}
				}
				return c, nil
			}
		}
	case "decode":
		if len(args) >= 2 {
			// decode(expr, search, result, ..., default): the type of the
			// results and the default.
			var idx []int
			for i := 1; i < len(args); i += 2 {
				idx = append(idx, i)
			}
			if len(args)%2 == 1 {
				idx = append(idx, len(args)-1)
			}
			return common(false, idx...), nil
		}
	case "flatten":
		if in.Kind == frame.KindList && in.Elem != nil && in.Elem.Kind == frame.KindList {
			return *in.Elem, nil
		}
		return listOf(str), nil
	case "str_to_map":
		return mapOf(str, str), nil
	case "struct":
		// A hand-declared struct type on the column is the author's word for
		// the output and wins, as it did before the fields were derived.
		if in.Kind == frame.KindStruct && len(in.Child) > 0 {
			return frame.Field{Kind: frame.KindStruct, Child: in.Child}, nil
		}
		// A field is named after its column for a bare column operand and
		// colN by position otherwise.
		child := make([]frame.Field, 0, 1+len(args))
		of := in
		of.Name = ownerName
		if of.Name == "" {
			of.Name = "col1"
		}
		child = append(child, of)
		for i, a := range args {
			f, ok := argField(a)
			if !ok {
				f = frame.Field{Kind: frame.KindString}
			}
			f.Name = fmt.Sprintf("col%d", i+2)
			if a.Kind == ArgColumn {
				f.Name = fmt.Sprint(a.Value)
			}
			child = append(child, f)
		}
		return frame.Field{Kind: frame.KindStruct, Child: child}, nil
	case "named_struct":
		// declared on the first value: its name is the first argument, then
		// (name, value) pairs.
		if len(args)%2 != 1 {
			return frame.Field{}, fmt.Errorf("ARGUMENT_COUNT: named_struct requires 2n (n > 0) parameters")
		}
		n := (len(args) + 1) / 2
		child := make([]frame.Field, n)
		for i := 0; i < n; i++ {
			nameArg, f := args[0], in
			if i > 0 {
				nameArg = args[2*i-1]
				var ok bool
				if f, ok = argField(args[2*i]); !ok {
					f = frame.Field{Kind: frame.KindString}
				}
			}
			name, isStr := nameArg.Value.(string)
			if nameArg.Kind != ArgLiteral || !isStr {
				return frame.Field{}, fmt.Errorf("CREATE_NAMED_STRUCT_WITHOUT_FOLDABLE_STRING: only foldable STRING expressions are allowed at odd positions")
			}
			f.Name = name
			child[i] = f
		}
		return frame.Field{Kind: frame.KindStruct, Child: child}, nil
	case "arrays_zip":
		child := make([]frame.Field, 0, 1+len(args))
		add := func(f frame.Field, name string, i int) {
			e := str
			if f.Kind == frame.KindList && f.Elem != nil {
				e = *f.Elem
			}
			if name == "" {
				name = fmt.Sprint(i)
			}
			e.Name = name
			child = append(child, e)
		}
		add(in, ownerName, 0)
		for i, a := range args {
			f, _ := argField(a)
			name := ""
			if a.Kind == ArgColumn {
				name = fmt.Sprint(a.Value)
			}
			add(f, name, i+1)
		}
		return listOf(frame.Field{Kind: frame.KindStruct, Child: child}), nil
	case "json_tuple":
		child := make([]frame.Field, len(args))
		for i := range child {
			child[i] = frame.Field{Name: fmt.Sprintf("c%d", i), Kind: frame.KindString}
		}
		if len(child) == 0 {
			return frame.Field{}, fmt.Errorf("ARGUMENT_COUNT: json_tuple needs at least one field name")
		}
		return frame.Field{Kind: frame.KindStruct, Child: child}, nil
	}

	switch kind {
	case frame.KindList:
		if in.Kind == frame.KindList && in.Elem != nil {
			out.Elem = in.Elem
		} else {
			out.Elem = &frame.Field{Kind: frame.KindString}
		}
	case frame.KindMap:
		if in.Kind == frame.KindMap && in.Elem != nil {
			out.Elem = in.Elem
		} else {
			return mapOf(str, str), nil
		}
	case frame.KindStruct:
		if in.Kind == frame.KindStruct && len(in.Child) > 0 {
			out.Child = in.Child
		} else {
			return frame.Field{}, fmt.Errorf("SHAPE_UNKNOWN: the fields of %s cannot be derived from its declaration", fn)
		}
	case frame.KindDecimal:
		if in.Kind == frame.KindDecimal {
			return frame.DecimalField("", in.Precision(), in.Scale()), nil
		}
		return frame.DecimalField("", decimal.MaxPrecision, 0), nil
	}
	return out, nil
}

// roundedDecimalField is the type round, bround, floor and ceil give a
// decimal(p,s) rounded to d places (0 when there is no argument): scale
// min(s, d), with one more integer digit for the carry, and scale 0 with
// enough digits for the power of ten when d is negative — Spark's RoundBase
// and RoundCeil/RoundFloor types, capped at 38.
func roundedDecimalField(in frame.Field, args []Arg) (frame.Field, error) {
	d := 0
	if len(args) > 0 {
		v, ok := litInt(args[0])
		if !ok {
			return frame.Field{}, fmt.Errorf("SHAPE_UNKNOWN: the scale of a decimal rounding must be a literal")
		}
		d = v
	}
	p, s := in.Precision(), in.Scale()
	intDigits := p - s + 1
	if d < 0 {
		return frame.DecimalField("", min(max(intDigits, int32(-d)+1), decimal.MaxPrecision), 0), nil
	}
	ns := min(s, int32(d))
	return frame.DecimalField("", min(intDigits+ns, decimal.MaxPrecision), ns), nil
}

// decimalArithField is the result type Spark gives a decimal arithmetic
// function (internal/decimal/spark.go): the same rules the values are
// computed under, so a column's declared type and its cells agree.
func decimalArithField(fn string, a, b frame.Field, arg Arg) frame.Field {
	ps := func(f frame.Field, lit any) (int32, int32) {
		if f.Kind == frame.KindDecimal {
			return f.Precision(), f.Scale()
		}
		// An integer: a literal by its value (Spark types 2 as an int), a
		// column as Spark's bigint.
		switch v := lit.(type) {
		case int64:
			return decimal.IntPrecision(v), 0
		case int:
			return decimal.IntPrecision(int64(v)), 0
		}
		return 20, 0
	}
	p1, s1 := ps(a, nil)
	var lit any
	if arg.Kind == ArgLiteral {
		lit = arg.Value
		if v, ok := arg.Value.(frame.Value); ok && v.Kind == frame.KindDecimal {
			n := v.DecimalNumber()
			b = frame.DecimalField("", n.Prec, n.Scale)
		}
	}
	p2, s2 := ps(b, lit)
	var p, s int32
	switch fn {
	case "try_add", "try_subtract":
		p, s = decimal.AddType(p1, s1, p2, s2)
	case "try_multiply":
		p, s = decimal.MulType(p1, s1, p2, s2)
	case "try_divide":
		p, s = decimal.DivType(p1, s1, p2, s2)
	default: // mod, try_mod, pmod
		p, s = decimal.RemType(p1, s1, p2, s2)
	}
	return frame.DecimalField("", p, s)
}

func mapOf(k, v frame.Field) frame.Field {
	k.Name, v.Name = "key", "value"
	return frame.Field{Kind: frame.KindMap, Elem: &frame.Field{Kind: frame.KindStruct, Child: []frame.Field{k, v}}}
}

func litInt(a Arg) (int, bool) {
	if a.Kind != ArgLiteral {
		return 0, false
	}
	switch v := a.Value.(type) {
	case int:
		return v, true
	case int64:
		return int(v), true
	case float64:
		return int(v), true
	case string:
		var n int
		if _, err := fmt.Sscanf(strings.TrimSpace(v), "%d", &n); err == nil {
			return n, true
		}
	}
	return 0, false
}

// literalField is the type a literal argument carries; false for a NULL.
func literalField(v any) (frame.Field, bool) {
	switch t := v.(type) {
	case nil:
		return frame.Field{}, false
	case bool:
		return frame.Field{Kind: frame.KindBool}, true
	case int, int32, int64:
		return frame.Field{Kind: frame.KindInt}, true
	case float32, float64:
		return frame.Field{Kind: frame.KindFloat}, true
	case frame.Value:
		if t.Null {
			return frame.Field{}, false
		}
		if t.Kind == frame.KindDecimal {
			n := t.DecimalNumber()
			return frame.DecimalField("", n.Prec, n.Scale), true
		}
		return frame.Field{Kind: t.Kind}, true
	}
	return frame.Field{Kind: frame.KindString}, true
}

func isNumeric(k frame.Kind) bool {
	return k == frame.KindInt || k == frame.KindFloat || k == frame.KindDecimal
}

// commonField is the type two operands meet at.
func commonField(a, b frame.Field) frame.Field {
	switch {
	case a.Kind == b.Kind:
		if a.Kind == frame.KindDecimal {
			s := max(a.Scale(), b.Scale())
			return frame.DecimalField("", decimal.MaxPrecision, s)
		}
		return a
	case isNumeric(a.Kind) && isNumeric(b.Kind):
		if a.Kind == frame.KindFloat || b.Kind == frame.KindFloat {
			return frame.Field{Kind: frame.KindFloat}
		}
		if a.Kind == frame.KindDecimal {
			return a
		}
		return b
	case (a.Kind == frame.KindDate || a.Kind == frame.KindTimestamp) &&
		(b.Kind == frame.KindDate || b.Kind == frame.KindTimestamp):
		return frame.Field{Kind: frame.KindTimestamp}
	}
	return frame.Field{Kind: frame.KindString}
}
