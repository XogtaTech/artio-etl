package transforms

// Conditionals and type inspection, held to Spark's rules.

import (
	"fmt"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// sparkTypeName is typeof(): the name Spark gives the value's type.
//
// Integers are int when they fit 32 bits and bigint when they do not, which is
// how Spark types a literal; a value that came from a bigint column and holds
// a small number reads as int here, because a frame.Value has one integer
// width and cannot say. Decimals carry the precision their digits imply, which
// is what a literal's precision is.
func sparkTypeName(v frame.Value) string {
	if v.Null {
		return "void"
	}
	switch v.Kind {
	case frame.KindInt:
		if v.I >= -2147483648 && v.I <= 2147483647 {
			return "int"
		}
		return "bigint"
	case frame.KindDecimal:
		return fmt.Sprintf("decimal(%d,%d)", precisionOf(v), v.Scale)
	case frame.KindFloat:
		return "double"
	case frame.KindBool:
		return "boolean"
	case frame.KindDate:
		return "date"
	case frame.KindTimestamp:
		return "timestamp"
	case frame.KindList:
		return "array"
	case frame.KindStruct:
		return "struct"
	case frame.KindMap:
		return "map"
	}
	return "string"
}

func init() {
	// if(cond, then, else). The condition has to be a boolean: Spark refuses an
	// integer where it would be truthy in other languages. A null condition
	// takes the else branch.
	register("if", "conditional", frame.KindString, true, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 2 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: if needs a then and an else")
		}
		truthy := false
		switch {
		case o.Null:
		case o.Kind == frame.KindBool:
			truthy = o.B
		default:
			return frame.Value{}, fmt.Errorf(
				"DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE: the condition of if must be boolean, found %s", o.Kind)
		}
		pick, other := 1, 0
		if truthy {
			pick, other = 0, 1
		}
		v := args[pick].asValue()
		if args[pick].isNull() {
			// A null branch takes the type of the other one.
			return frame.NullOf(args[other].asValue().Kind), nil
		}
		return v, nil
	})

	register("typeof", "conditional", frame.KindString, true, func(o frame.Value, _ []resolved) (frame.Value, error) {
		return frame.Str(sparkTypeName(o)), nil
	})
}

func init() {
	// ---- assert_true / raise_error ------------------------------------------
	// Control-flow pair: assert_true raises when the condition is false and
	// answers null otherwise (a null condition passes, as in Spark);
	// raise_error always fails with the message it is given. Both exist so a
	// document can stop the run at a chosen row rather than let bad data
	// flow quietly downstream.
	register("assert_true", "conditional", frame.KindString, true, func(o frame.Value, _ []resolved) (frame.Value, error) {
		switch {
		case o.Null:
			return frame.NullOf(frame.KindString), nil
		case o.Kind == frame.KindBool:
			if !o.B {
				return frame.Value{}, fmt.Errorf(
					"ASSERT_FAILED: 'input condition failed'")
			}
			return frame.NullOf(frame.KindString), nil
		default:
			f, ok := o.AsFloat()
			if ok && f != 0 {
				return frame.NullOf(frame.KindString), nil
			}
			return frame.Value{}, fmt.Errorf("ASSERT_FAILED: 'input condition failed'")
		}
	})
	register("raise_error", "conditional", frame.KindString, true, func(o frame.Value, _ []resolved) (frame.Value, error) {
		return frame.Value{}, fmt.Errorf("USER_RAISED_ERROR: %s", o.String())
	})
}
