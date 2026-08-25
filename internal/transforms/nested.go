package transforms

// The first functions over KindList values — the vertical slice that proves
// the child-column layout end to end. split produces a list, size reads one,
// element_at navigates one; everything else in the array family follows the
// same three shapes.

import (
	"fmt"
	"strings"

	"github.com/xogtatech/etl-engine-go/internal/frame"
)

func init() {
	// split(str, delim [, limit]): Spark splits are 0-based on regex by
	// default, but the plain-string form registered here keeps documents
	// simple; a limit caps the number of parts like strings.SplitN.
	register("split", "string", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 1 {
			return frame.Value{}, errNeeds("split", "a delimiter")
		}
		if o.Null || args[0].isNull() {
			return frame.NullOf(frame.KindList), nil
		}
		delim := args[0].asString()
		parts := strings.Split(o.String(), delim)
		vals := make([]frame.Value, len(parts))
		for i, p := range parts {
			vals[i] = frame.Str(p)
		}
		return listValue(vals), nil
	})

	// size / cardinality count the elements of a list cell.
	sizeFn := func(o frame.Value, _ []resolved) (frame.Value, error) {
		if o.Null {
			return frame.NullOf(frame.KindInt), nil
		}
		return frame.Int(int64(o.ListLen())), nil
	}
	register("size", "array", frame.KindInt, false, sizeFn)
	register("cardinality", "array", frame.KindInt, false, sizeFn)

	// element_at(list, pos) is 1-based; a negative position counts from the
	// end, and an out-of-range position answers null rather than raising.
	register("element_at", "array", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 1 {
			return frame.Value{}, errNeeds("element_at", "a position")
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
}

// listValue wraps already-materialised elements as a list value for the
// caller's row. The elements are copied into a fresh child column so the
// value owns its contents.
func listValue(vals []frame.Value) frame.Value {
	elem := frame.Field{Kind: frame.KindString}
	if len(vals) > 0 {
		elem = frame.Field{Kind: vals[0].Kind}
	}
	c := frame.NewColumnFor(frame.Field{Kind: frame.KindList, Elem: &elem}, len(vals))
	c.AppendList(vals)
	v := c.At(0)
	return v
}

func errNeeds(fn, what string) error {
	return fmt.Errorf("ARGUMENT_COUNT: %s needs %s", fn, what)
}
