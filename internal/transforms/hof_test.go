package transforms

import (
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// A nil slice appends as a NULL list and an empty one as an empty list, so the
// helpers must not let Go's variadic nil stand in for "no elements".
func intList(t *testing.T, vals ...frame.Value) frame.Value {
	t.Helper()
	if vals == nil {
		vals = []frame.Value{}
	}
	return listValueTyped(vals, &frame.Field{Kind: frame.KindInt})
}

func strList(t *testing.T, vals ...frame.Value) frame.Value {
	t.Helper()
	if vals == nil {
		vals = []frame.Value{}
	}
	return listValueTyped(vals, &frame.Field{Kind: frame.KindString})
}

func hof(t *testing.T, fn string, owner frame.Value, args ...Arg) frame.Value {
	t.Helper()
	got, err := Apply(Call{Fn: fn, Args: args}, owner, nil, map[string]int{})
	if err != nil {
		t.Fatalf("%s: %v", fn, err)
	}
	return got
}

func elems(v frame.Value) []string {
	if v.Null {
		return nil
	}
	out := make([]string, 0, v.ListLen())
	for i := 0; i < v.ListLen(); i++ {
		e := v.ListAt(i)
		if e.Null {
			out = append(out, "<null>")
			continue
		}
		out = append(out, e.String())
	}
	return out
}

func eq(a []string, b ...string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// Spark: transform(array('a',null), x -> upper(x)) is ['A', null]. The null is
// upper's own null rule reaching the element, not the element being skipped.
func TestArrayTransformAppliesTheNamedFunctionToEveryElement(t *testing.T) {
	in := strList(t, frame.Str("a"), frame.NullOf(frame.KindString))
	if got := elems(hof(t, "array_transform", in, lit("upper"))); !eq(got, "A", "<null>") {
		t.Errorf("array_transform = %v, want [A <null>]", got)
	}
	// Empty in, empty out — not null.
	empty := strList(t)
	if got := hof(t, "array_transform", empty, lit("upper")); got.Null || got.ListLen() != 0 {
		t.Errorf("array_transform of an empty array = %v, want []", got)
	}
}

// Spark: filter(array(1,null,3), x -> x > 1) is [3]. Only true keeps an
// element, so a predicate answering null drops it.
func TestArrayFilterKeepsOnlyWhatThePredicateCallsTrue(t *testing.T) {
	in := intList(t, frame.Int(1), frame.NullOf(frame.KindInt), frame.Int(3))
	got := elems(hof(t, "array_filter", in, lit("isnotnull")))
	if !eq(got, "1", "3") {
		t.Errorf("array_filter isnotnull = %v, want [1 3]", got)
	}
	// Nothing matching is an empty array, not null.
	none := hof(t, "array_filter", intList(t, frame.NullOf(frame.KindInt)), lit("isnotnull"))
	if none.Null || none.ListLen() != 0 {
		t.Errorf("array_filter matching nothing = %v, want []", none)
	}
}

// A predicate that does not answer a boolean is a typed refusal rather than a
// silently-empty result.
func TestArrayFilterRefusesANonBooleanPredicate(t *testing.T) {
	in := strList(t, frame.Str("a"))
	if _, err := Apply(Call{Fn: "array_filter", Args: []Arg{lit("upper")}},
		in, nil, map[string]int{}); err == nil {
		t.Error("array_filter with a non-boolean function must be refused")
	}
}

// Spark: aggregate(array(1,2,3), 0, (acc,x) -> acc+x) is 6; an empty array
// answers the start; one null element makes the whole fold null.
func TestArrayAggregateFoldsAndPropagatesANull(t *testing.T) {
	if got := hof(t, "array_aggregate", intList(t, frame.Int(1), frame.Int(2), frame.Int(3)),
		lit("try_add"), lit(0)); got.String() != "6" {
		t.Errorf("array_aggregate sum = %v, want 6", got.String())
	}
	if got := hof(t, "array_aggregate", intList(t), lit("try_add"), lit(0)); got.String() != "0" {
		t.Errorf("array_aggregate of an empty array = %v, want the start 0", got.String())
	}
	got := hof(t, "array_aggregate",
		intList(t, frame.Int(1), frame.NullOf(frame.KindInt), frame.Int(3)), lit("try_add"), lit(0))
	if !got.Null {
		t.Errorf("array_aggregate over a null element = %v, want NULL", got.String())
	}
}

// A null array answers NULL for all three, which is Apply's own rule reaching
// them because none is registered null-safe.
func TestHigherOrderFormsAnswerNullForANullArray(t *testing.T) {
	null := frame.NullOf(frame.KindList)
	for _, c := range []struct {
		fn   string
		args []Arg
	}{
		{"array_transform", []Arg{lit("upper")}},
		{"array_filter", []Arg{lit("isnotnull")}},
		{"array_aggregate", []Arg{lit("try_add"), lit(0)}},
	} {
		got, err := Apply(Call{Fn: c.fn, Args: c.args}, null, nil, map[string]int{})
		if err != nil {
			t.Fatalf("%s: %v", c.fn, err)
		}
		if !got.Null {
			t.Errorf("%s of a NULL array = %v, want NULL", c.fn, got)
		}
	}
}

// The function is named, not written: a column argument would be a value, and
// there is no lambda to accept.
func TestHigherOrderFormsRefuseAnUnknownOrUnsuitableFunction(t *testing.T) {
	in := strList(t, frame.Str("a"))
	if _, err := Apply(Call{Fn: "array_transform", Args: []Arg{lit("not_a_function")}},
		in, nil, map[string]int{}); err == nil {
		t.Error("array_transform naming an unknown function must be refused")
	}
	// A window function answers about a partition, not an element.
	if _, err := Apply(Call{Fn: "array_transform", Args: []Arg{lit("row_number")}},
		in, nil, map[string]int{}); err == nil {
		t.Error("array_transform naming a window function must be refused")
	}
	if _, err := Apply(Call{Fn: "array_transform"}, in, nil, map[string]int{}); err == nil {
		t.Error("array_transform without a function name must be refused")
	}
}

// array_aggregate reports the kind its named function produces, not a fixed one.
func TestArrayAggregateReportsItsFunctionsKind(t *testing.T) {
	got, ok := KindFor("array_aggregate", frame.KindList, lit("try_add"))
	if !ok {
		t.Fatal("array_aggregate kind not resolvable")
	}
	if want, _ := ResultKind("try_add"); got != want {
		t.Errorf("array_aggregate reports %v, want try_add's %v", got, want)
	}
}

func TestExistsAndForallAreThreeValued(t *testing.T) {
	arr := ListOf([]frame.Value{frame.Str("abc"), frame.NullOf(frame.KindString)})
	if got := apply(t, "exists", arr, lit("contains"), lit("q")); !got.Null {
		t.Errorf("exists with an unknown element should be null, got %v", got)
	}
	if got := apply(t, "exists", arr, lit("contains"), lit("b")); got.Null || !got.B {
		t.Errorf("exists with a hit should be true, got %v", got)
	}
	if got := apply(t, "forall", arr, lit("contains"), lit("b")); !got.Null {
		t.Errorf("forall with an unknown element should be null, got %v", got)
	}
}
