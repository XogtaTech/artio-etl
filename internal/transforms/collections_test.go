package transforms

import (
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
)

func listOf(t *testing.T, elems ...string) frame.Value {
	t.Helper()
	vals := make([]frame.Value, len(elems))
	for i, e := range elems {
		vals[i] = frame.Str(e)
	}
	return listValue(vals)
}

func listElemsOf(t *testing.T, v frame.Value) []string {
	t.Helper()
	out := make([]string, v.ListLen())
	for i := range out {
		out[i] = v.ListAt(i).S
	}
	return out
}

func TestArrayContainsAndPosition(t *testing.T) {
	list := listOf(t, "x", "y", "z")
	if !apply(t, "array_contains", list, lit("y")).B {
		t.Error("array_contains missed a member")
	}
	if got := apply(t, "array_position", list, lit("y")).I; got != 2 {
		t.Errorf("array_position = %d, want 2 (1-based)", got)
	}
	if got := apply(t, "array_position", list, lit("q")).I; got != 0 {
		t.Errorf("array_position of an absent value = %d, want 0", got)
	}
}

// The second array arrives as a column argument in real documents — lists
// are column values, not literals — so these run through the column path.
func TestSetSemanticsUnionIntersectExcept(t *testing.T) {
	f := frame.New([]frame.Field{
		{Name: "l", Kind: frame.KindList, Elem: &frame.Field{Kind: frame.KindString}},
		{Name: "r", Kind: frame.KindList, Elem: &frame.Field{Kind: frame.KindString}},
	})
	colArg := func(name string) Arg { return Arg{Kind: ArgColumn, Value: name} }
	run := func(fn string) []string {
		row := []frame.Value{listOf(t, "a", "b", "c"), listOf(t, "b", "c", "d")}
		got, err := Apply(Call{Fn: fn, Args: []Arg{colArg("r")}}, row[0], row,
			map[string]int{"l": 0, "r": 1})
		if err != nil {
			t.Fatalf("%s: %v", fn, err)
		}
		return listElemsOf(t, got)
	}
	_ = f

	if got := run("array_union"); len(got) != 4 || got[0] != "a" || got[3] != "d" {
		t.Errorf("union = %v, want [a b c d]", got)
	}
	if got := run("array_intersect"); len(got) != 2 || got[0] != "b" || got[1] != "c" {
		t.Errorf("intersect = %v, want [b c]", got)
	}
	if got := run("array_except"); len(got) != 1 || got[0] != "a" {
		t.Errorf("except = %v, want [a]", got)
	}
}

func TestArrayDistinctKeepsFirstOccurrences(t *testing.T) {
	got := listElemsOf(t, apply(t, "array_distinct", listOf(t, "a", "b", "a", "c", "b")))
	if len(got) != 3 || got[0] != "a" || got[1] != "b" || got[2] != "c" {
		t.Errorf("distinct = %v, want [a b c] in first-seen order", got)
	}
}

func TestArrayJoinWithNullReplacement(t *testing.T) {
	c := frame.NewColumnFor(frame.Field{Kind: frame.KindList, Elem: &frame.Field{Kind: frame.KindString}}, 4)
	c.AppendList([]frame.Value{frame.Str("a"), frame.NullOf(frame.KindString), frame.Str("c")})
	cell := c.At(0)

	if got := apply(t, "array_join", cell, lit(",")).S; got != "a,,c" {
		t.Errorf("array_join without replacement = %q, want a,,c (nulls render empty)", got)
	}
	if got := apply(t, "array_join", cell, lit(","), lit("-")).S; got != "a,-,c" {
		t.Errorf("array_join with '-' = %q, want a,-,c", got)
	}
}

func TestArrayMaxMinSortRemoveRepeatSliceFlatten(t *testing.T) {
	nums := apply(t, "split", frame.Str("3,1,2"), lit(","))
	t.Logf("intermediate: kind=%v len=%d", nums.Kind, nums.ListLen())

	// split yields strings, so the extremes are strings too — compare as
	// text, the way Spark compares ARRAY<STRING>.
	if got := apply(t, "array_max", nums); got.S != "3" || !got.Null && got.Kind != frame.KindString {
		t.Errorf("array_max = %v, want the string 3", got)
	}
	if got := apply(t, "array_min", nums); got.S != "1" {
		t.Errorf("array_min = %v, want the string 1", got)
	}

	sorted := apply(t, "array_sort", nums)
	if got := listElemsOf(t, sorted); len(got) != 3 || got[0] != "1" || got[2] != "3" {
		t.Errorf("sort = %v, want ascending", got)
	}

	removed := apply(t, "array_remove", nums, lit("1"))
	if got := listElemsOf(t, removed); len(got) != 2 || got[0] != "3" || got[1] != "2" {
		t.Errorf("remove = %v, want [3 2]", got)
	}

	rep := apply(t, "array_repeat", frame.Str("x"), lit(3))
	if rep.ListLen() != 3 || rep.ListAt(2).S != "x" {
		t.Errorf("repeat = %d elements, want 3 x's", rep.ListLen())
	}

	t.Logf("nums after ops: kind=%v len=%d elems=%v", nums.Kind, nums.ListLen(), listElemsOf(t, nums))

	sl := apply(t, "slice", nums, lit(1), lit(2))
	if got := listElemsOf(t, sl); len(got) != 2 || got[0] != "3" || got[1] != "1" {
		t.Logf("DEBUG slice elems: %q %q", got[0], got[1])
		t.Errorf("slice(1,2) = %v, want the first two elements", got)
	}
}

func TestSequenceCountsUpAndDown(t *testing.T) {
	up := apply(t, "sequence", frame.Int(1), lit(5))
	if up.ListLen() != 5 || up.ListAt(0).I != 1 || up.ListAt(4).I != 5 {
		t.Errorf("sequence(1,5) = %d elements, want 1..5 inclusive", up.ListLen())
	}
	down := apply(t, "sequence", frame.Int(3), lit(1))
	if down.ListLen() != 3 || down.ListAt(0).I != 3 || down.ListAt(2).I != 1 {
		t.Errorf("sequence(3,1) = %d elements descending, want 3,2,1", down.ListLen())
	}
}

func TestRegexpExtractAllReturnsEveryMatch(t *testing.T) {
	got := apply(t, "regexp_extract_all", frame.Str("a1 b22 c333"), lit(`([0-9]+)`))
	if got.Kind != frame.KindList || got.ListLen() != 3 {
		t.Fatalf("extract_all found %d matches, want 3", got.ListLen())
	}
	if got.ListAt(2).S != "333" {
		t.Errorf("third match = %q, want 333", got.ListAt(2).S)
	}
}

func TestReverseMirrorsListsAndStrings(t *testing.T) {
	l := listOf(t, "1", "2", "3")
	rev := apply(t, "reverse", l)
	if rev.ListLen() != 3 || rev.ListAt(0).S != "3" || rev.ListAt(2).S != "1" {
		t.Errorf("list reverse = %v, want [3 2 1]", listElemsOf(t, rev))
	}
	// The string form still works — one name must not evict the other.
	if got := apply(t, "reverse", frame.Str("abc")); got.S != "cba" {
		t.Errorf("reverse('abc') = %q, want cba", got.S)
	}
}

func TestArrayInsertFollowsSpark(t *testing.T) {
	for _, c := range []struct {
		pos  int
		want string
	}{{2, "[1,9,2,3]"}, {-1, "[1,2,3,9]"}, {-4, "[9,1,2,3]"}, {-5, `[9,null,1,2,3]`}, {6, `[1,2,3,null,null,9]`}} {
		got := apply(t, "array_insert", ints(1, 2, 3), lit(c.pos), lit(9))
		if s := got.String(); s != c.want {
			t.Errorf("array_insert(pos %d) = %s, want %s", c.pos, s, c.want)
		}
	}
	if _, err := Apply(Call{Fn: "array_insert", Args: []Arg{lit(0), lit(9)}}, ints(1), nil, map[string]int{}); err == nil ||
		!strings.HasPrefix(err.Error(), "INVALID_INDEX_OF_ZERO") {
		t.Errorf("pos 0 error = %v", err)
	}
}

// slice types start and length as INT, as Spark does: a length outside that
// range is an overflow error, not a number that wraps (a huge length once
// overflowed start-1+length and answered an empty array). A negative length
// and a start of 0 raise, and a start before the first element answers an
// empty array, as in Spark.
func TestSliceArgumentsAreSparkInts(t *testing.T) {
	arr := ListOf([]frame.Value{frame.Str("a"), frame.Str("b"), frame.Str("c")})
	slice := func(start, length any) (frame.Value, error) {
		return Apply(Call{Fn: "slice", Args: []Arg{lit(start), lit(length)}}, arr, nil, nil)
	}
	for _, tc := range []struct {
		start, length any
		want          []string
	}{
		{2, math.MaxInt32, []string{"b", "c"}},
		{1, 2, []string{"a", "b"}},
		{-2, 5, []string{"b", "c"}},
		{-3, 1, []string{"a"}},
		{-4, 2, nil}, // before the first element: empty, not clamped to it
		{4, 1, nil},
		{1, 0, nil},
	} {
		v, err := slice(tc.start, tc.length)
		if err != nil {
			t.Fatalf("slice(%v, %v): %v", tc.start, tc.length, err)
		}
		if got := listElemsOf(t, v); fmt.Sprint(got) != fmt.Sprint(tc.want) && !(len(got) == 0 && len(tc.want) == 0) {
			t.Errorf("slice(%v, %v) = %v, want %v", tc.start, tc.length, got, tc.want)
		}
	}
	for _, tc := range []struct {
		start, length any
		class         string
	}{
		{1, int64(math.MaxInt32) + 1, "CAST_OVERFLOW"},
		{1, int64(math.MaxInt64), "CAST_OVERFLOW"},
		{2, int64(math.MaxInt64), "CAST_OVERFLOW"},
		{1, int64(math.MinInt32) - 1, "CAST_OVERFLOW"},
		{int64(math.MaxInt32) + 1, 1, "CAST_OVERFLOW"},
		{1, -1, "INVALID_PARAMETER_VALUE.LENGTH"},
		{0, 1, "INVALID_PARAMETER_VALUE.START"},
	} {
		v, err := slice(tc.start, tc.length)
		if err == nil || !strings.HasPrefix(err.Error(), tc.class+":") {
			t.Errorf("slice(%v, %v) = %v, %v; want a %s error", tc.start, tc.length, v, err, tc.class)
		}
	}
	// A null start or length answers null.
	if v, err := Apply(Call{Fn: "slice", Args: []Arg{lit(nil), lit(1)}}, arr, nil, nil); err != nil || !v.Null {
		t.Errorf("slice(null, 1) = %v, %v; want null", v, err)
	}
}
