package transforms

import (
	"strings"
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// The nested-type vertical slice: split produces a list, size reads one,
// element_at navigates one — the three shapes every other array function
// will follow.
func TestSplitProducesAList(t *testing.T) {
	got := apply(t, "split", frame.Str("a,b,c"), lit(","))
	if got.Kind != frame.KindList || got.ListLen() != 3 {
		t.Fatalf("split = len %d, want a 3-element list", got.ListLen())
	}
	if got.ListAt(0).S != "a" || got.ListAt(2).S != "c" {
		t.Errorf("elements = %q %q", got.ListAt(0).S, got.ListAt(2).S)
	}
	// Null propagation: null in, null out.
	if !apply(t, "split", frame.NullOf(frame.KindString), lit(",")).Null {
		t.Error("split of null should be null")
	}
}

func TestSizeCountsListElements(t *testing.T) {
	list := apply(t, "split", frame.Str("a,b,c"), lit(","))
	if got := apply(t, "size", list).I; got != 3 {
		t.Errorf("size = %d, want 3", got)
	}
	if got := apply(t, "cardinality", list).I; got != 3 {
		t.Errorf("cardinality = %d, want 3", got)
	}
	// A null list answers null rather than claiming zero elements.
	if !apply(t, "size", frame.NullOf(frame.KindList)).Null {
		t.Error("size of a null list should be null")
	}
}

func TestElementAtNavigatesOneBasedAndFromTheEnd(t *testing.T) {
	list := apply(t, "split", frame.Str("x,y,z"), lit(","))
	if got := apply(t, "element_at", list, lit(1)).S; got != "x" {
		t.Errorf("element_at(1) = %q, want x (1-based like Spark)", got)
	}
	if got := apply(t, "element_at", list, lit(-1)).S; got != "z" {
		t.Errorf("element_at(-1) = %q, want z (from the end)", got)
	}
	// Spark's ANSI element_at raises past the end; try_element_at is the
	// form that answers null.
	if _, err := Apply(Call{Fn: "element_at", Args: []Arg{lit(9)}}, list, nil, map[string]int{}); err == nil ||
		!strings.HasPrefix(err.Error(), "INVALID_ARRAY_INDEX_IN_ELEMENT_AT") {
		t.Errorf("out-of-range element_at error = %v", err)
	}
	if _, err := Apply(Call{Fn: "element_at", Args: []Arg{lit(0)}}, list, nil, map[string]int{}); err == nil ||
		!strings.HasPrefix(err.Error(), "INVALID_INDEX_OF_ZERO") {
		t.Errorf("element_at(0) error = %v", err)
	}
	if !apply(t, "try_element_at", list, lit(9)).Null {
		t.Error("out-of-range try_element_at should answer null")
	}
}

// The value that travels through the row path keeps its contents: a list
// produced by one column's transform survives being appended to a frame.
func TestAListValueSurvivesTheRowPath(t *testing.T) {
	out := frame.New([]frame.Field{
		{Name: "tags", Kind: frame.KindList, Elem: &frame.Field{Kind: frame.KindString}},
	})
	got := apply(t, "split", frame.Str("a,b,c"), lit(","))
	if err := out.Append([]frame.Value{got}); err != nil {
		t.Fatal(err)
	}
	back := out.At(0, 0)
	if back.ListLen() != 3 || back.ListAt(1).S != "b" {
		t.Errorf("list through the row path = len %d elem1 %q",
			back.ListLen(), back.ListAt(1).S)
	}
}

// ---- maps ------------------------------------------------------------------

func TestStrToMapBuildsADictionary(t *testing.T) {
	got := apply(t, "str_to_map", frame.Str("a=1,b=2"), lit(","), lit("="))
	if got.MapLen() != 2 {
		t.Fatalf("map has %d entries, want 2", got.MapLen())
	}
	if v, ok := got.MapGet(frame.Str("b")); !ok || v.S != "2" {
		t.Errorf("map[b] = %q (ok %v), want \"2\"", v.S, ok)
	}
	// A pair without the key-value delimiter carries no entry.
	got = apply(t, "str_to_map", frame.Str("a=1,junk"), lit(","), lit("="))
	if got.MapLen() != 1 {
		t.Errorf("junk pair produced an entry; map has %d, want 1", got.MapLen())
	}
}

func TestMapKeysAndValuesComposeIntoLists(t *testing.T) {
	m := apply(t, "str_to_map", frame.Str("a=1,b=2"), lit(","), lit("="))
	keys := apply(t, "map_keys", m)
	vals := apply(t, "map_values", m)
	if keys.ListLen() != 2 || vals.ListLen() != 2 {
		t.Fatalf("keys=%d values=%d, want 2 and 2", keys.ListLen(), vals.ListLen())
	}
	if keys.ListAt(0).S != "a" || vals.ListAt(1).S != "2" {
		t.Errorf("keys[0]=%q values[1]=%q, want a, 2", keys.ListAt(0).S, vals.ListAt(1).S)
	}
	// Composition is the point: a map's keys are a list, so size works on it.
	if got := apply(t, "size", keys).I; got != 2 {
		t.Errorf("size(map_keys(m)) = %d, want 2", got)
	}
}

func TestElementAtLooksUpMapsByKey(t *testing.T) {
	m := apply(t, "str_to_map", frame.Str("a=1,b=2"), lit(","), lit("="))
	if got := apply(t, "element_at", m, lit("b")).S; got != "2" {
		t.Errorf("element_at(map,'b') = %q, want 2", got)
	}
	if _, isNull := apply(t, "element_at", m, lit("missing")), false; isNull {
		t.Error("unreachable")
	}
	if !apply(t, "element_at", m, lit("nope")).Null {
		t.Error("a missing key should answer null")
	}
}

func TestSizeCountsMapEntries(t *testing.T) {
	m := apply(t, "str_to_map", frame.Str("a=1,b=2,c=3"), lit(","), lit("="))
	if got := apply(t, "cardinality", m).I; got != 3 {
		t.Errorf("cardinality(map) = %d, want 3", got)
	}
}

func TestGetIsZeroBasedElementAt(t *testing.T) {
	list := apply(t, "split", frame.Str("x,y,z"), lit(","))
	if got := apply(t, "get", list, lit(0)).S; got != "x" {
		t.Errorf("get(0) = %q, want x (0-based, unlike element_at)", got)
	}
	if !apply(t, "get", list, lit(3)).Null {
		t.Error("get past the end should answer null")
	}
}

// map_from_entries is the decode direction of the dictionary: entries in,
// one map cell out. Duplicate keys resolve last-wins.
func TestMapFromEntriesAndConcat(t *testing.T) {
	entries := frame.NewColumnFor(frame.Field{
		Kind: frame.KindStruct, Child: []frame.Field{
			{Name: "key", Kind: frame.KindString},
			{Name: "value", Kind: frame.KindString},
		}}, 4)
	if err := entries.AppendStruct([]frame.Value{frame.Str("a"), frame.Str("1")}); err != nil {
		t.Fatal(err)
	}
	if err := entries.AppendStruct([]frame.Value{frame.Str("b"), frame.Str("2")}); err != nil {
		t.Fatal(err)
	}
	entryList := listValueTyped([]frame.Value{entries.At(0), entries.At(1)},
		&frame.Field{Kind: frame.KindStruct, Child: []frame.Field{
			{Name: "key", Kind: frame.KindString}, {Name: "value", Kind: frame.KindString}}})

	m := apply(t, "map_from_entries", entryList)
	if m.MapLen() != 2 || mustMapGet(t, m, "a") != "1" {
		t.Errorf("from_entries = %d entries; map[a]=%q", m.MapLen(), mustMapGet(t, m, "a"))
	}
	if v := mustMapGet(t, m, "b"); v != "2" {
		t.Errorf("map[b] = %q, want 2", v)
	}

	// concat: later arguments win on shared keys. The second map arrives as
	// a column argument in real documents.
	mf := frame.New([]frame.Field{
		{Name: "m1", Kind: frame.KindMap, Elem: &frame.Field{Kind: frame.KindStruct,
			Child: []frame.Field{{Name: "key", Kind: frame.KindString}, {Name: "value", Kind: frame.KindString}}}},
		{Name: "m2", Kind: frame.KindMap, Elem: &frame.Field{Kind: frame.KindStruct,
			Child: []frame.Field{{Name: "key", Kind: frame.KindString}, {Name: "value", Kind: frame.KindString}}}},
	})
	if err := mf.Append([]frame.Value{m, apply(t, "str_to_map", frame.Str("b=9"), lit(","), lit("="))}); err != nil {
		t.Fatal(err)
	}
	row := []frame.Value{mf.At(0, 0), mf.At(0, 1)}
	merged, err := Apply(Call{Fn: "map_concat",
		Args: []Arg{{Kind: ArgColumn, Value: "m2"}}},
		row[0], row, map[string]int{"m1": 0, "m2": 1})
	if err != nil {
		t.Fatal(err)
	}
	if got := mustMapGet(t, merged, "b"); got != "9" {
		t.Errorf("concat b = %q, want 9 (later wins)", got)
	}
	if got := mustMapGet(t, merged, "a"); got != "1" {
		t.Errorf("concat keeps a = %q", got)
	}
}

func mustMapGet(t *testing.T, m frame.Value, key string) string {
	t.Helper()
	v, ok := m.MapGet(frame.Str(key))
	if !ok {
		return "<absent>"
	}
	return v.String()
}

func ints(v ...int64) frame.Value {
	out := make([]frame.Value, len(v))
	for i, x := range v {
		out[i] = frame.Int(x)
	}
	return ListOf(out)
}

// A bare column reference names its field, as in Spark; any other operand is
// positional.
func TestStructAndArraysZipNameFieldsAfterColumns(t *testing.T) {
	index := map[string]int{"b": 0, "c": 1}
	row := []frame.Value{frame.Int(2), ints(7, 8)}

	// struct(a, 5, b): owner a is a column, 5 is a literal, b is a column.
	got, err := Apply(Call{Fn: "struct", OwnerName: "a",
		Args: []Arg{lit(5), {Kind: ArgColumn, Value: "b"}}}, frame.Int(1), row, index)
	if err != nil {
		t.Fatal(err)
	}
	if names := strings.Join(got.StructNames(), ","); names != "a,col2,b" {
		t.Errorf("struct names = %s, want a,col2,b", names)
	}
	// With no OwnerName the owner is positional.
	got, _ = Apply(Call{Fn: "struct", Args: []Arg{{Kind: ArgColumn, Value: "b"}}}, frame.Int(1), row, index)
	if names := strings.Join(got.StructNames(), ","); names != "col1,b" {
		t.Errorf("struct names = %s, want col1,b", names)
	}

	zipped, err := Apply(Call{Fn: "arrays_zip", OwnerName: "x",
		Args: []Arg{{Kind: ArgColumn, Value: "c"}, lit(ints(1))}}, ints(1, 2), row, index)
	if err != nil {
		t.Fatal(err)
	}
	if names := strings.Join(zipped.ListAt(0).StructNames(), ","); names != "x,c,2" {
		t.Errorf("arrays_zip names = %s, want x,c,2", names)
	}
}
