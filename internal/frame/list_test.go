package frame

import (
	"testing"
)

// The nested-type vertical slice: a list column stores its elements in a
// child column behind offsets, reads them back as views, survives a spill
// round trip, and costs what its elements cost plus one int32 a row.
func TestListColumnRoundTrips(t *testing.T) {
	f := New([]Field{
		{Name: "id", Kind: KindInt},
		{Name: "tags", Kind: KindList, Elem: &Field{Kind: KindString}},
	})

	// List cells enter through the same row path as everything else: the
	// value carries a view over its own storage.
	tagCol := NewColumnFor(Field{Kind: KindList, Elem: &Field{Kind: KindString}}, 4)
	tagCol.AppendList([]Value{Str("a"), Str("b")})
	tags := tagCol.At(0)

	if err := f.Append([]Value{Int(1), tags}); err != nil {
		t.Fatal(err)
	}
	if err := f.Append([]Value{Int(2), NullOf(KindList)}); err != nil {
		t.Fatal(err)
	}

	if got := f.At(0, 1).ListLen(); got != 2 {
		t.Fatalf("row 0 holds %d tags, want 2", got)
	}
	if got := f.At(0, 1).ListAt(1).S; got != "b" {
		t.Errorf("row 0 tag[1] = %q, want b", got)
	}
	if !f.At(1, 1).Null {
		t.Error("row 1's tag cell should be null")
	}
}

// ValueRow builds a one-column row; a tiny helper for tests that append a
// single value against a multi-column frame.
func ValueRow(vs ...Value) []Value { return vs }

func TestListElementsCarryTheirOwnNulls(t *testing.T) {
	c := NewColumnFor(Field{Kind: KindList, Elem: &Field{Kind: KindInt}}, 4)
	c.AppendList([]Value{Int(7), NullOf(KindInt), Int(9)})
	v := c.At(0)
	if v.ListLen() != 3 {
		t.Fatalf("len = %d, want 3", v.ListLen())
	}
	if !v.ListAt(1).Null {
		t.Error("element 1 should be null inside an otherwise non-null cell")
	}
	if got := v.ListAt(2).I; got != 9 {
		t.Errorf("element 2 = %d, want 9", got)
	}
}

// A list copied from one column to another (the join/projection path)
// deep-copies its element run rather than sharing the other column's child.
func TestListAppendFromCopiesElements(t *testing.T) {
	src := NewColumnFor(Field{Kind: KindList, Elem: &Field{Kind: KindString}}, 4)
	src.AppendList([]Value{Str("x"), Str("y")})

	dst := NewColumnFor(Field{Kind: KindList, Elem: &Field{Kind: KindString}}, 4)
	dst.AppendFrom(src, 0)

	// Mutating the source afterwards must not reach into the copy.
	src.AppendList([]Value{Str("z")})
	if got := dst.At(0); got.ListLen() != 2 || got.ListAt(0).S != "x" || got.ListAt(1).S != "y" {
		t.Errorf("copied cell = len %d, want the original 2 elements", got.ListLen())
	}
}

// The storage has to survive the spill encoder unchanged, or a sharded join
// over list columns would corrupt them on disk.
func TestListSurvivesTheSpillEncoding(t *testing.T) {
	c := NewColumnFor(Field{Kind: KindList, Elem: &Field{Kind: KindInt}}, 4)
	c.AppendList([]Value{Int(1)})
	c.AppendList([]Value{Int(2), NullOf(KindInt), Int(4)})
	c.AppendNull()

	d := c.Data()
	back, err := ColumnFromData(d)
	if err != nil {
		t.Fatal(err)
	}
	if back.Len() != 3 {
		t.Fatalf("decoded %d cells, want 3", back.Len())
	}
	if got := back.At(0); got.ListLen() != 1 || got.ListAt(0).I != 1 {
		t.Errorf("cell 0 = len %d first %v", got.ListLen(), got.ListAt(0))
	}
	got := back.At(1)
	if got.ListLen() != 3 || !got.ListAt(1).Null || got.ListAt(2).I != 4 {
		t.Errorf("cell 1 = len %d with elem1 null=%v elem2=%v",
			got.ListLen(), got.ListAt(1).Null, got.ListAt(2).I)
	}
	if !back.IsNull(2) {
		t.Error("cell 2 should decode as a null cell")
	}
}

// The budget counts what a list column actually retains: the offsets plus
// everything the child column holds.
func TestListBytesCountTheChild(t *testing.T) {
	empty := NewColumnFor(Field{Kind: KindList, Elem: &Field{Kind: KindString}}, 4)
	empty.AppendList([]Value{Str("hello"), Str("world")})
	if empty.Bytes() <= 0 {
		t.Error("a populated list column must retain bytes")
	}
	if empty.Bytes() < int64(len(empty.child.text)) {
		t.Error("the child's contents are not counted")
	}
}

// Structs store one child column per field, positionally aligned; a cell's
// null lives in the parent bitmap, each field's null in the child's.
func TestStructColumnRoundTrips(t *testing.T) {
	f := New([]Field{
		{Name: "pt", Kind: KindStruct, Child: []Field{
			{Name: "x", Kind: KindFloat},
			{Name: "y", Kind: KindFloat},
			{Name: "label", Kind: KindString},
		}},
	})
	pt := f.Col(0)
	if err := pt.AppendStruct([]Value{Float(1.5), Float(-2), Str("a")}); err != nil {
		t.Fatal(err)
	}
	if err := pt.AppendStruct([]Value{NullOf(KindFloat), Float(3), NullOf(KindString)}); err != nil {
		t.Fatal(err)
	}

	cell := f.At(0, 0)
	x, ok := cell.StructGet("x")
	if !ok || x.F != 1.5 {
		t.Errorf("x = %v (ok %v), want 1.5", x.String(), ok)
	}
	label, _ := cell.StructGet("label")
	if label.S != "a" {
		t.Errorf("label = %q, want a", label.S)
	}
	next := f.At(1, 0)
	if y, ok := next.StructGet("y"); !ok || y.Null || y.F != 3 {
		t.Errorf("row 1 y = %v, want 3", y.String())
	}
}

// A struct cell survives the spill encoder field for field.
func TestStructSurvivesTheSpillEncoding(t *testing.T) {
	c := NewColumnFor(Field{Kind: KindStruct, Child: []Field{
		{Name: "id", Kind: KindInt},
		{Name: "name", Kind: KindString},
	}}, 2)
	if err := c.AppendStruct([]Value{Int(7), Str("eve")}); err != nil {
		t.Fatal(err)
	}
	back, err := ColumnFromData(c.Data())
	if err != nil {
		t.Fatal(err)
	}
	if back.Len() != 1 {
		t.Fatalf("decoded %d cells, want 1", back.Len())
	}
	id, ok := back.At(0).StructGet("id")
	if !ok || id.I != 7 {
		t.Errorf("decoded id = %v (ok %v)", id, ok)
	}
}

// Maps: entries live in twin key/value child columns behind offsets; decode
// preserves both.
func TestMapSurvivesTheSpillEncoding(t *testing.T) {
	c := NewColumnFor(Field{Kind: KindMap, Elem: &Field{Kind: KindStruct, Child: []Field{
		{Name: "key", Kind: KindString},
		{Name: "value", Kind: KindInt},
	}}}, 2)
	c.AppendMap(
		[]Value{Str("a"), Str("b")},
		[]Value{Int(1), Int(2)},
	)
	back, err := ColumnFromData(c.Data())
	if err != nil {
		t.Fatal(err)
	}
	cell := back.At(0)
	if cell.MapLen() != 2 {
		t.Fatalf("decoded map has %d entries, want 2", cell.MapLen())
	}
	if v, ok := cell.MapGet(Str("b")); !ok || v.I != 2 {
		t.Errorf("decoded map[b] = %v (ok %v), want 2", v.I, ok)
	}
}

// Containers render as compact JSON in text outputs — the one form that is
// unambiguous in CSV and JSONL alike.
func TestContainersRenderAsJSON(t *testing.T) {
	c := NewColumnFor(Field{Kind: KindList, Elem: &Field{Kind: KindString}}, 4)
	c.AppendList([]Value{Str("a"), NullOf(KindString), Str("c")})
	if got := c.At(0).String(); got != `["a",null,"c"]` {
		t.Errorf("list renders as %s, want [\"a\",null,\"c\"]", got)
	}

	sc := NewColumnFor(Field{Kind: KindStruct, Child: []Field{
		{Name: "x", Kind: KindInt},
		{Name: "label", Kind: KindString},
	}}, 2)
	if err := sc.AppendStruct([]Value{Int(7), Str("eve")}); err != nil {
		t.Fatal(err)
	}
	if got := sc.At(0).String(); got != `{"x":7,"label":"eve"}` {
		t.Errorf("struct renders as %s", got)
	}
}

// Declared container type names parse recursively into typed fields.
func TestFieldFromContractParsesContainerNames(t *testing.T) {
	f := FieldFromContract("tags", "array<string>")
	if f.Kind != KindList || f.Elem == nil || f.Elem.Kind != KindString {
		t.Errorf("array<string> parsed as %+v", f)
	}
	nested := FieldFromContract("m", "map<string,bigint>")
	if nested.Kind != KindMap || nested.Elem.Child[0].Kind != KindString ||
		nested.Elem.Child[1].Kind != KindInt {
		t.Errorf("map<string,bigint> parsed as %+v", nested)
	}
	deep := FieldFromContract("matrix", "array<array<int>>")
	if deep.Kind != KindList || deep.Elem.Kind != KindList ||
		deep.Elem.Elem.Kind != KindInt {
		t.Errorf("array<array<int>> parsed as %+v", deep)
	}
	rec := FieldFromContract("row", "struct<name string, tags array<string>>")
	if rec.Kind != KindStruct || len(rec.Child) != 2 || rec.Child[1].Kind != KindList {
		t.Errorf("struct with nested array parsed as %+v", rec)
	}
	// An unreadable declaration degrades to text rather than panicking.
	if f := FieldFromContract("x", "wibble<"); f.Kind != KindString {
		t.Errorf("garbage should degrade to string, got %v", f.Kind)
	}
}
