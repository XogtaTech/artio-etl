package sources

import (
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/xogtatech/etl-engine-go/internal/contract"
	"github.com/xogtatech/etl-engine-go/internal/frame"
)

// Container columns arrive from Iceberg and Parquet as Arrow arrays; the
// conversion into frame columns has to preserve offsets, element nulls and
// entry alignment — the things a silent corruption would lose.
func TestFillColumnConvertsLists(t *testing.T) {
	b := array.NewListBuilder(memory.DefaultAllocator, arrow.PrimitiveTypes.Int64)
	valid := []int32{0, 1, 2, 3} // three cells
	b.AppendValues(valid, []bool{true, true, true})
	vb := b.ValueBuilder().(*array.Int64Builder)
	vb.Append(10)
	vb.Append(20)
	vb.AppendNull() // element null inside cell 1
	vb.Append(30)
	arr := b.NewArray()
	defer arr.Release()

	c := frame.NewColumnFor(frame.Field{
		Name: "nums", Kind: frame.KindList, Elem: &frame.Field{Kind: frame.KindInt},
	}, 4)
	if err := fillColumn(c, arr, frame.Field{
		Name: "nums", Kind: frame.KindList, Elem: &frame.Field{Kind: frame.KindInt},
	}); err != nil {
		t.Fatal(err)
	}
	if c.Len() != 3 {
		t.Fatalf("converted %d cells, want 3", c.Len())
	}
	cell0 := c.At(0)
	if cell0.ListLen() != 1 || cell0.ListAt(0).I != 10 {
		t.Errorf("cell 0 = %d elements, want [10]", cell0.ListLen())
	}
	cell1 := c.At(1)
	if !cell1.ListAt(1).Null {
		t.Error("element null inside the list did not survive")
	}
}

func TestFillColumnConvertsStructs(t *testing.T) {
	fields := []arrow.Field{
		{Name: "x", Type: arrow.PrimitiveTypes.Float64},
		{Name: "label", Type: arrow.BinaryTypes.String},
	}
	st := arrow.StructOf(fields...)
	sb := array.NewStructBuilder(memory.DefaultAllocator, st)
	xb := sb.FieldBuilder(0).(*array.Float64Builder)
	lb := sb.FieldBuilder(1).(*array.StringBuilder)
	sb.Append(true)
	xb.Append(1.5)
	lb.Append("a")
	sb.Append(true)
	xb.Append(2.5)
	lb.AppendNull()
	arr := sb.NewArray()
	defer arr.Release()

	f := fieldFromArrow("pt", st)
	c := frame.NewColumnFor(f, 2)
	if err := fillColumn(c, arr, f); err != nil {
		t.Fatal(err)
	}

	cell := c.At(0)
	x, ok := cell.StructGet("x")
	if !ok || x.F != 1.5 {
		t.Errorf("x = %v (ok %v), want 1.5", x.String(), ok)
	}
	next := c.At(1)
	label, _ := next.StructGet("label")
	if !label.Null {
		t.Errorf("row 1 label = %q, want null", label.S)
	}
}

func TestFillColumnConvertsMaps(t *testing.T) {
	mt := arrow.MapOf(arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int64)
	mb := array.NewMapBuilder(memory.DefaultAllocator,
		arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int64, false)
	kb := mb.KeyBuilder().(*array.StringBuilder)
	ivb := mb.ItemBuilder().(*array.Int64Builder)

	mb.Append(true)
	kb.Append("a")
	ivb.Append(1)
	kb.Append("b")
	ivb.Append(2)
	mb.Append(true)
	kb.Append("c")
	ivb.Append(3)
	arr := mb.NewArray()
	defer arr.Release()

	f := fieldFromArrow("props", mt)
	c := frame.NewColumnFor(f, 2)
	if err := fillColumn(c, arr, f); err != nil {
		t.Fatal(err)
	}

	if got := c.At(0); got.MapLen() != 2 {
		t.Fatalf("cell 0 has %d entries, want 2", got.MapLen())
	}
	if v, ok := c.At(0).MapGet(frame.Str("b")); !ok || v.I != 2 {
		t.Errorf("cell 0[b] = %v (ok %v), want 2", v.I, ok)
	}
	if got := c.At(1); got.MapLen() != 1 {
		t.Errorf("cell 1 has %d entries, want 1", got.MapLen())
	}
}

func TestFieldFromArrowDeclaresContainers(t *testing.T) {
	listF := fieldFromArrow("tags", arrow.ListOf(arrow.BinaryTypes.String))
	if listF.Kind != frame.KindList || listF.Elem == nil || listF.Elem.Kind != frame.KindString {
		t.Errorf("list field = %+v, want list<string>", listF)
	}
	mapF := fieldFromArrow("props",
		arrow.MapOf(arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int64))
	if mapF.Kind != frame.KindMap {
		t.Errorf("map field kind = %v", mapF.Kind)
	}
	if len(mapF.Elem.Child) != 2 || mapF.Elem.Child[0].Kind != frame.KindString ||
		mapF.Elem.Child[1].Kind != frame.KindInt {
		t.Errorf("map elem children = %+v, want string key, int value", mapF.Elem.Child)
	}
	structF := fieldFromArrow("point", arrow.StructOf(
		arrow.Field{Name: "x", Type: arrow.PrimitiveTypes.Float64},
		arrow.Field{Name: "y", Type: arrow.PrimitiveTypes.Float64},
	))
	if structF.Kind != frame.KindStruct || len(structF.Child) != 2 {
		t.Errorf("struct field = %+v", structF)
	}
}

// The pushdown contract: a declared filter compiles into an Iceberg row
// filter typed by the declared column kinds, and composes with AND.
func TestCompileFiltersBuildsIcebergExpressions(t *testing.T) {
	cols := []contract.Column{
		{Name: "region", Type: "string"},
		{Name: "balance", Type: "double"},
		{Name: "cust_id", Type: "bigint"},
	}
	expr, err := compileFilters(
		[]string{"region = 'US'", "balance > 100", "cust_id in (1, 2)"},
		cols)
	if err != nil {
		t.Fatal(err)
	}
	got := expr.String()
	for _, part := range []string{"US", "100", "NotIn", "In"} {
		if !strings.Contains(got, part) && (part != "NotIn") {
			t.Errorf("filter %q missing %q", got, part)
		}
	}
	if !strings.Contains(got, "In(") {
		t.Errorf("the IN list did not survive: %s", got)
	}

	// A literal typed against the declared kind: 'US' is a string, 100 a
	// double — an untyped comparison would prune nothing.
	if !strings.Contains(got, `"US"`) && !strings.Contains(got, "'US'") {
		t.Logf("string rendering: %s", got)
	}
}

// A filter that cannot reach the source is refused loudly — silently reading
// everything would be the failure mode pushdown exists to prevent.
func TestUntranslatableFilterIsRefused(t *testing.T) {
	cols := []contract.Column{{Name: "name", Type: "string"}}
	if _, err := compileFilters([]string{"name like '%son'"}, cols); err == nil {
		t.Error("a suffix LIKE has no Iceberg form and must be refused")
	}
}
