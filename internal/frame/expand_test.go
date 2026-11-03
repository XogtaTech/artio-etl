package frame

import (
	"fmt"
	"strings"
	"testing"
)

func intField(name string) Field { return Field{Name: name, Kind: KindInt} }

func listOf(elem Field) Field { return Field{Name: "arr", Kind: KindList, Elem: &elem} }

// expandFixture is the frame the Spark probe used: ids 1..4 over an array
// with elements, an empty array, a null array and an array holding a null.
func expandFixture() *Frame {
	fields := []Field{intField("id"), listOf(intField("element")), {Name: "tag", Kind: KindString}}
	f := New(fields)
	add := func(id int64, arr []Value, tag string) {
		f.Col(0).Append(Int(id))
		if arr == nil {
			f.Col(1).AppendNull()
		} else {
			f.Col(1).AppendList(arr)
		}
		f.Col(2).Append(Str(tag))
	}
	add(1, []Value{Int(10), Int(20), Int(30)}, "a")
	add(2, []Value{}, "b")
	add(3, nil, "c")
	add(4, []Value{Int(5), {Null: true, Kind: KindInt}}, "d")
	return f
}

func render(f *Frame) string {
	var rows []string
	for r := 0; r < f.NumRows(); r++ {
		cells := make([]string, f.NumCols())
		for c := range cells {
			if f.IsNull(r, c) {
				cells[c] = "NULL"
				continue
			}
			v := f.At(r, c)
			switch v.Kind {
			case KindString:
				cells[c] = v.S
			default:
				cells[c] = fmt.Sprint(v.I)
			}
		}
		rows = append(rows, strings.Join(cells, ","))
	}
	return strings.Join(rows, " | ")
}

func TestGenerateExplodeFamily(t *testing.T) {
	f := expandFixture()
	for _, tc := range []struct {
		name  string
		kind  GenKind
		outer bool
		want  string
	}{
		{"explode", GenExplode, false, "1,a,10 | 1,a,20 | 1,a,30 | 4,d,5 | 4,d,NULL"},
		{"explode_outer", GenExplode, true, "1,a,10 | 1,a,20 | 1,a,30 | 2,b,NULL | 3,c,NULL | 4,d,5 | 4,d,NULL"},
		{"posexplode", GenPosExplode, false, "1,a,0,10 | 1,a,1,20 | 1,a,2,30 | 4,d,0,5 | 4,d,1,NULL"},
		{"posexplode_outer", GenPosExplode, true,
			"1,a,0,10 | 1,a,1,20 | 1,a,2,30 | 2,b,NULL,NULL | 3,c,NULL,NULL | 4,d,0,5 | 4,d,1,NULL"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gen, err := GeneratedFields(f.Fields[1], tc.kind, nil)
			if err != nil {
				t.Fatal(err)
			}
			out, err := f.Generate(1, tc.kind, tc.outer, gen, []int{0, 2})
			if err != nil {
				t.Fatal(err)
			}
			if got := render(out); got != tc.want {
				t.Errorf("got  %s\nwant %s", got, tc.want)
			}
		})
	}
}

func TestGenerateMapAndInline(t *testing.T) {
	mf := FieldFromContract("m", "map<string,bigint>")
	sf := FieldFromContract("st", "array<struct<x bigint, y string>>")
	f := New([]Field{intField("id"), mf, sf})
	f.Col(0).Append(Int(1))
	f.Col(1).AppendMap([]Value{Str("a"), Str("b")}, []Value{Int(1), Int(2)})
	if err := func() error {
		elem := f.Col(2)
		// [ {1,p}, NULL, {NULL,q} ]
		sc := NewColumnFor(*sf.Elem, 0)
		if err := sc.AppendStruct([]Value{Int(1), Str("p")}); err != nil {
			return err
		}
		sc.AppendNull()
		if err := sc.AppendStruct([]Value{{Null: true, Kind: KindInt}, Str("q")}); err != nil {
			return err
		}
		elem.AppendList([]Value{sc.At(0), sc.At(1), sc.At(2)})
		return nil
	}(); err != nil {
		t.Fatal(err)
	}
	f.Col(0).Append(Int(2))
	f.Col(1).AppendNull()
	f.Col(2).AppendNull()

	gen, err := GeneratedFields(mf, GenPosExplode, nil)
	if err != nil {
		t.Fatal(err)
	}
	if names := fieldNames(gen); names != "pos,key,value" {
		t.Errorf("posexplode(map) columns %s", names)
	}
	out, err := f.Generate(1, GenPosExplode, true, gen, []int{0})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := render(out), "1,0,a,1 | 1,1,b,2 | 2,NULL,NULL,NULL"; got != want {
		t.Errorf("posexplode_outer(map) got %s want %s", got, want)
	}

	gen, err = GeneratedFields(sf, GenInline, nil)
	if err != nil {
		t.Fatal(err)
	}
	if names := fieldNames(gen); names != "x,y" {
		t.Errorf("inline columns %s", names)
	}
	out, err = f.Generate(2, GenInline, true, gen, []int{0})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := render(out), "1,1,p | 1,NULL,NULL | 1,NULL,q | 2,NULL,NULL"; got != want {
		t.Errorf("inline_outer got %s want %s", got, want)
	}
}

func fieldNames(fs []Field) string {
	n := make([]string, len(fs))
	for i, f := range fs {
		n[i] = f.Name
	}
	return strings.Join(n, ",")
}

func TestGeneratedFieldsRefusals(t *testing.T) {
	for _, tc := range []struct {
		name  string
		field Field
		kind  GenKind
		as    []string
		want  string
	}{
		{"explode of a scalar", intField("id"), GenExplode, nil, "DATATYPE_MISMATCH"},
		{"inline of array<int>", listOf(intField("e")), GenInline, nil, "DATATYPE_MISMATCH"},
		{"two aliases for an array", listOf(intField("e")), GenExplode, []string{"a", "b"}, "UDTF_ALIAS_NUMBER_MISMATCH"},
		{"one alias for posexplode", listOf(intField("e")), GenPosExplode, []string{"a"}, "UDTF_ALIAS_NUMBER_MISMATCH"},
		{"one alias for a map", FieldFromContract("m", "map<string,bigint>"), GenExplode, []string{"a"}, "UDTF_ALIAS_NUMBER_MISMATCH"},
	} {
		_, err := GeneratedFields(tc.field, tc.kind, tc.as)
		if err == nil || !strings.HasPrefix(err.Error(), tc.want+":") {
			t.Errorf("%s: got %v, want %s", tc.name, err, tc.want)
		}
	}
	if got, err := GeneratedFields(listOf(intField("e")), GenPosExplode, []string{"p", "v"}); err != nil || fieldNames(got) != "p,v" {
		t.Errorf("aliases not applied: %v %v", got, err)
	}
}

func TestGenerateOnAnEmptyFrame(t *testing.T) {
	f := New([]Field{intField("id"), listOf(intField("e"))})
	gen, _ := GeneratedFields(f.Fields[1], GenExplode, nil)
	out, err := f.Generate(1, GenExplode, true, gen, []int{0})
	if err != nil || out.NumRows() != 0 || out.NumCols() != 2 {
		t.Errorf("empty frame: rows=%d cols=%d err=%v", out.NumRows(), out.NumCols(), err)
	}
}

// A frame of many rows takes the same path as a small one: the gather is
// chunked, and the result must still be every element once, in order.
func TestGenerateAtScale(t *testing.T) {
	f := New([]Field{intField("id"), listOf(intField("e"))})
	want := 0
	for i := 0; i < 5000; i++ {
		f.Col(0).Append(Int(int64(i)))
		k := i % 5
		vals := make([]Value, k)
		for j := range vals {
			vals[j] = Int(int64(i*10 + j))
		}
		f.Col(1).AppendList(vals)
		want += k
	}
	gen, _ := GeneratedFields(f.Fields[1], GenPosExplode, nil)
	out, err := f.Generate(1, GenPosExplode, false, gen, []int{0})
	if err != nil {
		t.Fatal(err)
	}
	if out.NumRows() != want {
		t.Fatalf("rows %d, want %d", out.NumRows(), want)
	}
	for r := 0; r < out.NumRows(); r++ {
		id, pos, v := out.At(r, 0).I, out.At(r, 1).I, out.At(r, 2).I
		if v != id*10+pos {
			t.Fatalf("row %d: id %d pos %d value %d", r, id, pos, v)
		}
	}
}

// A column passed through a projection unchanged is a View, and a view of a
// container must keep its elements.
func TestAViewOfAListColumnKeepsItsElements(t *testing.T) {
	f := expandFixture()
	v := f.Col(1).View()
	if v.Len() != 4 || v.At(0).String() != f.Col(1).At(0).String() {
		t.Fatalf("view lost the list cells: %v", v.At(0))
	}
	view := NewFromColumns(f.Fields, []*Column{f.Col(0).View(), v, f.Col(2).View()})
	gen, _ := GeneratedFields(f.Fields[1], GenExplode, nil)
	out, err := view.Generate(1, GenExplode, false, gen, []int{0})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := render(out), "1,10 | 1,20 | 1,30 | 4,5 | 4,NULL"; got != want {
		t.Errorf("got %s want %s", got, want)
	}
}
