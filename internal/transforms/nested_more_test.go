package transforms

import (
	"strings"
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
)

func ints(v ...int64) frame.Value {
	out := make([]frame.Value, len(v))
	for i, x := range v {
		out[i] = frame.Int(x)
	}
	return ListOf(out)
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

func TestJSONTupleIsAStructOfStrings(t *testing.T) {
	got := apply(t, "json_tuple", frame.Str(`{"a":1,"b":{"x":[1,2]}}`), lit("a"), lit("b"), lit("c"))
	for i, want := range []string{"1", `{"x":[1,2]}`, ""} {
		v := got.StructAt(i)
		if (want == "") != v.Null || v.S != want {
			t.Errorf("c%d = %q (null %v), want %q", i, v.S, v.Null, want)
		}
	}
}

func TestSchemaOfJSONSortsAndMerges(t *testing.T) {
	got := apply(t, "schema_of_json", frame.Str(`[{"b":1},{"a":2.5,"b":"x"}]`))
	if got.S != "ARRAY<STRUCT<a: DOUBLE, b: STRING>>" {
		t.Errorf("schema_of_json = %s", got.S)
	}
}

func TestCSVRoundTrip(t *testing.T) {
	st := apply(t, "from_csv", frame.Str(`1,"a,b",2.50`), lit("a INT, b STRING, c DECIMAL(5,2)"))
	if b, _ := st.StructGet("b"); b.S != "a,b" {
		t.Errorf("b = %q", b.S)
	}
	if got := apply(t, "to_csv", st); got.S != `1,"a,b",2.50` {
		t.Errorf("to_csv = %q", got.S)
	}
}

func TestToBinaryFormats(t *testing.T) {
	if got := apply(t, "to_binary", frame.Str("616263"), lit("hex")); got.S != "abc" {
		t.Errorf("hex = %q", got.S)
	}
	if got := apply(t, "try_to_binary", frame.Str("zz"), lit("hex")); !got.Null {
		t.Error("try_to_binary of malformed hex should be null")
	}
	if _, err := Apply(Call{Fn: "to_binary", Args: []Arg{lit("ascii")}}, frame.Str("a"), nil, map[string]int{}); err == nil {
		t.Error("an unknown format must be refused")
	}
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
