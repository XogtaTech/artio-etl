package transforms

import (
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// cell builds a one-row column of the given field and hands back its value, so
// a container can be made without standing up a frame.
func cell(t *testing.T, f frame.Field, build func(*frame.Column)) frame.Value {
	t.Helper()
	c := frame.NewColumnFor(f, 1)
	build(c)
	return c.At(0)
}

func toJSON(t *testing.T, v frame.Value) string {
	t.Helper()
	got, err := Apply(Call{Fn: "to_json"}, v, nil, map[string]int{})
	if err != nil {
		t.Fatalf("to_json: %v", err)
	}
	return got.String()
}

// Every expectation below was measured against Spark 4.2 with the session zone
// pinned to UTC, which is what this engine pins too.
func TestToJSONRendersContainersLikeSpark(t *testing.T) {
	// array(1,null,3) -> [1,null,3]: an array keeps its nulls.
	arr := cell(t, frame.Field{Kind: frame.KindList, Elem: &frame.Field{Kind: frame.KindInt}},
		func(c *frame.Column) {
			c.AppendList([]frame.Value{frame.Int(1), frame.NullOf(frame.KindInt), frame.Int(3)})
		})
	if got, want := toJSON(t, arr), "[1,null,3]"; got != want {
		t.Errorf("array = %s, want %s", got, want)
	}

	// named_struct('a',null,'b',2) -> {"b":2}: a struct drops its null fields.
	st := cell(t, frame.Field{Kind: frame.KindStruct, Child: []frame.Field{
		{Name: "a", Kind: frame.KindInt}, {Name: "b", Kind: frame.KindInt},
	}}, func(c *frame.Column) {
		if err := c.AppendStruct([]frame.Value{frame.NullOf(frame.KindInt), frame.Int(2)}); err != nil {
			t.Fatal(err)
		}
	})
	if got, want := toJSON(t, st), `{"b":2}`; got != want {
		t.Errorf("struct = %s, want %s", got, want)
	}

	// map('k',null,'j',1) -> {"k":null,"j":1}: a map keeps its nulls, unlike a
	// struct, and keeps its order, unlike a Go map.
	mp := cell(t, frame.Field{Kind: frame.KindMap, Elem: &frame.Field{Kind: frame.KindStruct,
		Child: []frame.Field{{Kind: frame.KindString}, {Kind: frame.KindInt}}}},
		func(c *frame.Column) {
			c.AppendMap([]frame.Value{frame.Str("k"), frame.Str("j")},
				[]frame.Value{frame.NullOf(frame.KindInt), frame.Int(1)})
		})
	if got, want := toJSON(t, mp), `{"k":null,"j":1}`; got != want {
		t.Errorf("map = %s, want %s", got, want)
	}
}

func TestToJSONRendersScalarsLikeSpark(t *testing.T) {
	ts := time.Date(2026, 9, 2, 10, 11, 12, 0, time.UTC)
	st := cell(t, frame.Field{Kind: frame.KindStruct, Child: []frame.Field{
		{Name: "s", Kind: frame.KindString},
		{Name: "d", Kind: frame.KindFloat},
		{Name: "i", Kind: frame.KindFloat},
		{Name: "b", Kind: frame.KindBool},
		{Name: "dt", Kind: frame.KindDate},
		{Name: "t", Kind: frame.KindTimestamp},
	}}, func(c *frame.Column) {
		if err := c.AppendStruct([]frame.Value{
			frame.Str(`he said "hi"`), frame.Float(2.5), frame.Float(1),
			frame.Bool(true), frame.Date(ts), frame.Time(ts),
		}); err != nil {
			t.Fatal(err)
		}
	})
	want := `{"s":"he said \"hi\"","d":2.5,"i":1.0,"b":true,` +
		`"dt":"2026-09-02","t":"2026-09-02T10:11:12.000Z"}`
	if got := toJSON(t, st); got != want {
		t.Errorf("to_json =\n  %s\nwant\n  %s", got, want)
	}
}

// Spark refuses a scalar at analysis time; this engine refuses it at the row,
// which is where it learns the kind. Either way it is a refusal, not a guess.
func TestToJSONRefusesAScalar(t *testing.T) {
	if _, err := Apply(Call{Fn: "to_json"}, frame.Int(1), nil, map[string]int{}); err == nil {
		t.Error("to_json of an integer must be refused")
	}
}

// A null container is NULL, not the four characters "null".
func TestToJSONOfANullContainerIsNull(t *testing.T) {
	arr := cell(t, frame.Field{Kind: frame.KindList, Elem: &frame.Field{Kind: frame.KindInt}},
		func(c *frame.Column) { c.AppendList(nil) })
	got, err := Apply(Call{Fn: "to_json"}, arr, nil, map[string]int{})
	if err != nil {
		t.Fatalf("to_json: %v", err)
	}
	if !got.Null {
		t.Errorf("to_json(null array) = %q, want NULL", got.String())
	}
}

// json_tuple('{"a":1,"b":"x"}','a','b') produces two columns in Spark —
// struct<c0:string,c1:string> — from one call. A transform in this contract
// owns exactly one column, so it is registered as the one value it can be: a
// struct with fields c0, c1, ... Two get_json_object columns are still the way
// to get two plain columns; this test pins that the struct holds the same
// answers.
func TestTwoGetJsonObjectsDoWhatJsonTupleWouldHave(t *testing.T) {
	const doc = `{"a":1,"b":"x"}`
	for _, c := range []struct{ path, want string }{{"$.a", "1"}, {"$.b", "x"}} {
		got, err := Apply(Call{Fn: "get_json_object", Args: []Arg{lit(c.path)}},
			frame.Str(doc), nil, map[string]int{})
		if err != nil {
			t.Fatalf("get_json_object(%s): %v", c.path, err)
		}
		if got.String() != c.want {
			t.Errorf("get_json_object(%s) = %q, want %q", c.path, got.String(), c.want)
		}
	}
	got, err := Apply(Call{Fn: "json_tuple", Args: []Arg{lit("a"), lit("b")}},
		frame.Str(doc), nil, map[string]int{})
	if err != nil {
		t.Fatalf("json_tuple: %v", err)
	}
	if c0, _ := got.StructGet("c0"); c0.S != "1" {
		t.Errorf("json_tuple c0 = %q, want 1", c0.S)
	}
	if c1, _ := got.StructGet("c1"); c1.S != "x" {
		t.Errorf("json_tuple c1 = %q, want x", c1.S)
	}
}
