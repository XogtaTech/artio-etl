package transforms

import (
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
)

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
