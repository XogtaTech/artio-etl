package transforms

import (
	"strings"
	"testing"

	"github.com/xogtatech/etl-engine-go/internal/frame"
)

const payload = `{"store":{"book":[{"title":"A","price":10},{"title":"B","price":20}]},"name":"Acme","open":true}`

func TestGetJSONObjectReadsNestedPaths(t *testing.T) {
	doc := frame.Str(payload)
	// Strings render bare — this Spark build does not quote them — and an
	// object wildcard is refused rather than spread.
	cases := []struct{ path, want string }{
		{"$.name", "Acme"},
		{"$['name']", "Acme"},
		{"$.open", "true"},
		{"$.missing", "NULL_MARKER"},
		{"$.store.book[0].title", "A"},
		{"$.store.book[*].price", "[10,20]"},
	}
	for _, c := range cases {
		got := apply(t, "get_json_object", doc, lit(c.path))
		if c.want == "NULL_MARKER" {
			if !got.Null {
				t.Errorf("get_json_object(%s) = %s, want null", c.path, got.String())
			}
			continue
		}
		if got.Null || got.String() != c.want {
			t.Errorf("get_json_object(%s) = %s, want %s", c.path, got.String(), c.want)
		}
	}
}

func TestGetJSONObjectsNullContract(t *testing.T) {
	if !apply(t, "get_json_object", frame.NullOf(frame.KindString), lit("$.a")).Null {
		t.Error("a null payload must answer null")
	}
	if !apply(t, "get_json_object", frame.Str("{not json"), lit("$.a")).Null {
		t.Error("a malformed payload must answer null rather than failing the run")
	}
	// An explicit JSON null answers SQL null, same as a missing path.
	if !apply(t, "get_json_object", frame.Str(`{"a":null}`), lit("$.a")).Null {
		t.Error("an explicit JSON null should answer SQL null")
	}
	// The object wildcard has no Spark counterpart; refusing keeps documents
	// portable instead of quietly diverging.
	if _, err := Apply(Call{Fn: "get_json_object", Args: []Arg{lit("$.*")}},
		frame.Str(`{"a":1}`), nil, map[string]int{}); err == nil {
		t.Error("object wildcard must be refused to keep documents portable")
	}
}

func TestJSONArrayLengthCountsAndRefusesGracefully(t *testing.T) {
	doc := frame.Str(`[1,2,3]`)
	if got := apply(t, "json_array_length", doc).I; got != 3 {
		t.Errorf("json_array_length = %d, want 3", got)
	}
	// A non-array answers SQL null, matching this Spark version — not the -1
	// older documentation describes.
	if got := apply(t, "json_array_length", frame.Str(`"text"`)); !got.Null {
		t.Errorf("json_array_length of a string = %v, want null", got.String())
	}
}

func TestJSONArrayLengthTakesNoPath(t *testing.T) {
	// Spark 4.2's signature is json_array_length(payload) alone; accepting a
	// path would let a document run here and fail there.
	if _, err := Apply(Call{Fn: "json_array_length", Args: []Arg{lit("$.list")}},
		frame.Str(`[1,2]`), nil, map[string]int{}); err == nil ||
		!strings.Contains(err.Error(), "ARGUMENT_COUNT") {
		t.Errorf("path argument must be refused, got %v", err)
	}
}

// from_json stays unregistered on purpose: even single-field schemas return a
// Row in Spark, so any scalar answer this engine gave would silently differ.
// get_json_object plus cast composes to the same result portably.

// ---- avro ------------------------------------------------------------------

func TestAvroRoundTripsPrimitives(t *testing.T) {
	for _, c := range []struct {
		schema string
		val    frame.Value
		want   string
	}{
		{`"string"`, frame.Str("hello"), "hello"},
		{`"long"`, frame.Int(42), "42"},
		{`"double"`, frame.Float(2.5), "2.5"},
		{`["null","long"]`, frame.NullOf(frame.KindInt), ""},
	} {
		enc := apply(t, "to_avro", c.val, lit(c.schema))
		if enc.Null {
			t.Errorf("to_avro(%v, %s) was null", c.val, c.schema)
			continue
		}
		got := apply(t, "from_avro", frame.Str(enc.S), lit(c.schema))
		if c.want == "" {
			if !got.Null {
				t.Errorf("from_avro(to_avro(null)) = %v, want null", got)
			}
			continue
		}
		if got.Null || got.String() != c.want {
			t.Errorf("avro round trip = %v, want %v", got.String(), c.want)
		}
	}
}

// The record shape is what CDC payloads look like: encode positionally,
// decode one field at a time until struct kinds exist.
func TestAvroRecordEncodeDecodeByField(t *testing.T) {
	schema := `{"type":"record","name":"e","fields":[
		{"name":"id","type":"long"},
		{"name":"email","type":["null","string"]},
		{"name":"amount","type":"double"}]}`
	nullArg := Arg{Kind: ArgLiteral, Value: nil}
	floatArg := Arg{Kind: ArgLiteral, Value: 99.5}
	enc := apply(t, "to_avro",
		frame.Int(7),
		nullArg,
		floatArg,
		lit(schema))
	if enc.Null || enc.S == "" {
		t.Fatal("record encoding produced nothing")
	}
	id := apply(t, "from_avro", frame.Str(enc.S), lit(schema), lit("id"))
	if id.I != 7 {
		t.Errorf("decoded id = %v, want 7", id.I)
	}
	email := apply(t, "from_avro", frame.Str(enc.S), lit(schema), lit("email"))
	if !email.Null {
		t.Errorf("decoded email = %q, want null (the union's null branch)", email.String())
	}
	amount := apply(t, "from_avro", frame.Str(enc.S), lit(schema), lit("amount"))
	if amount.F != 99.5 {
		t.Errorf("decoded amount = %v, want 99.5", amount.F)
	}
}

func TestFromJSONSingleFieldSchema(t *testing.T) {
	payload := frame.Str(`{"amount": 42.5, "region": "US"}`)
	got := apply(t, "from_json", payload, lit(`{"type":"struct","fields":[{"name":"amount","type":"double"}]}`))
	if got.F != 42.5 {
		t.Errorf("from_json single field = %v, want 42.5", got.F)
	}
}
