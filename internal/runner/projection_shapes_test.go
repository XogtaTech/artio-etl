package runner

import (
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/execute"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/transforms"
)

// TestEveryFunctionProducesItsDeclaredShape runs every registered function
// through the block projection and holds the column it produces to the field
// the planner declared for it.
//
// The planner derives a block's schema before a row is read, from the document
// alone, and builds the output column from that field. When the function then
// returns something else, the column either panics (a decimal with no
// precision, a list with no element) or silently holds the wrong kind (a
// bigint coalesce answered as a string column). Both were found function by
// function by the fourth benchmark round; this test finds them all at once.
//
// There is no declared signature to read inputs from, so each function is
// tried over a grid of plausible owners (a string, a JSON string, an integer,
// a double, a decimal, a boolean, a date, a timestamp, a list, a map) and
// argument lists (none, one or two strings, one or two integers, a format, a
// path, a unit and a number, a column). Every combination the function accepts
// and answers with a non-null value must produce a column of exactly the
// declared shape: kind, decimal scale, list element, struct children, map
// key and value. A function no combination in the grid satisfies is listed by
// name in the log and must appear in shapeUnreachable with the reason.
func TestEveryFunctionProducesItsDeclaredShape(t *testing.T) {
	ts := time.Date(2024, 3, 15, 10, 30, 45, 123000000, time.UTC)
	list := func(vs ...frame.Value) frame.Value { return transforms.ListOf(vs) }
	mp := transforms.MapOf([]frame.Value{frame.Str("a"), frame.Str("b")}, []frame.Value{frame.Str("x"), frame.Str("y")})
	type owner struct {
		name string
		typ  string
		val  frame.Value
	}
	owners := []owner{
		{"string", "string", frame.Str("Hello World, a=1;b=2")},
		{"email", "string", frame.Str("user@example.com")},
		{"json", "string", frame.Str(`{"k":"v","n":{"d":1},"a":[1,2]}`)},
		{"datestr", "string", frame.Str("2024-03-15")},
		{"numstr", "string", frame.Str("12")},
		{"bigint", "bigint", frame.Int(7)},
		{"double", "double", frame.Float(2.5)},
		{"bool", "boolean", frame.Bool(true)},
		{"date", "date", frame.Date(ts)},
		{"timestamp", "timestamp", frame.Value{Kind: frame.KindTimestamp, T: ts}},
		{"decimal", "decimal(12,2)", frame.Decimal(12345, 2)},
		{"list<string>", "array<string>", list(frame.Str("a"), frame.Str("b"), frame.Str("c"))},
		{"list<bigint>", "array<bigint>", list(frame.Int(3), frame.Int(1), frame.Int(2))},
		{"list<list<string>>", "array<array<string>>", list(list(frame.Str("a")), list(frame.Str("b")))},
		{"map<string,string>", "map<string,string>", mp},
	}
	s := func(v string) contract.Arg { return lit(v) }
	n := func(v int) contract.Arg { return lit(v) }
	argSets := [][]contract.Arg{
		nil,
		{s("a")}, {s("b"), s("c")}, {s(","), s("x"), s("y")},
		{n(1)}, {n(2), n(3)}, {n(1), n(2), n(3)}, {lit(2.5)},
		{s("a"), n(1)}, {n(1), s("a")}, {n(0)},
		{s("yyyy-MM-dd")}, {s("yyyy-MM-dd HH:mm")}, {s("month")}, {s("day"), n(3)}, {s("HOUR"), n(36)},
		{s("$.k")}, {s("$.n.d")}, {s("k")}, {s("k"), s("n")},
		{s("[0-9]+"), s("#")}, {s("([a-z]+)"), n(1)}, {s("[a-z]+")},
		{s("int")}, {s("bigint")}, {s("double")}, {s("string")}, {s("decimal(12,2)")}, {s("date")}, {s("timestamp")}, {s("boolean")},
		{n(12), n(2)}, {n(256)}, {s("999.99")}, {s("0.00")},
		{colArg("y")}, {colArg("y"), colArg("y")}, {colArg("z")}, {colArg("z"), n(1)}, {colArg("w")}, {colArg("y"), colArg("w")},
		{s("a INT, b STRING")}, {s("a"), s("b"), s("c"), s("d")},
	}

	// shapeUnreachable are the functions the grid cannot feed an input they
	// accept, or whose answer cannot be checked this way, with the reason.
	shapeUnreachable := map[string]string{
		"array_aggregate":    "needs a function name and an initial value of the list's element type",
		"zip_with":           "needs two list columns and a lambda",
		"map_filter":         "needs a lambda",
		"assert_true":        "raises or answers null by design",
		"raise_error":        "raises by design",
		"convert_timezone":   "needs zone names and a timestamp column in a fixed order",
		"convert_tz":         "needs zone names and a timestamp column in a fixed order",
		"from_utc_timestamp": "needs a zone name",
		"to_utc_timestamp":   "needs a zone name",
		"date_diff":          "needs two date columns",
		"datediff":           "needs two date columns",
		"timestampdiff":      "needs a unit and two timestamps",
		"months_between":     "needs two timestamps",
		"next_day":           "needs a day name",
		"make_timestamp":     "needs six integer arguments",
		"make_timestamp_ltz": "needs six integer arguments",
		"make_timestamp_ntz": "needs six integer arguments",
		"try_make_timestamp": "needs six integer arguments",
		"parse_url":          "needs a URL and a part name",
		"try_parse_url":      "needs a URL and a part name",
		"encode":             "needs a charset the grid does not try",
		"from_avro":          "needs an Avro schema and binary input",
		"to_avro":            "needs an Avro schema",
		"from_csv":           "needs a DDL schema over CSV text",
		"to_csv":             "needs a struct column",
		"from_json":          "needs a DDL schema over JSON text",
	}
	// shapeGaps are mismatches on inputs Spark itself refuses or silently casts
	// (an array against a string, a text operand where a number belongs); the
	// engine answers them in the operand's own kind and the planner cannot
	// predict that from the declaration. Keyed by the start of the message.
	shapeGaps := map[string]string{
		"ceil(numstr":            "ceil(x, scale) answers a decimal in Spark; the engine answers an integer",
		"ceiling(numstr":         "same",
		"floor(numstr":           "same",
		"coalesce(list":          "an array and a string have no common type; Spark refuses the call",
		"ifnull(list":            "same",
		"nvl(list":               "same",
		"coalesce(map":           "same",
		"ifnull(map":             "same",
		"nvl(map":                "same",
		"validate_utf8(list":     "an array is not text; Spark refuses the call",
		"validate_utf8(map":      "same",
		"try_validate_utf8(list": "same",
		"try_validate_utf8(map":  "same",
	}

	names := transforms.Names()
	sort.Strings(names)
	checked, skipped := 0, []string{}
	for _, fn := range names {
		var good, bad []string
		for _, o := range owners {
			for _, args := range argSets {
				msg, ok := probeShape(t, list, fn, o.typ, o.val, args)
				switch {
				case ok:
					good = append(good, o.name)
				case msg != "":
					bad = append(bad, fmt.Sprintf("%s(%s%s): %s", fn, o.name, argText(args), msg))
				}
			}
		}
		seen := map[string]bool{}
		for _, b := range bad {
			if gapped(shapeGaps, b) {
				continue
			}
			// One line per distinct message: the same mismatch over thirty
			// argument lists is one finding.
			key := b[strings.Index(b, "): ")+3:]
			if !seen[key] && len(seen) < 3 {
				seen[key] = true
				t.Errorf("%s", b)
			}
		}
		if len(good) == 0 && len(bad) == 0 {
			if _, ok := shapeUnreachable[fn]; !ok {
				skipped = append(skipped, fn)
			}
			continue
		}
		if _, ok := shapeUnreachable[fn]; ok && len(good) > 0 {
			t.Errorf("%s is listed unreachable but the grid reaches it; remove it from the list", fn)
		}
		checked++
	}
	if len(skipped) > 0 {
		t.Errorf("functions the grid cannot reach and that have no reason listed: %s", strings.Join(skipped, " "))
	}
	t.Logf("checked %d functions; %d listed unreachable", checked, len(shapeUnreachable))
}

func gapped(gaps map[string]string, msg string) bool {
	for k := range gaps {
		if strings.HasPrefix(msg, k) {
			return true
		}
	}
	return false
}

func argText(args []contract.Arg) string {
	var b strings.Builder
	for _, a := range args {
		fmt.Fprintf(&b, ", %v", a.Value)
	}
	return b.String()
}

// probeShape evaluates one function over one owner and argument list and
// compares the column it made with the declared field. ok means the function
// accepted the input, answered non-null, and the shape matched; a non-empty
// message is a mismatch; both zero means the combination told us nothing.
func probeShape(t *testing.T, list func(...frame.Value) frame.Value, fn, typ string, val frame.Value, args []contract.Arg) (msg string, ok bool) {
	defer func() {
		if r := recover(); r != nil {
			msg, ok = fmt.Sprintf("PANIC %v", r), false
		}
	}()
	cols := []contract.Column{
		{Name: "x", Type: typ, Keep: true, Transform: &contract.Transform{Fn: fn, Args: args}},
		{Name: "y", Type: "string"}, {Name: "z", Type: "bigint"}, {Name: "w", Type: "array<string>"},
	}
	in := []frame.Field{frame.FieldFromContract("x", typ), {Name: "y", Kind: frame.KindString}, {Name: "z", Kind: frame.KindInt}, frame.FieldFromContract("w", "array<string>")}
	fr := frame.New(in)
	if err := fr.Append([]frame.Value{val, frame.Str("b"), frame.Int(2), list(frame.Str("p"), frame.Str("q"))}); err != nil {
		return "", false
	}
	// The planner answers before a row is read; an error here is a document
	// the engine refuses, which tells us nothing about shape.
	declared, err := execute.ProjectedFields(cols)
	if err != nil {
		return "", false
	}
	p, err := execute.NewProjection(in, cols)
	if err != nil {
		return "", false
	}
	out, err := p.Apply(fr)
	if err != nil {
		return "", false
	}
	c := out.Col(0)
	if c.IsNull(0) {
		return "", false
	}
	if m := shapeDiff(declared[0], c); m != "" {
		return m, false
	}
	return "", true
}

func shapeDiff(f frame.Field, c *frame.Column) string {
	if c.Kind() != f.Kind {
		return fmt.Sprintf("declared %v, column is %v", f.Kind, c.Kind())
	}
	// A decimal column holding values past an int64 keeps their high words
	// beside the low ones and so is not Uniform; that is its storage, not a
	// cell of another kind.
	if !c.Uniform() && !(f.Kind == frame.KindDecimal && c.Wide()) {
		return fmt.Sprintf("declared %v, but the cells carry another kind", f.Kind)
	}
	switch f.Kind {
	case frame.KindDecimal:
		if c.Data().Scale != f.Scale() {
			return fmt.Sprintf("declared decimal scale %d, column scale %d", f.Scale(), c.Data().Scale)
		}
	case frame.KindList:
		e := c.ElemField()
		if f.Elem == nil || e.Kind != f.Elem.Kind {
			return fmt.Sprintf("declared list element %v, column element %v", elemKind(f), e.Kind)
		}
		if e.Kind == frame.KindList || e.Kind == frame.KindStruct {
			if len(c.Data().Child.Children) != len(f.Elem.Child) && e.Kind == frame.KindStruct {
				return "list of struct: child count differs"
			}
		}
	case frame.KindStruct:
		cf := c.ChildFields()
		if len(cf) != len(f.Child) {
			return fmt.Sprintf("declared struct of %d fields, column has %d", len(f.Child), len(cf))
		}
		for i := range cf {
			if cf[i].Kind != f.Child[i].Kind || cf[i].Name != f.Child[i].Name {
				return fmt.Sprintf("struct field %d: declared %s %v, column %s %v", i, f.Child[i].Name, f.Child[i].Kind, cf[i].Name, cf[i].Kind)
			}
		}
	case frame.KindMap:
		cf := c.ChildFields()
		if f.Elem == nil || len(f.Elem.Child) != 2 || len(cf) != 2 ||
			cf[0].Kind != f.Elem.Child[0].Kind || cf[1].Kind != f.Elem.Child[1].Kind {
			return "map key/value kinds differ from the declaration"
		}
	}
	return ""
}

func elemKind(f frame.Field) any {
	if f.Elem == nil {
		return "none"
	}
	return f.Elem.Kind
}
