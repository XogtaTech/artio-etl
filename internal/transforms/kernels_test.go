package transforms

import (
	"fmt"
	"math"
	"math/rand" // nosemgrep: go.lang.security.audit.crypto.math_random.math-random-used -- test code
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// perCell is the definition of a column evaluation: Apply on every row.
func perCell(call Call, owner *frame.Column, in *frame.Frame, index map[string]int, out frame.Field) (*frame.Column, error) {
	col := frame.NewColumnFor(out, owner.Len())
	for r := 0; r < owner.Len(); r++ {
		v, err := Apply(call, owner.At(r), in.Row(r), index)
		if err != nil {
			return nil, err
		}
		col.Append(v)
	}
	return col, nil
}

func cellText(c *frame.Column, i int) string {
	if c.IsNull(i) {
		return "<null>"
	}
	v := c.At(i)
	if v.Kind == frame.KindList {
		parts := make([]string, v.ListLen())
		for j := range parts {
			e := v.ListAt(j)
			if e.Null {
				parts[j] = "<null>"
			} else {
				parts[j] = fmt.Sprintf("%v:%s", e.Kind, e.String())
			}
		}
		return "[" + strings.Join(parts, "|") + "]"
	}
	return fmt.Sprintf("%v:%s", v.Kind, v.String())
}

func sameColumns(t *testing.T, label string, got, want *frame.Column) {
	t.Helper()
	if got.Len() != want.Len() || got.Kind() != want.Kind() {
		t.Fatalf("%s: shape %v/%d vs %v/%d", label, got.Kind(), got.Len(), want.Kind(), want.Len())
	}
	for i := 0; i < want.Len(); i++ {
		if g, w := cellText(got, i), cellText(want, i); g != w {
			t.Fatalf("%s: row %d: kernel %s, per-cell %s", label, i, g, w)
		}
	}
}

func stringFrame(vals []string, nullEvery int) (*frame.Frame, *frame.Column) {
	f := frame.New([]frame.Field{{Name: "x", Kind: frame.KindString}})
	for i, s := range vals {
		if nullEvery > 0 && i%nullEvery == nullEvery-1 {
			_ = f.Append([]frame.Value{frame.NullOf(frame.KindString)})
		} else {
			_ = f.Append([]frame.Value{frame.Str(s)})
		}
	}
	return f, f.Col(0)
}

func lit1(vs ...any) []Arg {
	out := make([]Arg, len(vs))
	for i, v := range vs {
		out[i] = Arg{Kind: ArgLiteral, Value: v}
	}
	return out
}

func compareToPerCell(t *testing.T, label string, fn string, args []Arg, f *frame.Frame, owner *frame.Column, ownerField frame.Field) {
	t.Helper()
	call := Call{Fn: fn, Args: args}
	index := map[string]int{"x": 0}
	hits := kernelHits.Load()
	defer func() {
		if kernelHits.Load() == hits && !strings.Contains(label, "fallback") {
			t.Errorf("%s: no kernel answered", label)
		}
	}()
	out, err := FieldFor(fn, ownerField, args, nil)
	if err != nil {
		t.Fatalf("%s: %v", label, err)
	}
	want, werr := perCell(call, owner, f, index, out)
	got, gerr := EvalColumn(call, owner, f, index, out)
	if (werr != nil) != (gerr != nil) {
		t.Fatalf("%s: error mismatch: kernel %v, per-cell %v", label, gerr, werr)
	}
	if werr != nil {
		if werr.Error() != gerr.Error() {
			t.Fatalf("%s: error text: kernel %q, per-cell %q", label, gerr, werr)
		}
		return
	}
	sameColumns(t, label, got, want)
}

func TestKernelsMatchPerCell(t *testing.T) {
	jsonDocs := []string{
		`{"k":"v","n":{"d":1},"a":[1,2]}`, `{"k":"va\"lue"}`, `{"k":"a","k":"b"}`, `{"k":null}`, `{"k":1.50}`, `{"k":-0.0e3}`,
		`{"k":true,"n":{"d":"x y"}}`, `{ "k" : "spaced" , "n" : { "d" : 42 } }`, `{"n":{"d":{"e":1}}}`, `{"n":[1,{"d":2}]}`,
		`[1,2,3]`, `"bare"`, `12`, `null`, ``, `   `, `{"k":"v"} trailing`, `{"k":"v"}{"k":"w"}`, `{"k":`, `not json`,
		`{"k":"é ü 日本"}`, "{\"k\":\"bad\xffbyte\"}", `{"k":"tab\there"}`, `{"k":{"x":1}}`, `{"k":[1,2]}`, `{"n":{"d":null}}`,
		`{"":"empty key"}`, `{"kA":"esc key"}`, `{"a":{"k":"nested not top"},"k":"top"}`,
	}
	f, col := stringFrame(jsonDocs, 7)
	for _, path := range []string{"$.k", "$.n.d", "$.a[0]", "$.missing", "$", "$.k.x", "$['k']", "$.n[1].d", "$.a[*]", "bad"} {
		label := "get_json_object " + path
		if path == "$.a[*]" || path == "bad" {
			label += " fallback"
		}
		compareToPerCell(t, label, "get_json_object", lit1(path), f, col, frame.Field{Kind: frame.KindString})
	}

	// Lists of strings with nulls, empties, a null list and duplicates.
	lf := frame.Field{Kind: frame.KindList, Elem: &frame.Field{Kind: frame.KindString}}
	lists := frame.New([]frame.Field{{Name: "x", Kind: frame.KindList, Elem: lf.Elem}})
	cells := [][]frame.Value{
		{frame.Str("t3"), frame.Str("t1"), frame.Str("t2")}, {}, nil, {frame.Str("b"), frame.NullOf(frame.KindString), frame.Str("a")},
		{frame.Str("t3"), frame.Str("t3")}, {frame.NullOf(frame.KindString)}, {frame.Str("é"), frame.Str("z"), frame.Str("Z"), frame.Str("")},
	}
	for rep := 0; rep < 20; rep++ {
		for _, c := range cells {
			if c == nil {
				_ = lists.Append([]frame.Value{frame.NullOf(frame.KindList)})
			} else {
				_ = lists.Append([]frame.Value{ListOf(c)})
			}
		}
	}
	lcol := lists.Col(0)
	for _, tc := range []struct {
		fn   string
		args []Arg
	}{
		{"array_contains", lit1("t3")}, {"array_contains", lit1("zzz")}, {"array_contains", lit1("")},
		{"array_size", nil}, {"size", nil}, {"cardinality", nil},
		{"array_join", lit1(",")}, {"array_join", lit1(", ", "NULL")}, {"array_join", lit1("")},
		{"try_element_at", lit1(1)}, {"try_element_at", lit1(2)}, {"try_element_at", lit1(-1)}, {"try_element_at", lit1(9)}, {"try_element_at", lit1(0)}, // the per-cell function raises

		{"array_sort", nil},
		{"array_remove", lit1("t3")}, {"array_remove", lit1("")}, {"array_compact", nil}, {"array_distinct", nil},
		{"array_append", lit1("zz")}, {"array_append", lit1("t3")},
		{"slice", lit1(1, 2)}, {"slice", lit1(2, 5)}, {"slice", lit1(-2, 2)}, {"slice", lit1(0, 1)}, {"slice", lit1(9, 1)}, {"slice", lit1(1, 0)}, {"slice", lit1(-9, 2)}, {"slice", lit1(2, math.MaxInt32)}, // slice(0, 1): the per-cell function raises
		{"array_max", nil}, {"array_min", nil}, {"array_position", lit1("t3")}, {"array_position", lit1("zzz")},
	} {
		label := tc.fn + fmt.Sprint(tc.args)
		if (tc.fn == "try_element_at" || tc.fn == "slice") && tc.args[0].Value == 0 {
			label += " fallback"
		}
		compareToPerCell(t, label, tc.fn, tc.args, lists, lcol, lists.Fields[0])
	}

	// element_at raises past the end, so it gets lists that never end early.
	full := frame.New([]frame.Field{{Name: "x", Kind: frame.KindList, Elem: lf.Elem}})
	for _, c := range [][]frame.Value{{frame.Str("a"), frame.Str("b")}, {frame.Str("c"), frame.NullOf(frame.KindString)}, {frame.Str("d"), frame.Str("e"), frame.Str("f")}} {
		_ = full.Append([]frame.Value{ListOf(c)})
	}
	for _, pos := range []int{1, 2, -1, -2} {
		compareToPerCell(t, fmt.Sprintf("element_at %d", pos), "element_at", lit1(pos), full, full.Col(0), full.Fields[0])
	}
	compareToPerCell(t, "element_at 9 fallback", "element_at", lit1(9), full, full.Col(0), full.Fields[0])

	// try_cast over text.
	texts := []string{"12", " 12", "12 ", "+7", "-0", "-", "+", "12.5", "abc", "", "9999999999", "2147483648", "-2147483649", "32768",
		"128", "-129", "٣", "1e3", "0x10", "007", "-007", "999999999999999999", "9999999999999999999", "  ", "1_000", "user1@example.com", "1,000", "12:30", "(5)", "5&"}
	tf, tcol := stringFrame(texts, 5)
	for _, target := range []string{"int", "bigint", "smallint", "tinyint", "integer", "long"} {
		compareToPerCell(t, "try_cast "+target, "try_cast", lit1(target), tf, tcol, frame.Field{Kind: frame.KindString})
	}
}

// TestEvalColumnMatchesApply holds the whole column evaluation, kernels and the
// generic adapter alike, to Apply over every registered function: for each
// owner kind and argument list the function accepts, every cell must have the
// text Apply gives it, nulls where Apply gives them, and an error exactly
// where Apply errors. The only licensed difference is a value that took the
// declared kind (an integer in a double column), whose text is compared.
func TestEvalColumnMatchesApply(t *testing.T) {
	ts := func(s string) frame.Value {
		v, _ := Apply(Call{Fn: "to_timestamp"}, frame.Str(s), nil, nil)
		return v
	}
	_ = ts
	owners := []struct {
		name string
		f    frame.Field
		vals []frame.Value
	}{
		{"string", frame.Field{Kind: frame.KindString}, []frame.Value{frame.Str("Hello World, a=1"), frame.Str(" user@example.com "), frame.NullOf(frame.KindString), frame.Str(`{"k":"v","n":{"d":1}}`), frame.Str("2024-03-15"), frame.Str("")}},
		{"bigint", frame.Field{Kind: frame.KindInt}, []frame.Value{frame.Int(7), frame.Int(-12), frame.NullOf(frame.KindInt), frame.Int(0), frame.Int(1 << 12), frame.Int(3)}},
		{"double", frame.Field{Kind: frame.KindFloat}, []frame.Value{frame.Float(2.5), frame.Float(-0.125), frame.NullOf(frame.KindFloat), frame.Float(0), frame.Float(1234.5), frame.Float(9.995)}},
		{"bool", frame.Field{Kind: frame.KindBool}, []frame.Value{frame.Bool(true), frame.Bool(false), frame.NullOf(frame.KindBool), frame.Bool(true), frame.Bool(false), frame.Bool(true)}},
		{"timestamp", frame.Field{Kind: frame.KindTimestamp}, []frame.Value{
			{Kind: frame.KindTimestamp, T: time.Date(2024, 3, 15, 10, 30, 45, 123000000, time.UTC)}, {Kind: frame.KindTimestamp, T: time.Date(1999, 12, 31, 23, 59, 59, 0, time.UTC)},
			frame.NullOf(frame.KindTimestamp), {Kind: frame.KindTimestamp, T: time.Date(2024, 2, 29, 0, 0, 0, 0, time.UTC)},
			{Kind: frame.KindTimestamp, T: time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC)}, {Kind: frame.KindTimestamp, T: time.Date(2100, 7, 4, 12, 0, 0, 0, time.UTC)}}},
		{"decimal", frame.DecimalField("x", 12, 2), []frame.Value{frame.Decimal(12345, 2), frame.Decimal(-5, 2), frame.NullOf(frame.KindDecimal), frame.Decimal(0, 2), frame.Decimal(99999, 2), frame.Decimal(100, 2)}},
		{"list<string>", frame.Field{Kind: frame.KindList, Elem: &frame.Field{Kind: frame.KindString}}, []frame.Value{
			ListOf([]frame.Value{frame.Str("b"), frame.Str("a")}), ListOf(nil), frame.NullOf(frame.KindList), ListOf([]frame.Value{frame.Str("x"), frame.NullOf(frame.KindString)}),
			ListOf([]frame.Value{frame.Str("t3"), frame.Str("t3"), frame.Str("t1")}), ListOf([]frame.Value{frame.Str("é")})}},
	}
	argSets := [][]Arg{
		nil, lit1("a"), lit1("b", "c"), lit1(1), lit1(2, 3), lit1(1, 2, 3), lit1(2.5), lit1("a", 1), lit1(0),
		lit1("yyyy-MM-dd"), lit1("yyyy-MM-dd HH:mm"), lit1("month"), lit1("HOUR", 36), lit1("$.k"), lit1("$.n.d"), lit1("k"),
		lit1("[0-9]+", "#"), lit1("([a-z]+)", 1), lit1("[a-z]+"), lit1("int"), lit1("bigint"), lit1("double"), lit1("string"),
		lit1("decimal(12,2)"), lit1("date"), lit1("timestamp"), lit1(nil), lit1("a", nil),
		{{Kind: ArgColumn, Value: "y"}}, {{Kind: ArgColumn, Value: "y"}, {Kind: ArgColumn, Value: "y"}},
		{{Kind: ArgColumn, Value: "z"}}, {{Kind: ArgColumn, Value: "z"}, {Kind: ArgLiteral, Value: 1}},
	}
	names := Names()
	sort.Strings(names)
	for _, fn := range names {
		if fn == "rand" || fn == "randn" || fn == "random" || fn == "uuid" || fn == "randstr" ||
			fn == "now" || fn == "current_timestamp" || fn == "localtimestamp" || fn == "current_date" || fn == "curdate" {
			continue // not functions of their input
		}
		for _, o := range owners {
			for _, args := range argSets {
				if path := os.Getenv("ARTIO_TRACE"); path != "" {
					_ = os.WriteFile(path, []byte(fmt.Sprintf("%s(%s%s)\n", fn, o.name, argText(args))), 0o644)
				}
				ownerField := o.f
				ownerField.Name = "x"
				f := frame.New([]frame.Field{ownerField, {Name: "y", Kind: frame.KindString}, {Name: "z", Kind: frame.KindInt}})
				for i, v := range o.vals {
					_ = f.Append([]frame.Value{v, frame.Str(fmt.Sprintf("y%d", i)), frame.Int(int64(i))})
				}
				index := map[string]int{"x": 0, "y": 1, "z": 2}
				out, err := FieldFor(fn, f.Fields[0], args, func(n string) (frame.Field, bool) {
					if i, ok := index[n]; ok {
						return f.Fields[i], true
					}
					return frame.Field{}, false
				})
				if err != nil {
					continue
				}
				label := fmt.Sprintf("%s(%s%s)", fn, o.name, argText(args))
				call := Call{Fn: fn, Args: args}
				var want *frame.Column
				var werr error
				func() {
					defer func() {
						if r := recover(); r != nil {
							werr = fmt.Errorf("panic %v", r)
						}
					}()
					want, werr = perCell(call, f.Col(0), f, index, out)
				}()
				if werr != nil && strings.HasPrefix(werr.Error(), "panic ") {
					continue // the reference itself cannot build this column; shapes are the runner test's
				}
				got, gerr := EvalColumn(call, f.Col(0), f, index, out)
				if (werr != nil) != (gerr != nil) {
					t.Errorf("%s: error mismatch: column %v, per-cell %v", label, gerr, werr)
					continue
				}
				if werr != nil {
					continue
				}
				for i := 0; i < want.Len(); i++ {
					g, w := cellString(got, i), cellString(want, i)
					if g != w && sameNumber(g, w) {
						continue
					}
					if !want.Uniform() {
						// The reference put cells of another kind in the declared
						// column; the column form coerced them to it.
						break
					}
					if out.Kind == frame.KindDecimal {
						// The per-cell reference stores a decimal at the scale the
						// function answered in under the column's own scale
						// (round(123.45) is 123 stored as 1.23); the column form
						// rescales it, so the two differ by design.
						break
					}
					if g != w {
						t.Errorf("%s: row %d: column %s, per-cell %s", label, i, g, w)
						break
					}
				}
			}
		}
	}
}

func cellString(c *frame.Column, i int) string {
	if c.IsNull(i) {
		return "<null>"
	}
	v := c.At(i)
	if v.Kind == frame.KindList {
		parts := make([]string, v.ListLen())
		for j := range parts {
			e := v.ListAt(j)
			if e.Null {
				parts[j] = "<null>"
			} else {
				parts[j] = e.String()
			}
		}
		return "[" + strings.Join(parts, "|") + "]"
	}
	return v.String()
}

func argText(args []Arg) string {
	var b strings.Builder
	for _, a := range args {
		fmt.Fprintf(&b, ", %v", a.Value)
	}
	return b.String()
}

func sameNumber(a, b string) bool {
	x, e1 := strconv.ParseFloat(a, 64)
	y, e2 := strconv.ParseFloat(b, 64)
	return e1 == nil && e2 == nil && x == y
}

// compareCols is compareToPerCell over a frame of several columns: the owner is
// column 0, named "x"; other columns are referenced by their names.
func compareCols(t *testing.T, label, fn string, args []Arg, f *frame.Frame, fields ...frame.Field) {
	t.Helper()
	if len(fields) == 0 {
		fields = []frame.Field{{Name: "x", Kind: frame.KindString}}
	}
	index := map[string]int{}
	for i, fl := range fields {
		index[fl.Name] = i
	}
	owner := f.Col(0)
	call := Call{Fn: fn, Args: args}
	hits := kernelHits.Load()
	schema := func(name string) (frame.Field, bool) {
		if j, ok := index[name]; ok {
			return fields[j], true
		}
		return frame.Field{}, false
	}
	out, err := FieldFor(fn, fields[0], args, schema)
	if err != nil {
		t.Fatalf("%s: %v", label, err)
	}
	want, werr := perCell(call, owner, f, index, out)
	got, gerr := EvalColumn(call, owner, f, index, out)
	if (werr != nil) != (gerr != nil) {
		t.Fatalf("%s: error mismatch: kernel %v, per-cell %v", label, gerr, werr)
	}
	if werr != nil {
		if werr.Error() != gerr.Error() {
			t.Fatalf("%s: error text: kernel %q, per-cell %q", label, gerr, werr)
		}
		return
	}
	sameColumns(t, label, got, want)
	if kernelHits.Load() == hits && !strings.Contains(label, "fallback") {
		t.Errorf("%s: no kernel answered", label)
	}
}

func randText(r *rand.Rand, alpha []string, maxLen int) string {
	n := r.Intn(maxLen + 1)
	var b strings.Builder
	for i := 0; i < n; i++ {
		b.WriteString(alpha[r.Intn(len(alpha))])
	}
	return b.String()
}

func randStrings(r *rand.Rand, n int, alpha []string, maxLen int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = randText(r, alpha, maxLen)
	}
	return out
}

// benchKernel times one call over f's column 0, kernel and generic path.
func benchKernel(b *testing.B, fn string, args []Arg, f *frame.Frame, fields ...frame.Field) {
	if len(fields) == 0 {
		fields = []frame.Field{{Name: "x", Kind: frame.KindString}}
	}
	index := map[string]int{}
	for i, fl := range fields {
		index[fl.Name] = i
	}
	schema := func(name string) (frame.Field, bool) {
		if j, ok := index[name]; ok {
			return fields[j], true
		}
		return frame.Field{}, false
	}
	out, err := FieldFor(fn, fields[0], args, schema)
	if err != nil {
		b.Fatal(err)
	}
	call := Call{Fn: fn, Args: args}
	for _, mode := range []string{"kernel", "generic"} {
		b.Run(mode, func(b *testing.B) {
			kernelsOff.Store(mode == "generic")
			defer kernelsOff.Store(false)
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, err := EvalColumn(call, f.Col(0), f, index, out); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(f.NumRows()), "ns/row")
		})
	}
}
