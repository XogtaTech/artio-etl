// Package frame holds the in-memory dataframe the Go engine computes on.
//
// The storage is columnar. A frame keeps one `Column` per field, each holding
// its cells in a typed array with a null bitmap beside it, and materialises a
// `[]Value` row only when an operator asks for one. That split is the point:
// `Value` is a tagged union carrying every kind at once and costs 80 bytes, so
// while it is a convenient thing to hand an operator it is a ruinous thing to
// store ten million of. In a column a fixed-width cell costs 8 bytes and a
// string cell 16, and a null costs one bit.
//
// The row view is not a compatibility shim to be removed later. Materialising
// one row at a time is bounded work, and it lets the transform, quality and
// aggregate operators stay written in the obvious way while the hot paths — the
// join's key building and its output projection — read and write columns
// directly and never build a Value at all.
//
// The one thing that is not an optimisation is null handling. SQL null
// semantics are the whole reason the join answer key looks the way it does — a
// null key never matches, so an anti join finds the order whose customer is
// null. The bitmap is consulted before the payload everywhere, and a null
// carries its column's Kind so an all-null column still has a type to write out.
package frame

import (
	"encoding/json"
	"fmt"
	"github.com/xogtatech/artio-etl/internal/decimal"
	"iter"
	"strconv"
	"strings"
	"time"
)

// Kind is the logical type of a column. It is deliberately small: these are the
// types the pipeline contract can express, not everything a database can hold.
type Kind int

const (
	KindString Kind = iota
	KindInt
	KindFloat
	KindBool
	KindDate
	KindTimestamp
	// KindList is a variable-length run of one element type, stored
	// child-column style: the parent carries n+1 offsets and the child
	// column holds every element contiguously. See Field.Elem.
	KindList
	// KindStruct is a record of named, positionally-aligned child columns;
	// every child holds exactly n cells, one per row.
	KindStruct
	// KindMap is a dictionary: offsets like a list, but two child columns —
	// keys and values — aligned entry for entry.
	KindMap
	// KindDecimal is an exact base-ten number: an unscaled integer in Value.I
	// (and Value.Hi, for one wider than an int64), read at the column's
	// Scale. 12345 at scale 2 is 123.45.
	//
	// Appended rather than inserted beside KindFloat because Kind is an iota
	// and its numbers are compared; renumbering the existing kinds to put
	// this one in its natural place would change what every stored number
	// means.
	KindDecimal

	// kindCount is one past the last kind. It exists so a test can enumerate
	// every kind rather than every kind somebody remembered: the round-trip
	// through the spill encoding used to be a test per kind, written when the
	// kind was added, and KindDecimal's scale was dropped by that encoding
	// because the test that would have caught it was one nobody had written
	// yet. Anything added above this line now has to be given a sample.
	kindCount
)

func (k Kind) String() string {
	switch k {
	case KindInt:
		return "bigint"
	case KindFloat:
		return "double"
	case KindDecimal:
		return "decimal"
	case KindBool:
		return "boolean"
	case KindDate:
		return "date"
	case KindTimestamp:
		return "timestamp"
	case KindList:
		return "array"
	case KindStruct:
		return "struct"
	case KindMap:
		return "map"
	default:
		return "string"
	}
}

// FieldFromContract builds a field from a declared type name. Scalars keep
// their familiar names — bigint, double, boolean, date, timestamp, string —
// and containers declare their shape with angle brackets, nesting freely:
//
//	array<string>
//	array<array<int>>
//	map<string,bigint>
//	struct<name string, tags array<string>, addr struct<city string>>
func FieldFromContract(name, t string) Field {
	t = strings.TrimSpace(t)
	lower := strings.ToLower(t)
	switch {
	case strings.HasPrefix(lower, "array<") && strings.HasSuffix(t, ">"):
		inner := strings.TrimSpace(t[len("array<") : len(t)-1])
		elem := FieldFromContract("element", inner)
		return Field{Name: name, Kind: KindList, Elem: &elem}
	case strings.HasPrefix(lower, "map<") && strings.HasSuffix(t, ">"):
		inner := strings.TrimSpace(t[len("map<") : len(t)-1])
		keyName, valueName := "key", "value"
		k, v, ok := splitTopLevel(inner)
		if !ok {
			return Field{Name: name, Kind: KindString} // unreadable maps degrade to text
		}
		kf := FieldFromContract(keyName, k)
		vf := FieldFromContract(valueName, v)
		return Field{Name: name, Kind: KindMap, Elem: &Field{
			Kind:  KindStruct,
			Child: []Field{kf, vf},
		}}
	case strings.HasPrefix(lower, "struct<") && strings.HasSuffix(t, ">"):
		inner := t[len("struct<") : len(t)-1]
		var children []Field
		for _, part := range splitTopLevelAll(inner) {
			fields := strings.Fields(strings.TrimSpace(part))
			if len(fields) < 2 {
				continue // `name type` pairs only; a bare name is not a field
			}
			typeText := strings.Join(fields[1:], " ")
			children = append(children, FieldFromContract(fields[0], typeText))
		}
		if len(children) == 0 {
			return Field{Name: name, Kind: KindString}
		}
		return Field{Name: name, Kind: KindStruct, Child: children}
	default:
		// A malformed decimal falls back to string here rather than failing:
		// this constructor has no error to return, and the loaders that do —
		// jdbc and iceberg — refuse it properly. A string column is at least
		// lossless.
		kind, precision, scale, err := TypeFromContract(t)
		if err != nil {
			return Field{Name: name, Kind: KindString}
		}

		if kind == KindDecimal {
			return DecimalField(name, precision, scale)
		}

		return Field{Name: name, Kind: kind}
	}
}

// splitTopLevel splits on the first top-level comma — one that is not inside
// angle brackets.
func splitTopLevel(s string) (string, string, bool) {
	depth := 0
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '<':
			depth++
		case '>':
			depth--
		case ',':
			if depth == 0 {
				return strings.TrimSpace(s[:i]), strings.TrimSpace(s[i+1:]), true
			}
		}
	}
	return s, "", false
}

// splitTopLevelAll splits on every top-level comma.
func splitTopLevelAll(s string) []string {
	var out []string
	rest := s
	for {
		a, b, ok := splitTopLevel(rest)
		if !ok {
			out = append(out, rest)
			return out
		}
		out = append(out, a)
		rest = b
	}
}

// renderContainer renders a list, struct or map cell as compact JSON — the
// one text form that is unambiguous in CSV and JSONL alike: strings quoted,
// numbers verbatim, nulls null, nesting preserved.
func (v Value) renderContainer() string {
	if v.nv == nil {
		return ""
	}
	var b strings.Builder
	writeContainer(&b, v)
	return b.String()
}

func writeContainer(b *strings.Builder, v Value) {
	switch v.Kind {
	case KindList:
		n := v.ListLen()
		b.WriteByte('[')
		for i := 0; i < n; i++ {
			if i > 0 {
				b.WriteByte(',')
			}
			writeContainer(b, v.ListAt(i))
		}
		b.WriteByte(']')
	case KindMap:
		n := v.MapLen()
		b.WriteByte('{')
		for i := 0; i < n; i++ {
			if i > 0 {
				b.WriteByte(',')
			}
			kb, _ := json.Marshal(v.MapKey(i).String())
			b.Write(kb)
			b.WriteByte(':')
			// By position, not by looking the key up again: the entry wanted
			// is the one at i, and MapGet would answer with whichever entry
			// its equality happened to match first.
			writeContainer(b, v.MapValue(i))
		}
		b.WriteByte('}')
	case KindStruct:
		b.WriteByte('{')
		first := true
		for i, f := range v.nv.c.sfields {
			fv := v.nv.c.children[i].At(v.nv.row)
			if !first {
				b.WriteByte(',')
			}
			first = false
			kb, _ := json.Marshal(f.Name)
			b.Write(kb)
			b.WriteByte(':')
			writeContainer(b, fv)
		}
		b.WriteByte('}')
	default:
		b.WriteString(v.jsonScalar())
	}
}

func (v Value) jsonScalar() string {
	if v.Null {
		return "null"
	}
	switch v.Kind {
	case KindInt:
		return strconv.FormatInt(v.I, 10)
	case KindFloat:
		return strconv.FormatFloat(v.F, 'g', -1, 64)
	case KindBool:
		return strconv.FormatBool(v.B)
	case KindDate:
		return strconv.Quote(v.T.UTC().Format("2006-01-02"))
	case KindTimestamp:
		return strconv.Quote(v.T.UTC().Format(time.RFC3339))
	default:
		b, _ := json.Marshal(v.S)
		return string(b)
	}
}

// Decimal builds an exact decimal value from an unscaled integer and a scale.
func Decimal(unscaled int64, scale int32) Value {
	return Value{Kind: KindDecimal, I: unscaled, Scale: scale}
}

// DecimalOf builds a decimal value from a 128-bit unscaled integer, a scale
// and the precision of its type (zero when it is not known).
func DecimalOf(u decimal.Int128, scale, precision int32) Value {
	hi, lo := u.Parts()
	return Value{Kind: KindDecimal, I: lo, Hi: hi, Scale: scale, Prec: precision}
}

// Unscaled is a decimal's unscaled value at its full width.
func (v Value) Unscaled() decimal.Int128 { return decimal.FromParts(v.Hi, v.I) }

// Wide reports whether a decimal's unscaled value needs more than an int64,
// so that I alone is not the value. Every decimal of 18 digits or fewer is
// narrow, and the code that reads I directly is right for all of them.
func (v Value) Wide() bool { return v.Hi != 0 }

// DecimalNumber is an exact operand for decimal arithmetic: a decimal with
// its precision (or, when the value does not carry one, the precision its
// digits make, as a literal's is), or an integer as Spark's int or bigint
// would take part.
func (v Value) DecimalNumber() decimal.Number {
	if v.Kind == KindInt {
		return decimal.Number{U: decimal.I128(v.I), Prec: decimal.IntPrecision(v.I)}
	}
	u := v.Unscaled()
	p := v.Prec
	if p == 0 {
		p = decimal.PrecisionOf(u, v.Scale)
	}
	return decimal.Number{U: u, Scale: v.Scale, Prec: p}
}

// FromNumber is the decimal value of an exact arithmetic result.
func FromNumber(n decimal.Number) Value { return DecimalOf(n.U, n.Scale, n.Prec) }

// KindFromContract maps a declared column type onto a Kind.
//
// Decimals lose their scale here, so this is for callers that only need to
// know the shape of a type. Anything building a Field must use
// TypeFromContract, which carries the precision and scale a decimal is
// meaningless without.
func KindFromContract(t string) Kind {
	k, _, _, _ := TypeFromContract(t)

	return k
}

// TypeFromContract maps a declared column type onto a Kind and, for a decimal,
// its precision and scale.
//
// An unparseable decimal is an error rather than a fallback. `decimal` used to
// become a float64 here, silently, which is how a column of pennies became a
// column that drifts; the whole point of the type is that it never does that
// quietly.
func TypeFromContract(t string) (Kind, int32, int32, error) {
	if precision, scale, isDecimal, err := decimal.ParseType(t); isDecimal {
		if err != nil {
			return KindString, 0, 0, err
		}

		return KindDecimal, precision, scale, nil
	}

	return kindOnly(t), 0, 0, nil
}

func kindOnly(t string) Kind {
	switch strings.ToLower(strings.TrimSpace(t)) {
	case "bigint", "int", "integer", "long", "smallint":
		return KindInt
	case "double", "float", "real":
		return KindFloat
	case "boolean", "bool":
		return KindBool
	case "date":
		return KindDate
	case "timestamp", "timestamptz", "datetime":
		return KindTimestamp
	default:
		return KindString
	}
}

// Value is a single cell. Null is checked before Kind everywhere: a null carries
// its column's Kind so an all-null column still has a type to write out.
type Value struct {
	Null bool
	// B sits beside Null so the two bools share one word: Hi made the value
	// a word longer, and this gives the word back (unsafe.Sizeof is 96 bytes,
	// as it was before wide decimals).
	B    bool
	Kind Kind
	// I is the integer for KindInt and the unscaled value for KindDecimal.
	I int64
	// Hi is a wide decimal's high word: the unscaled value is Hi*2^64 + I,
	// with I read as signed. It is zero exactly when the value fits an int64,
	// which is every decimal of up to 18 digits — so code that reads I alone
	// is right for those and Wide says when it is not. See DecimalOf.
	Hi int64
	// Scale reads I as a decimal. Carried on the value as well as the field
	// because a value travels through comparisons and transforms that never
	// see its column, and an unscaled integer without its scale is not a
	// number — it is a number and a guess.
	Scale int32
	// Prec is a decimal's type precision where it is known: from the column
	// it was read from, the cast that made it, or the arithmetic that
	// produced it. Zero means unknown, and the digits stand in for it, as a
	// literal's do. Spark's result types depend on it: decimal(38,10) times
	// decimal(38,10) is decimal(38,6), whatever the two values hold.
	Prec int32
	F    float64
	S    string
	T    time.Time
	// nv carries a container cell as a view over its column — elements,
	// fields and entries stay in the child columns and are read on demand,
	// never copied into the value. Built only by Column.At; nil means the
	// cell is not a container.
	nv *nestedView
}

// nestedView is one container cell's window onto its column.
type nestedView struct {
	c   *Column
	row int
}

// ContainerKind reports the actual container kind backing this cell — a
// map cell reads as KindMap even where the declared column kind is coarser.
// Scalars answer their own kind.
func (v Value) ContainerKind() Kind { return v.Kind }

// ListLen is how many elements this cell holds. Zero for a null cell or a
// non-list value.
func (v Value) ListLen() int {
	if v.nv == nil || v.Null {
		return 0
	}
	return v.nv.c.listLenAt(v.nv.row)
}

// ListAt reads one element. Out of range answers a typed null of the
// element's kind.
func (v Value) ListAt(i int) Value {
	if v.nv == nil || v.Null {
		return frameNullElem(v.Kind)
	}
	return v.nv.c.listElementAt(v.nv.row, i)
}

func frameNullElem(listKind Kind) Value { return Value{Null: true, Kind: listKind} }

// StructGet reads one named field of a struct cell. False when the field does
// not exist; the value itself carries its own null.
func (v Value) StructGet(name string) (Value, bool) {
	if v.nv == nil || v.nv.c.kind != KindStruct {
		return Value{}, false
	}
	for i, f := range v.nv.c.sfields {
		if f.Name == name {
			return v.nv.c.children[i].At(v.nv.row), true
		}
	}
	return Value{}, false
}

// StructAt reads one field of a struct cell by position, matching the order
// StructNames reports.
func (v Value) StructAt(i int) Value {
	if v.nv == nil || v.nv.c.kind != KindStruct || i >= len(v.nv.c.children) {
		return Value{}
	}
	return v.nv.c.children[i].At(v.nv.row)
}

// StructNames lists a struct cell's field names in declaration order.
func (v Value) StructNames() []string {
	if v.nv == nil || v.nv.c.kind != KindStruct {
		return nil
	}
	names := make([]string, 0, len(v.nv.c.sfields))
	for _, f := range v.nv.c.sfields {
		names = append(names, f.Name)
	}
	return names
}

// MapLen is the entry count of a map cell.
func (v Value) MapLen() int {
	if v.nv == nil || v.Null || v.nv.c.kind != KindMap {
		return 0
	}
	return v.nv.c.listLenAt(v.nv.row)
}

// MapHas reports whether the key exists in this cell's dictionary.
func (v Value) MapHas(key Value) bool {
	_, ok := v.MapGet(key)
	return ok
}

// MapGet answers the value stored under key. False when absent; an entry
// whose value is null returns (typed null, true).
func (v Value) MapGet(key Value) (Value, bool) {
	if v.nv == nil || v.Null || v.nv.c.kind != KindMap {
		return Value{}, false
	}
	c := v.nv.c
	start, end := c.offsets[v.nv.row], c.offsets[v.nv.row+1]
	for i := int(start); i < int(end); i++ {
		if compareKey(c.children[0].At(i), key) {
			return c.children[1].At(i), true
		}
	}
	return Value{}, false
}

// MapKey reads one key of a map cell by entry position.
func (v Value) MapKey(i int) Value {
	if v.nv == nil || v.nv.c.kind != KindMap || v.nv.row >= v.nv.c.n {
		return Value{}
	}
	c := v.nv.c
	start := c.offsets[v.nv.row]
	if start+int32(i) >= c.offsets[v.nv.row+1] { // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
		return Value{}
	}
	return c.children[0].At(int(start) + i)
}

// MapValue reads one value of a map cell by entry position.
func (v Value) MapValue(i int) Value {
	if v.nv == nil || v.nv.c.kind != KindMap || v.nv.row >= v.nv.c.n {
		return Value{}
	}
	c := v.nv.c
	start := c.offsets[v.nv.row]
	if start+int32(i) >= c.offsets[v.nv.row+1] { // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
		return Value{}
	}
	return c.children[1].At(int(start) + i)
}

// compareKey is equality for dictionary lookups: same kind, same value,
// nulls matching nulls.
func compareKey(a, b Value) bool {
	if a.Null || b.Null {
		return a.Null && b.Null
	}
	if a.Kind != b.Kind {
		return false
	}
	switch a.Kind {
	case KindInt:
		return a.I == b.I
	case KindDecimal:
		// Compared through the scale, so 1.5 and 1.50 are the same number.
		// Without this case a decimal fell to the string branch below, where
		// every decimal has the same empty S and every pair was equal.
		if a.Hi != 0 || b.Hi != 0 {
			return decimal.CompareWide(a.Unscaled(), a.Scale, b.Unscaled(), b.Scale) == 0
		}
		same, err := decimal.Compare(a.I, a.Scale, b.I, b.Scale)
		if err != nil {
			return decimal.CompareWide(a.Unscaled(), a.Scale, b.Unscaled(), b.Scale) == 0
		}

		return same == 0
	case KindFloat:
		return a.F == b.F
	case KindBool:
		return a.B == b.B
	case KindDate:
		// The calendar date in UTC, which is what the key bytes carry
		// (writeKey formats a date as 2006-01-02). Comparing the instants
		// instead would make two spellings of one day unequal here and equal
		// there — the disagreement this whole pair of definitions exists to
		// avoid.
		ay, am, ad := a.T.UTC().Date()
		by, bm, bd := b.T.UTC().Date()

		return ay == by && am == bm && ad == bd
	case KindTimestamp:
		return a.T.Equal(b.T)
	case KindList, KindStruct, KindMap:
		// Structural equality, through the one rendering both sides already
		// agree on. A nested value carries nothing in S, so without this it
		// fell to the branch below and every list was equal to every other.
		return a.String() == b.String()
	default:
		return a.S == b.S
	}
}

// Null builds a typed null.
func NullOf(k Kind) Value { return Value{Null: true, Kind: k} }

func Int(i int64) Value      { return Value{Kind: KindInt, I: i} }
func Float(f float64) Value  { return Value{Kind: KindFloat, F: f} }
func Str(s string) Value     { return Value{Kind: KindString, S: s} }
func Bool(b bool) Value      { return Value{Kind: KindBool, B: b} }
func Date(t time.Time) Value { return Value{Kind: KindDate, T: t} }
func Time(t time.Time) Value { return Value{Kind: KindTimestamp, T: t} }

// Key is the comparable form used for hash joins and grouping.
//
// It returns ok=false for a null. Callers must treat that as "never matches",
// which is what keeps a null join key out of an inner join's output and inside
// an anti join's. Encoding a null as a distinct string would silently make two
// nulls equal to each other, which SQL says they are not.
func (v Value) Key() (string, bool) {
	if v.Null {
		return "", false
	}
	// Both this and Column.WriteKey go through writeKey. The spilling join
	// recomputes keys from rows it read back off disk while the in-memory join
	// reads them straight from columns, and if the two ever disagreed a join
	// would find different matches depending on how much memory it was given.
	var b strings.Builder
	writeKeyWide(&b, v.Kind, packed(v), v.Hi, v.S, v.Scale)
	return b.String(), true
}

// String renders a value for display and for the CSV/JSON writers. A null is
// the empty string there, distinguished from an empty string by the writers
// that care (JSON emits a real null).
func (v Value) String() string {
	if v.Null {
		return ""
	}
	switch v.Kind {
	case KindList:
		return v.renderContainer()
	case KindStruct, KindMap:
		return v.renderContainer()
	case KindInt:
		return strconv.FormatInt(v.I, 10)
	case KindDecimal:
		if v.Hi != 0 {
			return decimal.FormatWide(v.Unscaled(), v.Scale)
		}
		return decimal.Format(v.I, v.Scale)
	case KindFloat:
		return strconv.FormatFloat(v.F, 'f', -1, 64)
	case KindBool:
		return strconv.FormatBool(v.B)
	case KindDate:
		return v.T.UTC().Format("2006-01-02")
	case KindTimestamp:
		// Sessions are pinned to UTC so a run gives the same instants anywhere.
		return v.T.UTC().Format(time.RFC3339)
	default:
		return v.S
	}
}

// AsFloat coerces a numeric value for arithmetic transforms.
//
// A decimal is deliberately not coerced. Handing one to float arithmetic is
// exactly the loss this type exists to prevent, and it would be invisible:
// the caller would get a plausible number. Callers that meet a decimal and
// have no exact path must refuse, which is what a false return means here.
func (v Value) AsFloat() (float64, bool) {
	if v.Null {
		return 0, false
	}
	switch v.Kind {
	case KindInt:
		return float64(v.I), true
	case KindFloat:
		return v.F, true
	case KindString:
		f, err := strconv.ParseFloat(v.S, 64)
		return f, err == nil
	default:
		return 0, false
	}
}

// AsApproximate is AsFloat, plus the deliberate decimal-to-double cast.
//
// AsFloat refuses a decimal on purpose, and that refusal is right: it is the
// generic accessor, sixty call sites read values through it, and a decimal
// quietly becoming a float in any one of them is the exact loss KindDecimal
// exists to prevent — the caller gets a plausible number and no warning.
//
// But refusing is only half an answer, and the missing half was doing real
// damage. A function whose result is a double however it is asked — acos, ln,
// sqrt — got `ok == false` for a decimal and returned NULL. Spark casts the
// decimal to a double and answers a number. So a pipeline computing over a
// money column got silent nulls here and numbers there, and the cross-engine
// harness could not see it, because it fed this side a float where it fed
// Spark a decimal literal.
//
// The cast therefore exists, and it is named rather than hidden inside the
// common accessor: a caller reaching for AsApproximate is saying that this
// particular answer is approximate whatever it is given, which is true of the
// trigonometric and logarithmic families and false of round, abs and their
// neighbours. Those should stay exact, and that they do not yet is recorded in
// testdata/conformance/known-divergences.json rather than left to be
// rediscovered.
func (v Value) AsApproximate() (float64, bool) {
	if !v.Null && v.Kind == KindDecimal {
		if v.Hi != 0 {
			return decimal.FloatWide(v.Unscaled(), v.Scale), true
		}
		return decimal.Float(v.I, v.Scale), true
	}

	return v.AsFloat()
}

// Field is one column of a frame's schema.
type Field struct {
	Name string
	Kind Kind
	// precision and scale describe a KindDecimal column: 11 and 2 for
	// decimal(11,2). Zero for every other kind. The scale is on the field
	// rather than the value because a column has one scale by definition —
	// which is also how Parquet, Iceberg and Arrow store it.
	//
	// Unexported deliberately. Five separate places rebuilt a field as
	// `Field{Name: x, Kind: k}` and dropped the scale, and each one rendered
	// a decimal column as its unscaled integer — 123.45 as 12345 — silently.
	// Another package cannot set these in a literal, so the only way to make
	// a decimal field is DecimalField, which cannot be called without them.
	// Copying a field still carries them, which is what every join relies on.
	precision int32
	scale     int32
	// Elem describes the element type of a KindList column. Nil for every
	// other kind; itself recursive, so list<list<string>> reads naturally.
	Elem *Field
	// Child describes a KindStruct's fields, positionally matched to the
	// column's children. Recursive for nested records.
	Child []Field
}

// Precision is a decimal field's total digits; zero for any other kind.
func (f Field) Precision() int32 { return f.precision }

// Scale is a decimal field's digits after the point; zero for any other kind.
func (f Field) Scale() int32 { return f.scale }

// DecimalField builds a decimal column's field.
//
// The only way to make one from outside this package, so a caller that rebuilds
// a field cannot forget the half of the type that says what the numbers mean.
// Precision beyond what an int64 holds is not rejected here: the readers check
// it against the data they are about to read and refuse with a message naming
// the table, which is more useful than a panic in a constructor.
func DecimalField(name string, precision, scale int32) Field {
	if precision < 1 || precision > decimal.MaxPrecision || scale < 0 || scale > precision {
		panic(fmt.Sprintf(
			"frame: decimal(%d,%d) is not a type: precision must be at least 1 "+
				"and scale between 0 and the precision", precision, scale))
	}

	return Field{Name: name, Kind: KindDecimal, precision: precision, scale: scale}
}

// Frame is a materialised result: a schema and its columns.
type Frame struct {
	Fields []Field
	cols   []*Column
	// n is the row count only for a frame with no columns at all, which a semi
	// join on a zero-column input would produce. Otherwise the columns are the
	// authority, so a half-appended row shows up as columns of unequal length
	// rather than as a row count that quietly disagrees with them.
	n int
}

// New builds an empty frame with the given schema.
func New(fields []Field) *Frame { return NewSized(fields, 0) }

// NewSized builds an empty frame with room for capacity rows. Sizing up front
// is worth doing on a join output: the columns are the largest allocation the
// engine makes, and growing them by doubling copies every cell again.
func NewSized(fields []Field, capacity int) *Frame {
	f := &Frame{Fields: fields}
	f.cols = make([]*Column, len(fields))
	for i, fl := range fields {
		f.cols[i] = NewColumnFor(fl, capacity)
	}
	return f
}

// Names returns the column names in order.
func (f *Frame) Names() []string {
	out := make([]string, len(f.Fields))
	for i, fl := range f.Fields {
		out[i] = fl.Name
	}
	return out
}

// Index finds a column by name, case-sensitively.
func (f *Frame) Index(name string) int {
	for i, fl := range f.Fields {
		if fl.Name == name {
			return i
		}
	}
	return -1
}

// NumRows is the row count.
func (f *Frame) NumRows() int {
	if len(f.cols) == 0 {
		return f.n
	}
	return f.cols[0].Len()
}

// NumCols is the column count.
func (f *Frame) NumCols() int { return len(f.cols) }

// Col exposes a column for the paths that work on storage directly.
func (f *Frame) Col(i int) *Column { return f.cols[i] }

// At materialises one cell.
func (f *Frame) At(r, c int) Value { return f.cols[c].At(r) }

// IsNull reports whether one cell is null, without materialising it.
func (f *Frame) IsNull(r, c int) bool { return f.cols[c].IsNull(r) }

// Row materialises row r as a fresh slice.
func (f *Frame) Row(r int) []Value { return f.RowInto(r, nil) }

// RowInto materialises row r into buf, reusing it when it is long enough.
// Operators that walk a whole frame should hold one buffer and pass it back in,
// which keeps the row view from costing an allocation per row.
func (f *Frame) RowInto(r int, buf []Value) []Value {
	if cap(buf) < len(f.cols) {
		buf = make([]Value, len(f.cols))
	}
	buf = buf[:len(f.cols)]
	for c, col := range f.cols {
		buf[c] = col.At(r)
	}
	return buf
}

// Rows iterates the frame a row at a time, yielding the row index and a
// materialised row.
//
// The row buffer is reused across iterations. That is what makes walking a
// frame cost one 80-byte row rather than one per row, and it is the reason a
// body that keeps its row past the iteration has to copy it — which every
// caller here does, because every one of them was already copying to append
// into an output frame.
func (f *Frame) Rows() iter.Seq2[int, []Value] {
	return func(yield func(int, []Value) bool) {
		buf := make([]Value, len(f.cols))
		n := f.NumRows()
		for i := 0; i < n; i++ {
			if !yield(i, f.RowInto(i, buf)) {
				return
			}
		}
	}
}

// AllRows materialises the whole frame as rows.
//
// This is the shape the tests and fixtures are written in, and it is the one
// call in the package that costs 80 bytes a cell — for a frame of any size it
// is the wrong thing to reach for, which is why the operators do not.
func (f *Frame) AllRows() [][]Value {
	out := make([][]Value, f.NumRows())
	for i := range out {
		out[i] = f.Row(i)
	}
	return out
}

// Append adds a row, checking arity so a malformed operator fails here rather
// than at write time.
func (f *Frame) Append(row []Value) error {
	if len(row) != len(f.Fields) {
		return fmt.Errorf("row has %d values, schema has %d columns", len(row), len(f.Fields))
	}
	for i, v := range row {
		f.cols[i].Append(v)
	}
	if len(f.cols) == 0 {
		f.n++
	}
	return nil
}

// SetRows replaces the frame's contents with the given rows.
func (f *Frame) SetRows(rows [][]Value) error {
	f.cols = make([]*Column, len(f.Fields))
	for i, fl := range f.Fields {
		// NewColumnFor, not NewColumn: the second takes a Kind and loses the
		// rest of the field, which for a decimal is its scale — and a decimal
		// column at scale zero renders the unscaled integer.
		f.cols[i] = NewColumnFor(fl, len(rows))
	}
	f.n = 0
	for _, r := range rows {
		if err := f.Append(r); err != nil {
			return err
		}
	}
	return nil
}

// AppendCells copies row r of src into this frame's columns starting at column
// `at`, taking either every column of src or the ones named in cols.
//
// This is how a join builds its output: cell to cell, with no Value in between
// and no per-row slice allocated. A row is complete once every column has been
// filled, which the caller arranges by covering [0, NumCols).
func (f *Frame) AppendCells(at int, src *Frame, r int, cols []int) {
	if cols == nil {
		for i, col := range src.cols {
			f.cols[at+i].AppendFrom(col, r)
		}
		return
	}
	for i, j := range cols {
		f.cols[at+i].AppendFrom(src.cols[j], r)
	}
}

// AppendNulls fills count columns from `at` with typed nulls, which is what
// pads the unmatched side of an outer join.
func (f *Frame) AppendNulls(at, count int) {
	for i := 0; i < count; i++ {
		f.cols[at+i].AppendNull()
	}
}

// AppendValueAt appends one value to one column, for the outer-join case that
// carries a key value across into the other side's key column.
func (f *Frame) AppendValueAt(c int, v Value) { f.cols[c].Append(v) }

// NullRow builds a row of typed nulls matching this frame's schema.
func (f *Frame) NullRow() []Value {
	row := make([]Value, len(f.Fields))
	for i, fl := range f.Fields {
		row[i] = NullOf(fl.Kind)
	}
	return row
}

// Data exposes every column's storage for an encoder.
func (f *Frame) Data() []ColumnData {
	out := make([]ColumnData, len(f.cols))
	for i, c := range f.cols {
		out[i] = c.Data()
	}
	return out
}

// FromData rebuilds a frame from decoded column storage.
func FromData(fields []Field, data []ColumnData) (*Frame, error) {
	if len(data) != len(fields) {
		return nil, fmt.Errorf("%d columns for a %d-column schema", len(data), len(fields))
	}
	f := &Frame{Fields: fields, cols: make([]*Column, len(data))}
	for i, d := range data {
		c, err := ColumnFromData(d)
		if err != nil {
			return nil, fmt.Errorf("column %d (%s): %w", i, fields[i].Name, err)
		}
		// The schema is authoritative over the data it describes. Column data
		// written before it carried a scale, or built by a caller by hand,
		// would otherwise rebuild a decimal at scale zero — which is how a
		// spilled join stopped matching its own keys.
		if fields[i].Kind == KindDecimal {
			c.scale = fields[i].scale
			c.prec = fields[i].precision
		}
		f.cols[i] = c
	}
	if !f.Consistent() {
		return nil, fmt.Errorf("columns hold different numbers of cells")
	}
	if len(f.cols) == 0 {
		f.n = 0
	}
	return f, nil
}

// Bytes is what the frame retains, which is what the memory budget is spent on.
func (f *Frame) Bytes() int64 {
	var n int64
	for _, c := range f.cols {
		n += c.Bytes()
	}
	return n
}

// Consistent reports whether every column holds the same number of cells. An
// operator that filled some of a row and not the rest is the failure this
// catches; the tests assert it after every path that builds a frame column-wise.
func (f *Frame) Consistent() bool {
	for _, c := range f.cols {
		if c.Len() != f.cols[0].Len() {
			return false
		}
	}
	return true
}

// CloneEmpty builds a frame with the same schema and no rows, sized for
// capacity.
func (f *Frame) CloneEmpty(capacity int) *Frame {
	return NewSized(append([]Field{}, f.Fields...), capacity)
}

// Clone returns a frame with the given schema over this frame's data, without
// copying any of it.
//
// Columns are append-only, so the clone takes a view of each one whose capacity
// is clipped to its length: reading is shared, and an append to either frame
// allocates rather than writing into storage the other can see. That turns a
// passthrough — one input, no second side, possibly renamed columns — from a
// full copy of the data into a handful of slice headers.
func (f *Frame) Clone(fields []Field) *Frame {
	out := &Frame{Fields: fields, n: f.n}
	out.cols = make([]*Column, len(f.cols))
	for i, c := range f.cols {
		out.cols[i] = c.View()
	}
	return out
}
