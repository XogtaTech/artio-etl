package frame

import (
	"testing"
	"time"
)

// The spill encoding, over every kind rather than every kind someone remembered.
//
// A column goes to disk as ColumnData and comes back through ColumnFromData,
// and that round trip is where a type gets quietly lost: the frame in memory is
// right, the spilled copy is not, and the two only differ when the run was big
// enough to spill. KindDecimal was exactly this — the encoding carried the
// unscaled integers and not the scale, so a spilled decimal came back as a
// number a hundred times too small, and the reason nothing caught it is that
// the round-trip tests were one per kind, written by whoever added the kind.
//
// So this one is driven off the enum. A kind added without a sample here fails
// before it can be shipped without a round trip.

// kindSample builds a column of one kind, with a null in it.
//
// The column is built here rather than assembled from a list of Values because
// a nested value is a view onto the column that holds it — replaying one into
// a second column does not carry its children — and because the null belongs
// in the sample: the encoding carries the null mask separately from the
// values, and a kind whose mask is dropped comes back as a column of zeros
// rather than as an error.
//
// Everything with structure is here: a decimal carries a scale, a list and a
// map carry offsets and children, a struct carries its field names, and each
// of those is something the encoding has to put back.
func kindSample(t *testing.T, k Kind) *Column {
	t.Helper()
	scalar := func(f Field, vals ...Value) *Column {
		c := NewColumnFor(f, len(vals)+1)
		for _, v := range vals {
			c.Append(v)
		}
		c.Append(NullOf(f.Kind))

		return c
	}
	switch k {
	case KindString:
		return scalar(Field{Name: "c", Kind: k}, Str(""), Str("a"), Str("a longer one"))
	case KindInt:
		return scalar(Field{Name: "c", Kind: k}, Int(0), Int(-1), Int(1<<40))
	case KindFloat:
		return scalar(Field{Name: "c", Kind: k}, Float(0), Float(-1.5), Float(1e300))
	case KindBool:
		return scalar(Field{Name: "c", Kind: k}, Bool(false), Bool(true), Bool(true))
	case KindDate:
		d := time.Date(2026, 9, 8, 0, 0, 0, 0, time.UTC)
		return scalar(Field{Name: "c", Kind: k}, Date(d), Date(d.AddDate(0, 0, 1)), Date(d.AddDate(1, 0, 0)))
	case KindTimestamp:
		return scalar(Field{Name: "c", Kind: k}, Time(time.UnixMicro(0).UTC()),
			Time(time.UnixMicro(1).UTC()), Time(time.UnixMicro(1<<40).UTC()))
	case KindDecimal:
		// The scale is the part that was lost.
		return scalar(DecimalField("c", 18, 2), Decimal(0, 2), Decimal(12345, 2), Decimal(-1, 2))
	case KindList:
		c := NewColumnFor(Field{Name: "c", Kind: KindList, Elem: &Field{Kind: KindInt}}, 4)
		c.AppendList([]Value{Int(1), Int(2)})
		c.AppendList(nil)
		c.AppendList([]Value{Int(3)})
		c.Append(NullOf(KindList))

		return c
	case KindStruct:
		c := NewColumnFor(Field{Name: "c", Kind: KindStruct, Child: []Field{
			{Name: "a", Kind: KindString}, {Name: "b", Kind: KindInt}}}, 3)
		c.AppendStruct([]Value{Str("x"), Int(1)})
		c.AppendStruct([]Value{Str("y"), Int(2)})
		c.Append(NullOf(KindStruct))

		return c
	case KindMap:
		c := NewColumnFor(Field{Name: "c", Kind: KindMap, Elem: &Field{Kind: KindStruct, Child: []Field{
			{Name: "key", Kind: KindString}, {Name: "value", Kind: KindInt}}}}, 3)
		c.AppendMap([]Value{Str("a"), Str("b")}, []Value{Int(1), Int(2)})
		c.AppendMap(nil, nil)
		c.Append(NullOf(KindMap))

		return c
	}
	t.Fatalf("kind %d (%s) has no sample: it was added without a spill round trip", k, k)

	return nil
}

func TestEveryKindSurvivesTheSpillEncoding(t *testing.T) {
	for k := Kind(0); k < kindCount; k++ {
		t.Run(k.String(), func(t *testing.T) {
			col := kindSample(t, k)

			back, err := ColumnFromData(col.Data())
			if err != nil {
				t.Fatalf("decode: %v", err)
			}
			if back.Len() != col.Len() {
				t.Fatalf("came back with %d rows, went in with %d", back.Len(), col.Len())
			}
			if back.Kind() != col.Kind() {
				t.Fatalf("came back as %s, went in as %s", back.Kind(), col.Kind())
			}
			for i := 0; i < col.Len(); i++ {
				a, b := col.At(i), back.At(i)
				if a.Null != b.Null {
					t.Fatalf("row %d: null=%v came back null=%v", i, a.Null, b.Null)
				}
				if a.Null {
					continue
				}
				if a.String() != b.String() {
					t.Errorf("row %d: %q came back %q", i, a.String(), b.String())
				}
				// Rendering equal is not the same as being equal: a decimal
				// that lost its scale renders differently, but one that lost it
				// in both directions would not. The key bytes are what a join
				// matches on, so they have to survive too — for the kinds that
				// have a key. A list, struct or map has no packed key form and
				// is never a join key.
				switch k {
				case KindList, KindStruct, KindMap:
				default:
					if keyOf(t, a) != keyOf(t, b) {
						t.Errorf("row %d: key %q came back %q", i, keyOf(t, a), keyOf(t, b))
					}
				}
			}
		})
	}
}

// The numbers themselves are part of the format.
//
// Kind is an iota, and its value is what a spilled column carries to say what
// it holds. The comment on KindDecimal says it was appended rather than put in
// its natural place beside KindFloat for exactly this reason — renumbering
// changes what every stored number means. That was a rule in a comment, which
// is a rule until somebody tidies the enum. It is now a rule that fails.
func TestTheKindNumbersAreTheFormat(t *testing.T) {
	for name, want := range map[Kind]int{
		KindString: 0, KindInt: 1, KindFloat: 2, KindBool: 3, KindDate: 4,
		KindTimestamp: 5, KindList: 6, KindStruct: 7, KindMap: 8, KindDecimal: 9,
	} {
		if int(name) != want {
			t.Errorf("%s is %d and was %d: a spilled column carries this number, "+
				"and changing it changes what every stored column claims to hold",
				name, int(name), want)
		}
	}
	if int(kindCount) != 10 {
		t.Errorf("there are %d kinds and this test knows 10: a kind was added without "+
			"being given a number here, or without a spill sample", int(kindCount))
	}
}
