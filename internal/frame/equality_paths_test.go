package frame

import (
	"strings"
	"testing"
	"time"
)

// One value, two definitions of equality, and they have to agree.
//
// The engine says "these two values are the same" in two places. compareKey
// answers it for a lookup inside a cell — which entry of a map a key names.
// Column.WriteKey answers it for everything that groups or matches: a join
// picks the rows whose key bytes are equal, and a spilled join partitions by
// those same bytes before it matches, so the bytes ARE the join.
//
// Two definitions of one thing drift, and the drift is silent. The decimal
// type had exactly this: compareKey read a decimal through its scale while
// WriteKey compared the unscaled integer, so 1.0000 and 1.00 were equal to one
// and different to the other, and a join dropped every row whose sides had
// been written at different scales. That case was fixed by hand. This test is
// the general form of the same question, asked of every kind rather than the
// one that was already known to be wrong.
//
// It found two more the day it was written. See the temporal and nested cases.
// equalitySample is one value and the number it stands for. Two samples with the same
// group are the same value spelled two ways and must compare equal under both
// definitions; samples with different groups must compare unequal under both.
//
// The groups are written by hand on purpose. Comparing the two definitions
// only to each other would pass whenever both are wrong in the same direction,
// which is not a hypothetical: the string branch they both used to fall
// through to answers "equal" to everything.
type equalitySample struct {
	v     Value
	group int
}

func kindSamples() map[Kind][]equalitySample {
	day := func(y int, m time.Month, d int) time.Time {
		return time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
	}
	return map[Kind][]equalitySample{
		KindString: {{Str(""), 0}, {Str("a"), 1}, {Str("b"), 2}, {Str("aa"), 3}},
		KindInt:    {{Int(0), 0}, {Int(1), 1}, {Int(-1), 2}, {Int(1 << 40), 3}},
		KindFloat:  {{Float(0), 0}, {Float(1), 1}, {Float(-1), 2}, {Float(1.5), 3}},
		KindBool:   {{Bool(false), 0}, {Bool(true), 1}},
		// 1.00 and 1.0000 are one number written at two scales — the case that
		// was already known to be wrong, kept here so a regression shows.
		KindDecimal: {{Decimal(0, 2), 0}, {Decimal(100, 2), 1}, {Decimal(10000, 4), 1}, {Decimal(150, 2), 2}},
		KindDate: {{Date(day(2026, 1, 1)), 0}, {Date(day(2026, 1, 2)), 1},
			{Date(day(2099, 12, 31)), 2}},
		KindTimestamp: {{Time(time.UnixMicro(0).UTC()), 0}, {Time(time.UnixMicro(1).UTC()), 1},
			{Time(time.UnixMicro(1 << 40).UTC()), 2}},
	}
}

// keyOf is the join's definition of a value: the bytes a one-column key
// produces, through a real column so the packed form is what is read.
func keyOf(t *testing.T, v Value) string {
	t.Helper()
	f := Field{Name: "k", Kind: v.Kind}
	if v.Kind == KindDecimal {
		f = DecimalField("k", 18, v.Scale)
	}
	col := NewColumnFor(f, 1)
	col.Append(v)
	var b strings.Builder
	if !col.WriteKey(&b, 0) {
		t.Fatalf("%v produced no key", v)
	}

	return b.String()
}

func TestBothDefinitionsOfEqualityMatchTheValues(t *testing.T) {
	for kind, samples := range kindSamples() {
		for _, a := range samples {
			for _, b := range samples {
				want := a.group == b.group
				if got := compareKey(a.v, b.v); got != want {
					t.Errorf("%v: compareKey(%s, %s) = %v, want %v",
						kind, a.v.String(), b.v.String(), got, want)
				}
				if got := keyOf(t, a.v) == keyOf(t, b.v); got != want {
					t.Errorf("%v: the join key makes %s and %s equal=%v, want %v (%q vs %q)",
						kind, a.v.String(), b.v.String(), got,
						want, keyOf(t, a.v), keyOf(t, b.v))
				}
			}
		}
	}
}

// A map keyed by anything must answer for the entry that key names, not for
// whichever entry happens to be first.
//
// Both places that render a map — the JSON a target writes and Value.String —
// walked the entries by position and then looked each key up again, so a
// compareKey that answered "equal" too readily gave every key the first
// entry's value. A map of three dates was written as three keys all carrying
// the first one's value: no error, no missing row, just the wrong numbers.
func TestAMapAnswersForTheKeyItWasAsked(t *testing.T) {
	for _, keys := range [][]Value{
		{Str("a"), Str("b"), Str("c")},
		{Int(1), Int(2), Int(3)},
		{Date(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)),
			Date(time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)),
			Date(time.Date(2026, 1, 3, 0, 0, 0, 0, time.UTC))},
		{Time(time.UnixMicro(10).UTC()), Time(time.UnixMicro(20).UTC()), Time(time.UnixMicro(30).UTC())},
	} {
		cell := mapCell(t, keys, []Value{Int(100), Int(200), Int(300)})
		for i, k := range keys {
			got, ok := cell.MapGet(k)
			if !ok {
				t.Errorf("%v: key %s is not in the map", k.Kind, k.String())
				continue
			}
			if want := int64(100 * (i + 1)); got.I != want {
				t.Errorf("%v: map[%s] = %d, want %d — the lookup answered for another entry",
					k.Kind, k.String(), got.I, want)
			}
		}
	}
}

// mapCell builds a one-row map column and returns its cell.
func mapCell(t *testing.T, keys, values []Value) Value {
	t.Helper()
	c := NewColumnFor(Field{Kind: KindMap, Elem: &Field{Kind: KindStruct, Child: []Field{
		{Name: "key", Kind: keys[0].Kind},
		{Name: "value", Kind: values[0].Kind},
	}}}, 1)
	c.AppendMap(keys, values)
	return c.At(0)
}

// Nested values were the third case of the same failure: a list, a struct and
// a map all carry their contents behind a pointer and nothing in S, so the
// string branch made every list equal to every other list.
//
// It is narrower than the temporal one — a map keyed by a list is exotic where
// a map keyed by a date is not — but it is the same defect, and leaving two of
// three fixed would have left the next reader of compareKey believing the
// string branch is a sensible default. It is not: it is only ever right for a
// kind whose whole value is in S.
func TestNestedValuesAreComparedByTheirContents(t *testing.T) {
	list := func(vals ...Value) Value {
		c := NewColumnFor(Field{Kind: KindList, Elem: &Field{Kind: KindInt}}, 1)
		c.AppendList(vals)
		return c.At(0)
	}
	a, b, aAgain := list(Int(1), Int(2)), list(Int(1), Int(3)), list(Int(1), Int(2))

	if !compareKey(a, aAgain) {
		t.Error("two lists with the same contents are not equal")
	}
	if compareKey(a, b) {
		t.Error("[1,2] and [1,3] compare equal")
	}
	if compareKey(a, list(Int(1))) {
		t.Error("[1,2] and [1] compare equal")
	}
	if compareKey(a, list()) {
		t.Error("[1,2] and the empty list compare equal")
	}
}

// A map renders the value each key was stored with. The lookup is fixed above,
// and the rendering no longer depends on it at all — it walks entries by
// position — so this holds either way and says so.
func TestRenderingAMapKeepsEachKeyWithItsOwnValue(t *testing.T) {
	keys := []Value{
		Date(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)),
		Date(time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)),
	}
	cell := mapCell(t, keys, []Value{Int(100), Int(200)})
	got := cell.String()
	if !strings.Contains(got, `"2026-01-01":100`) || !strings.Contains(got, `"2026-01-02":200`) {
		t.Errorf("map rendered as %s, want each date carrying its own value", got)
	}
}
