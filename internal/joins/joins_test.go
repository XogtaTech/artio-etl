package joins

import (
	"testing"
	"time"

	"github.com/xogtatech/etl-engine-go/internal/frame"
)

// The fixtures below are the e2e fixture rows, by hand. Five orders and five
// customers, where the interesting rows are order 13 (customer 9, who does not
// exist) and order 14 (a null customer). The expected counts are the answer key
// from the manual testing guide, §3.
func orders() *frame.Frame {
	f := frame.New([]frame.Field{
		{Name: "order_id", Kind: frame.KindInt},
		{Name: "cust_id", Kind: frame.KindInt},
		{Name: "amount_cents", Kind: frame.KindInt},
	})
	mustSet(f, [][]frame.Value{
		{frame.Int(10), frame.Int(1), frame.Int(250)},
		{frame.Int(11), frame.Int(2), frame.Int(175)},
		{frame.Int(12), frame.Int(3), frame.Int(990)},
		{frame.Int(13), frame.Int(9), frame.Int(40)},                // orphan
		{frame.Int(14), frame.NullOf(frame.KindInt), frame.Int(15)}, // null key
	})
	return f
}

func customers() *frame.Frame {
	f := frame.New([]frame.Field{
		{Name: "cust_id", Kind: frame.KindInt},
		{Name: "email", Kind: frame.KindString},
		{Name: "region", Kind: frame.KindString},
	})
	mustSet(f, [][]frame.Value{
		{frame.Int(1), frame.Str("ada@example.com"), frame.Str("US")},
		{frame.Int(2), frame.Str("bo@example.com"), frame.Str("US")},
		{frame.Int(3), frame.Str("cy@example.com"), frame.Str("EU")},
		{frame.Int(4), frame.NullOf(frame.KindString), frame.Str("EU")}, // null email
		{frame.Int(5), frame.Str("eve@example.com"), frame.Str("APAC")},
	})
	return f
}

func run(t *testing.T, typ Type) *frame.Frame {
	t.Helper()
	res, err := Execute(orders(), customers(), Spec{
		Type:      typ,
		LeftKeys:  []string{"cust_id"},
		RightKeys: []string{"cust_id"},
	})
	if err != nil {
		t.Fatalf("%s join: %v", typ, err)
	}
	return res.Frame
}

func TestJoinRowCountsMatchTheAnswerKey(t *testing.T) {
	// Straight from the guide's table: the count each join type must produce
	// against these exact rows.
	want := map[Type]int{
		Inner: 3, // only the matched orders
		Left:  5, // every order, two with null customer columns
		Right: 5, // every customer; 4 and 5 have no order
		Full:  7, // the union of both outer sides
		Semi:  3, // matched orders, no right-hand columns
		Anti:  2, // orders 13 and 14, the orphans
	}
	for typ, expected := range want {
		got := run(t, typ).NumRows()
		if got != expected {
			t.Errorf("%s join: got %d rows, want %d", typ, got, expected)
		}
	}
}

func TestCrossJoinIsTheCartesianProduct(t *testing.T) {
	// Both sides carry cust_id and there is no key to collapse it, so the join
	// must refuse until an alias resolves the collision.
	_, err := Execute(orders(), customers(), Spec{Type: Cross})
	if err == nil {
		t.Fatal("cross join with a duplicated column name should be refused")
	}

	res, err := Execute(orders(), customers(), Spec{
		Type:    Cross,
		Aliases: map[string]string{"cust_id": "o_cust_id"},
	})
	if err != nil {
		t.Fatalf("aliased cross join: %v", err)
	}
	if got := res.Frame.NumRows(); got != 25 {
		t.Errorf("cross join: got %d rows, want 25", got)
	}
}

func TestANullKeyNeverMatches(t *testing.T) {
	// Order 14's customer is null. It must be absent from the inner join and
	// present in the anti join — the same rule seen from both sides.
	inner := run(t, Inner)
	idx := inner.Index("order_id")
	for _, row := range inner.Rows() {
		if row[idx].I == 14 {
			t.Fatal("inner join matched a null key")
		}
	}

	anti := run(t, Anti)
	seen := map[int64]bool{}
	for _, row := range anti.Rows() {
		seen[row[anti.Index("order_id")].I] = true
	}
	if !seen[13] || !seen[14] {
		t.Errorf("anti join should hold orders 13 and 14, got %v", seen)
	}
}

// A composite key is length-prefixed per component (frame.WriteKeyPart),
// because a bare delimiter cannot tell ("a", "b\x1fc") from ("a\x1fb", "c") —
// and two tuples that read as one key join as one row, silently.
func TestACompositeKeyDoesNotCollideOnTheDelimiter(t *testing.T) {
	left := frame.New([]frame.Field{
		{Name: "k1", Kind: frame.KindString},
		{Name: "k2", Kind: frame.KindString},
	})
	mustSet(left, [][]frame.Value{
		{frame.Str("a"), frame.Str("b\x1fc")},
		{frame.Str("x"), frame.Str("y")},
	})
	right := frame.New([]frame.Field{
		{Name: "k1", Kind: frame.KindString},
		{Name: "k2", Kind: frame.KindString},
	})
	mustSet(right, [][]frame.Value{
		{frame.Str("a\x1fb"), frame.Str("c")}, // collides on a bare-delimiter encoding
		{frame.Str("x"), frame.Str("y")},      // the one real match
	})
	res, err := Execute(left, right, Spec{
		Type:      Inner,
		LeftKeys:  []string{"k1", "k2"},
		RightKeys: []string{"k1", "k2"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := res.Frame.NumRows(); got != 1 {
		t.Fatalf("inner join produced %d rows, want 1: two distinct tuples read as one key", got)
	}
}

func TestSemiAndAntiDropRightHandColumns(t *testing.T) {
	for _, typ := range []Type{Semi, Anti} {
		f := run(t, typ)
		if f.Index("email") != -1 || f.Index("region") != -1 {
			t.Errorf("%s join leaked right-hand columns: %v", typ, f.Names())
		}
		if len(f.Fields) != 3 {
			t.Errorf("%s join: got %d columns, want the left side's 3", typ, len(f.Fields))
		}
	}
}

func TestOuterJoinsPadWithTypedNulls(t *testing.T) {
	left := run(t, Left)
	email := left.Index("email")
	var padded int
	for _, row := range left.Rows() {
		id := row[left.Index("order_id")].I
		if id == 13 || id == 14 {
			if !row[email].Null {
				t.Errorf("order %d should have a null email after a left join", id)
			}
			if row[email].Kind != frame.KindString {
				t.Errorf("order %d: padding lost the column's type", id)
			}
			padded++
		}
	}
	if padded != 2 {
		t.Errorf("expected 2 unmatched orders, saw %d", padded)
	}
}

func TestFullJoinCarriesTheKeyFromBothSides(t *testing.T) {
	full := run(t, Full)
	key := full.Index("cust_id")
	seen := map[int64]bool{}
	var nulls int
	for _, row := range full.Rows() {
		if row[key].Null {
			nulls++
			continue
		}
		seen[row[key].I] = true
	}
	// Customers 4 and 5 have no order, so they arrive from the right side and
	// must still carry their key rather than a null.
	for _, id := range []int64{4, 5} {
		if !seen[id] {
			t.Errorf("full join lost the key for unmatched customer %d", id)
		}
	}
	// Order 14's null customer stays null.
	if nulls != 1 {
		t.Errorf("expected exactly one null key row, got %d", nulls)
	}
}

func TestMissingJoinColumnIsATypedError(t *testing.T) {
	_, err := Execute(orders(), customers(), Spec{
		Type:      Inner,
		LeftKeys:  []string{"nope"},
		RightKeys: []string{"cust_id"},
	})
	if err == nil {
		t.Fatal("expected an error for a missing join column")
	}
	if got := err.Error(); got[:17] != "COLUMN_NOT_FOUND:" {
		t.Errorf("want a COLUMN_NOT_FOUND error, got %q", got)
	}
}

// mustSet loads a fixture into a frame.
//
// A frame stores columns, so rows are handed to it rather than assigned into
// it. A fixture whose rows do not match its schema is a broken test rather than
// a failing one, and most of these fixtures are built outside a test function
// where there is no *testing.T to report to, so it panics.
func mustSet(f *frame.Frame, rows [][]frame.Value) *frame.Frame {
	if err := f.SetRows(rows); err != nil {
		panic(err)
	}
	return f
}

// The two key representations have to be interchangeable. They are chosen by
// looking at the schema, so a pipeline's answer would otherwise depend on the
// column type it happened to join on rather than on the data.
func TestThePackedAndRenderedKeyPathsAgree(t *testing.T) {
	l, r := bigSides(60_000)
	lIdx, rIdx := []int{l.Index("key")}, []int{r.Index("key")}

	if !canPack(l, r, lIdx, rIdx) {
		t.Fatal("an int key on both sides should take the packed path")
	}
	packedL := func() keyFn[int64] { return bindPacked(l, lIdx) }
	packedR := func() keyFn[int64] { return bindPacked(r, rIdx) }
	renderedL := func() keyFn[string] { return bindString(l, lIdx) }
	renderedR := func() keyFn[string] { return bindString(r, rIdx) }

	for _, typ := range []Type{Inner, Left, Full, Right} {
		spec := Spec{Type: typ, LeftKeys: []string{"key"}, RightKeys: []string{"key"}}
		var packed, rendered *Result
		var err error
		if typ == Right {
			packed, err = rightJoinOn(l, r, packedL(), packedR(), lIdx, rIdx, spec)
			if err != nil {
				t.Fatal(err)
			}
			rendered, err = rightJoinOn(l, r, renderedL(), renderedR(), lIdx, rIdx, spec)
		} else {
			packed, err = hashJoinOn(l, r, packedL(), packedR(), lIdx, rIdx, spec)
			if err != nil {
				t.Fatal(err)
			}
			rendered, err = hashJoinOn(l, r, renderedL(), renderedR(), lIdx, rIdx, spec)
		}
		if err != nil {
			t.Fatal(err)
		}
		sameFrame(t, packed.Frame, rendered.Frame, string(typ)+" packed vs rendered")
	}

	for _, typ := range []Type{Semi, Anti} {
		spec := Spec{Type: typ, LeftKeys: []string{"key"}, RightKeys: []string{"key"}}
		packed, err := semiAntiOn(l, r, packedL(), packedR(), spec)
		if err != nil {
			t.Fatal(err)
		}
		rendered, err := semiAntiOn(l, r, renderedL(), renderedR(), spec)
		if err != nil {
			t.Fatal(err)
		}
		sameFrame(t, packed.Frame, rendered.Frame, string(typ)+" packed vs rendered")
	}
}

// Which kinds qualify is a correctness question, not a tuning one: a kind whose
// packed form is not one-to-one with its rendered key would match different
// rows on the fast path.
func TestOnlyKindsWithAOneToOnePackingTakeTheFastPath(t *testing.T) {
	cases := []struct {
		kind frame.Kind
		want bool
	}{
		{frame.KindInt, true},
		{frame.KindTimestamp, true},
		{frame.KindBool, true},
		{frame.KindFloat, false},  // every NaN bit pattern renders as "NaN"
		{frame.KindDate, false},   // the key is the calendar day, not the instant
		{frame.KindString, false}, // no packed form
	}
	for _, c := range cases {
		l := frame.NewSized([]frame.Field{{Name: "key", Kind: c.kind}}, 1)
		l.Col(0).AppendNull()
		r := frame.NewSized([]frame.Field{{Name: "key", Kind: c.kind}}, 1)
		r.Col(0).AppendNull()
		if got := canPack(l, r, []int{0}, []int{0}); got != c.want {
			t.Errorf("%v: packed path = %v, want %v", c.kind, got, c.want)
		}
	}

	// Sides that disagree cannot share a packing, because equal packed values
	// would be different rendered keys.
	l := frame.NewSized([]frame.Field{{Name: "key", Kind: frame.KindInt}}, 1)
	l.Col(0).Append(frame.Int(0))
	r := frame.NewSized([]frame.Field{{Name: "key", Kind: frame.KindTimestamp}}, 1)
	r.Col(0).Append(frame.Time(time.UnixMicro(0).UTC()))
	if canPack(l, r, []int{0}, []int{0}) {
		t.Error("an int key and a timestamp key took a shared packed path")
	}

	// A composite key has no single column to pack.
	l2 := frame.NewSized([]frame.Field{
		{Name: "a", Kind: frame.KindInt}, {Name: "b", Kind: frame.KindInt}}, 1)
	l2.Col(0).Append(frame.Int(1))
	l2.Col(1).Append(frame.Int(2))
	if canPack(l2, l2, []int{0, 1}, []int{0, 1}) {
		t.Error("a two-column key took the packed path")
	}
}

// The reason a date key is excluded, as behaviour rather than as a comment: a
// date is a calendar day, so two instants inside one day are the same key. The
// packed microseconds are not, and a date join that took the fast path would
// stop matching.
func TestADateKeyMatchesAcrossTheSameDay(t *testing.T) {
	morning := time.Date(2026, 8, 11, 9, 0, 0, 0, time.UTC)
	evening := time.Date(2026, 8, 11, 17, 30, 0, 0, time.UTC)

	l := frame.NewSized([]frame.Field{{Name: "day", Kind: frame.KindDate}}, 1)
	l.Col(0).Append(frame.Date(morning))
	r := frame.NewSized([]frame.Field{
		{Name: "day", Kind: frame.KindDate},
		{Name: "label", Kind: frame.KindString},
	}, 1)
	r.Col(0).Append(frame.Date(evening))
	r.Col(1).Append(frame.Str("same day"))

	res, err := Execute(l, r, Spec{
		Type: Inner, LeftKeys: []string{"day"}, RightKeys: []string{"day"}, Workers: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.Frame.NumRows() != 1 {
		t.Fatalf("a date join matched %d rows, want 1 — two instants on one day are one date",
			res.Frame.NumRows())
	}
}
