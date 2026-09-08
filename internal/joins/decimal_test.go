package joins

import (
	"testing"

	"github.com/xogtatech/snook-etl/internal/frame"
)

// Joins move values rather than reinterpreting them, so a decimal should cross
// one untouched. "Should" is what missed three sites in the Iceberg reader, so
// this checks rather than reasons: a decimal join key, a decimal payload, and
// an outer join that has to invent a null for one.
func ledger() *frame.Frame {
	f := frame.New([]frame.Field{
		{Name: "rate_id", Kind: frame.KindDecimal, Precision: 9, Scale: 4},
		{Name: "amount", Kind: frame.KindDecimal, Precision: 11, Scale: 2},
	})
	mustSet(f, [][]frame.Value{
		{frame.Decimal(10000, 4), frame.Decimal(12345, 2)}, // 1.0000 | 123.45
		{frame.Decimal(20000, 4), frame.Decimal(1, 2)},     // 2.0000 | 0.01
		{frame.Decimal(90000, 4), frame.Decimal(807, 2)},   // 9.0000 | 8.07 — no match
	})

	return f
}

func rates() *frame.Frame {
	f := frame.New([]frame.Field{
		{Name: "rate_id", Kind: frame.KindDecimal, Precision: 9, Scale: 4},
		{Name: "label", Kind: frame.KindString},
	})
	mustSet(f, [][]frame.Value{
		{frame.Decimal(10000, 4), frame.Str("standard")},
		{frame.Decimal(20000, 4), frame.Str("premium")},
	})

	return f
}

func TestADecimalJoinKeyMatchesAndTheColumnsStayExact(t *testing.T) {
	res, err := Execute(ledger(), rates(), Spec{
		Type: Inner, LeftKeys: []string{"rate_id"}, RightKeys: []string{"rate_id"},
	})
	if err != nil {
		t.Fatalf("join: %v", err)
	}
	out := res.Frame
	if out.NumRows() != 2 {
		t.Fatalf("rows = %d, want 2 — the decimal keys did not match", out.NumRows())
	}

	// The schema keeps precision and scale. Dropped, the column is rebuilt at
	// scale zero and renders the unscaled integer: 123.45 as 12345.
	for _, want := range []struct {
		name             string
		precision, scale int32
	}{{"rate_id", 9, 4}, {"amount", 11, 2}} {
		i := indexOf(out, want.name)
		if i < 0 {
			t.Fatalf("%s is missing from the join output", want.name)
		}
		got := out.Fields[i]
		if got.Kind != frame.KindDecimal || got.Precision != want.precision || got.Scale != want.scale {
			t.Errorf("%s = %v(%d,%d), want decimal(%d,%d)",
				want.name, got.Kind, got.Precision, got.Scale, want.precision, want.scale)
		}
	}

	amounts := indexOf(out, "amount")
	for i, want := range []string{"123.45", "0.01"} {
		cell := out.Col(amounts).At(i)
		if cell.Kind != frame.KindDecimal || cell.String() != want {
			t.Errorf("row %d amount = %s (%v), want %s as a decimal", i, cell.String(), cell.Kind, want)
		}
	}
}

// A left join invents a null for the unmatched side. A decimal null has to
// carry its kind, or the column it lands in widens and the next reader gets
// something other than a decimal.
func TestAnUnmatchedDecimalRowKeepsItsColumnDecimal(t *testing.T) {
	res, err := Execute(ledger(), rates(), Spec{
		Type: Left, LeftKeys: []string{"rate_id"}, RightKeys: []string{"rate_id"},
	})
	if err != nil {
		t.Fatalf("join: %v", err)
	}
	out := res.Frame
	if out.NumRows() != 3 {
		t.Fatalf("rows = %d, want 3", out.NumRows())
	}

	amounts := indexOf(out, "amount")
	var seen []string
	for i := 0; i < out.NumRows(); i++ {
		cell := out.Col(amounts).At(i)
		if cell.Kind != frame.KindDecimal {
			t.Errorf("row %d amount is %v, not a decimal", i, cell.Kind)
		}
		seen = append(seen, cell.String())
	}
	// 8.07 is the unmatched row; it is still carried, and still exact.
	if len(seen) != 3 || seen[2] != "8.07" {
		t.Fatalf("amounts = %v, want the unmatched 8.07 carried through", seen)
	}
}

// Two spellings of one number must not be two keys. 1.0000 at scale 4 and
// 1.00 at scale 2 are the same rate, and a join that treats them as different
// silently drops rows.
func TestKeysAtDifferentScalesAreTheSameKey(t *testing.T) {
	left := frame.New([]frame.Field{{Name: "rate_id", Kind: frame.KindDecimal, Precision: 9, Scale: 4}})
	mustSet(left, [][]frame.Value{{frame.Decimal(10000, 4)}})
	right := frame.New([]frame.Field{
		{Name: "rate_id", Kind: frame.KindDecimal, Precision: 9, Scale: 2},
		{Name: "label", Kind: frame.KindString},
	})
	mustSet(right, [][]frame.Value{{frame.Decimal(100, 2), frame.Str("standard")}})

	res, err := Execute(left, right, Spec{
		Type: Inner, LeftKeys: []string{"rate_id"}, RightKeys: []string{"rate_id"},
	})
	if err != nil {
		t.Fatalf("join: %v", err)
	}
	if got := res.Frame.NumRows(); got != 1 {
		t.Errorf("rows = %d, want 1: 1.0000 and 1.00 are the same rate", got)
	}
}

func indexOf(f *frame.Frame, name string) int {
	for i, fl := range f.Fields {
		if fl.Name == name {
			return i
		}
	}

	return -1
}
