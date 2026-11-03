package predicate

import (
	"fmt"
	"testing"

	"github.com/xogtatech/snook-etl/internal/frame"
)

// SQL's three-valued logic: a comparison with a null is unknown, NOT unknown
// is unknown, and a row is kept only when the filter is true. Both the row
// path and the column path must give the same, table-derived answers.
func TestThreeValuedLogic(t *testing.T) {
	f := frame.NewSized([]frame.Field{
		{Name: "i", Kind: frame.KindInt},
		{Name: "f", Kind: frame.KindFloat},
		{Name: "s", Kind: frame.KindString},
	}, 6)
	type row struct {
		i    *int64
		f    float64
		fNul bool
		s    *string
	}
	i64 := func(v int64) *int64 { return &v }
	str := func(v string) *string { return &v }
	rows := []row{
		{i64(5), 0.5, false, str("x")}, // 0
		{i64(-3), 2, false, str("y")},  // 1
		{nil, 0, false, str("z")},      // 2
		{nil, 5, false, nil},           // 3
		{i64(7), 0, true, nil},         // 4
		{i64(0), 0.5, false, nil},      // 5
	}
	for _, r := range rows {
		if r.i == nil {
			f.Col(0).AppendNull()
		} else {
			f.Col(0).Append(frame.Int(*r.i))
		}
		if r.fNul {
			f.Col(1).AppendNull()
		} else {
			f.Col(1).Append(frame.Float(r.f))
		}
		if r.s == nil {
			f.Col(2).AppendNull()
		} else {
			f.Col(2).Append(frame.Str(*r.s))
		}
	}
	index := map[string]int{"i": 0, "f": 1, "s": 2}

	cases := []struct {
		expr string
		want []int32
		// column path may legitimately decline shapes it does not cover
		selectCovers bool
	}{
		// i > 0 per row: T F U U T F
		{"NOT (i > 0)", []int32{1, 5}, true},
		{"NOT (i IS NULL)", []int32{0, 1, 4, 5}, true},
		{"i IS NOT NULL", []int32{0, 1, 4, 5}, true},
		// i>0: T F U U T F ; s IS NULL: F F F T T T
		{"i > 0 OR s IS NULL", []int32{0, 3, 4, 5}, true},
		// i>0 AND f<1: T/T=T, F/F=F, U/T=U, U/F=F, T/U=U, F/T=F
		{"NOT (i > 0 AND f < 1)", []int32{1, 3, 5}, true},
		{"i > 0 AND f < 1", []int32{0}, true},
		// NOT (i>0 OR f<1): T, U(F or F... i=-3: F or F)=F->T, U or T=T->F, U or F=U, T, F or T=T->F
		{"NOT (i > 0 OR f < 1)", []int32{1}, true},
		{"NOT NOT (i > 0)", []int32{0, 4}, true},
		// IN / NOT IN / BETWEEN / LIKE over a null subject are unknown
		{"i IN (5, 7)", []int32{0, 4}, false},
		{"i NOT IN (5, 7)", []int32{1, 5}, false},
		{"i IN (5, NULL)", []int32{0}, false},
		{"i NOT IN (5, NULL)", nil, false},
		{"i NOT BETWEEN 1 AND 6", []int32{1, 4, 5}, false},
		{"NOT (s LIKE 'x')", []int32{1, 2}, false},
		{"s NOT LIKE 'x'", []int32{1, 2}, false},
	}
	for _, c := range cases {
		e, err := Compile(c.expr)
		if err != nil {
			t.Fatalf("%s: %v", c.expr, err)
		}
		var got []int32
		for i, r := range f.Rows() {
			keep, err := e.Eval(r, index)
			if err != nil {
				t.Fatalf("%s: %v", c.expr, err)
			}
			if keep {
				got = append(got, int32(i))
			}
		}
		if fmt.Sprint(got) != fmt.Sprint(c.want) {
			t.Errorf("Eval %s kept %v, want %v", c.expr, got, c.want)
		}
		sel, ok := e.Select(f, index)
		if c.selectCovers && !ok {
			t.Errorf("Select declined %s", c.expr)
		}
		if ok && fmt.Sprint(sel) != fmt.Sprint(c.want) {
			t.Errorf("Select %s kept %v, want %v", c.expr, sel, c.want)
		}
	}
}
