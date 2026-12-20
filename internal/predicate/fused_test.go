package predicate

import (
	"errors"
	"fmt"
	"math/rand" // nosemgrep: go.lang.security.audit.crypto.math_random.math-random-used -- test code
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// fusedFrame is a frame shaped like the filter-heavy lake: ints with nulls, a
// double, an email-like string with nulls, and a quantity.
func fusedFrame(n int, seed int64) (*frame.Frame, map[string]int) {
	r := rand.New(rand.NewSource(seed))
	f := frame.NewSized([]frame.Field{
		{Name: "id", Kind: frame.KindInt},
		{Name: "amount", Kind: frame.KindInt},
		{Name: "qty", Kind: frame.KindInt},
		{Name: "price", Kind: frame.KindFloat},
		{Name: "discount", Kind: frame.KindFloat},
		{Name: "email", Kind: frame.KindString},
	}, n)
	for i := 0; i < n; i++ {
		f.Col(0).Append(frame.Int(int64(i)))
		if r.Intn(40) == 0 {
			f.Col(1).AppendNull()
		} else {
			f.Col(1).Append(frame.Int(int64(r.Intn(100000) - 50000)))
		}
		f.Col(2).Append(frame.Int(int64(r.Intn(25))))
		f.Col(3).Append(frame.Float(float64(r.Intn(2000))))
		if r.Intn(3) == 0 {
			f.Col(4).Append(frame.Float(0.05))
		} else {
			f.Col(4).Append(frame.Float(float64(r.Intn(10)) / 100))
		}
		if r.Intn(20) == 0 {
			f.Col(5).AppendNull()
		} else {
			f.Col(5).Append(frame.Str(fmt.Sprintf("User%d@%s", r.Intn(1000), []string{"example.com", "Example.COM", "mail.org"}[r.Intn(3)])))
		}
	}
	index := map[string]int{}
	for i, fl := range f.Fields {
		index[fl.Name] = i
	}
	return f, index
}

func compileAll(t *testing.T, texts []string) []*Expr {
	t.Helper()
	var out []*Expr
	for _, s := range texts {
		e, err := Compile(s)
		if err != nil {
			t.Fatalf("%s: %v", s, err)
		}
		out = append(out, e.ConjunctExprs()...)
	}
	return out
}

// rowPath is the reference: every row, every conjunct in the order given,
// stopping at the first that is not true.
func rowPath(f *frame.Frame, exprs []*Expr, index map[string]int) ([]int32, error) {
	var out []int32
	for i, row := range f.Rows() {
		keep := true
		for _, e := range exprs {
			ok, err := e.Eval(row, index)
			if err != nil {
				return nil, AtRow(err, i)
			}
			if !ok {
				keep = false
				break
			}
		}
		if keep {
			out = append(out, int32(i))
		}
	}
	return out, nil
}

// All seventeen shapes of the filter-heavy block, as one conjunction: what the
// scan's selection pass now runs, with the survival the first ten leave (about
// half), the seven more bring to about two percent, and the extremes.
func TestFusedConjunctionsKeepExactlyTheRowPathsRows(t *testing.T) {
	f, index := fusedFrame(12000, 11)
	cheap := []string{
		"id >= 100", "id < 11900", "amount > -40000", "amount <= 45000",
		"qty >= 2", "price BETWEEN 100 AND 1100",
	}
	costly := []string{
		"email LIKE 'User%9@example.com' OR email LIKE '%1@Example.COM' OR email LIKE '%3@Example.COM'",
		"email RLIKE '^User[0-9]*[1-8]@'",
		"qty IN (2, 4, 6, 8, 10, 12, 14, 16, 18, 20)",
		"CASE WHEN amount IS NULL THEN 0 WHEN amount < 0 THEN 1 ELSE 2 END <> 1",
		"discount IS DISTINCT FROM 0.05",
		"(amount * qty) % 3 = 0",
	}
	cases := []struct {
		name  string
		texts []string
		min   int // the survival the case is about, as a floor in rows (0 = none)
		max   int
	}{
		{"0 percent", append(append([]string{}, cheap...), "id < 0", "email LIKE '%1@Example.COM'"), 0, 0},
		{"2 percent", append(append([]string{}, cheap...), costly...), 1, 800},
		{"50 percent", []string{"id >= 100", "price BETWEEN 0 AND 1000", "discount IS DISTINCT FROM 7", "CASE WHEN amount IS NULL THEN 0 ELSE 2 END <> 1"}, 4000, 8000},
		{"100 percent", []string{"id >= 0", "qty >= 0", "price BETWEEN -1 AND 5000", "email LIKE '%' OR email IS NULL", "discount IS DISTINCT FROM 7", "(qty * 2) % 1 = 0"}, 12000, 12000},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			exprs := compileAll(t, c.texts)
			want, err := rowPath(f, exprs, index)
			if err != nil {
				t.Fatal(err)
			}
			if len(want) < c.min || len(want) > c.max {
				t.Fatalf("the case keeps %d rows, outside its stated range [%d, %d]", len(want), c.min, c.max)
			}
			got, err := SelectRows(f, exprs, index)
			if err != nil {
				t.Fatal(err)
			}
			if fmt.Sprint(got) != fmt.Sprint(want) {
				t.Fatalf("SelectRows kept %d rows, the row path %d", len(got), len(want))
			}
			kept, err := KeepRows(f, exprs, index)
			if err != nil {
				t.Fatal(err)
			}
			if kept.NumRows() != len(want) {
				t.Fatalf("KeepRows kept %d rows, the row path %d", kept.NumRows(), len(want))
			}
			for k, i := range want {
				if kept.Col(0).At(k) != f.Col(0).At(int(i)) {
					t.Fatalf("KeepRows row %d is not the row path's row %d", k, i)
				}
			}
		})
	}
}

// The conjunction is the same in any order: no permutation of the conjuncts
// changes the rows that are kept, and the cost ordering underneath is invisible.
func TestReorderingConjunctsDoesNotChangeTheResult(t *testing.T) {
	f, index := fusedFrame(6000, 5)
	texts := []string{
		"qty >= 2",
		"email RLIKE '^User[0-9]*[1-8]@'",
		"CASE WHEN amount IS NULL THEN 0 WHEN amount < 0 THEN 1 ELSE 2 END <> 1",
		"price BETWEEN 100 AND 1100",
		"discount IS DISTINCT FROM 0.05",
		"email LIKE '%1@Example.COM' OR email LIKE 'User%9@example.com'",
		"qty IN (2, 4, 6, 8, 10, 12, 14, 16, 18, 20)",
		"(amount * qty) % 3 = 0",
		"id > 7",
	}
	base := compileAll(t, texts)
	want, err := rowPath(f, base, index)
	if err != nil {
		t.Fatal(err)
	}
	if len(want) == 0 {
		t.Fatal("the conjunction keeps nothing, so agreeing proves nothing")
	}
	r := rand.New(rand.NewSource(3))
	for trial := 0; trial < 60; trial++ {
		perm := append([]*Expr{}, base...)
		r.Shuffle(len(perm), func(i, j int) { perm[i], perm[j] = perm[j], perm[i] })
		got, err := SelectRows(f, perm, index)
		if err != nil {
			t.Fatal(err)
		}
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("trial %d: kept %d rows, the reference %d", trial, len(got), len(want))
		}
	}
}

// A conjunct that raises raises the typed error the row path gives, when the
// rows it is given include one it raises on; and a conjunct ahead of it that
// removes those rows spares it, exactly as the row path's short-circuit does.
func TestARaisingConjunctRaisesTheSameTypedError(t *testing.T) {
	f, index := fusedFrame(2000, 9)
	raising := "100 / (qty - 3) > 1" // qty = 3 divides by zero
	exprs := compileAll(t, []string{"id >= 0", raising, "price >= 0"})
	_, rowErr := rowPath(f, exprs, index)
	var want *EvalError
	if !errors.As(rowErr, &want) || want.Code != "DIVIDE_BY_ZERO" {
		t.Fatalf("the row path should raise DIVIDE_BY_ZERO, got %v", rowErr)
	}
	for _, via := range []string{"SelectRows", "KeepRows"} {
		var err error
		if via == "SelectRows" {
			_, err = SelectRows(f, exprs, index)
		} else {
			_, err = KeepRows(f, exprs, index)
		}
		var got *EvalError
		if !errors.As(err, &got) {
			t.Fatalf("%s: no typed error: %v", via, err)
		}
		if got.Code != want.Code || got.Detail != want.Detail || got.Expr != want.Expr {
			t.Fatalf("%s raised %+v, the row path %+v", via, got, want)
		}
	}
	// the same conjunct behind one that removes every row it would raise on
	spared := compileAll(t, []string{"id >= 0", "qty <> 3", raising})
	wantRows, err := rowPath(f, spared, index)
	if err != nil {
		t.Fatalf("the row path raised although qty <> 3 comes first: %v", err)
	}
	got, err := SelectRows(f, spared, index)
	if err != nil {
		t.Fatalf("SelectRows raised although qty <> 3 comes first: %v", err)
	}
	if fmt.Sprint(got) != fmt.Sprint(wantRows) {
		t.Fatalf("kept %d rows, the row path %d", len(got), len(wantRows))
	}
}

// IS NOT NULL over a column with no null cannot reject a row: the frame comes
// back whole (not a copy of it), and over a column with nulls it still rejects.
func TestNotNullOverAColumnWithoutNullsIsFree(t *testing.T) {
	f, index := fusedFrame(500, 1)
	e := compileAll(t, []string{"id IS NOT NULL", "qty IS NOT NULL"})
	kept, err := KeepRows(f, e, index)
	if err != nil {
		t.Fatal(err)
	}
	if kept != f {
		t.Fatal("a filter nothing can fail copied the frame")
	}
	e = compileAll(t, []string{"id IS NOT NULL", "email IS NOT NULL"})
	kept, err = KeepRows(f, e, index)
	if err != nil {
		t.Fatal(err)
	}
	want, _ := rowPath(f, e, index)
	if kept.NumRows() != len(want) || len(want) == 500 {
		t.Fatalf("kept %d rows, want %d (and fewer than all)", kept.NumRows(), len(want))
	}
	sel, err := SelectRows(f, compileAll(t, []string{"id IS NOT NULL"}), index)
	if err != nil || len(sel) != 500 {
		t.Fatalf("SelectRows of a trivially true filter = %d rows, %v", len(sel), err)
	}
}
