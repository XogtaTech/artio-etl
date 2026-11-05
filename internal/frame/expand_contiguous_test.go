package frame

import (
	"fmt"
	"strings"
	"testing"
)

// listFrame is ids over a list<string> with null lists, empty lists, null
// elements and empty strings.
func listFrame(n int) (*Frame, [][]string, []bool) {
	elem := Field{Name: "element", Kind: KindString}
	f := New([]Field{{Name: "id", Kind: KindInt}, {Name: "tags", Kind: KindList, Elem: &elem}, {Name: "price", Kind: KindFloat}})
	var want [][]string // "<nil>" marks a null element
	var isNull []bool
	for i := 0; i < n; i++ {
		f.Col(0).Append(Int(int64(i)))
		f.Col(2).Append(Float(float64(i) / 4))
		switch {
		case i%7 == 0:
			f.Col(1).AppendNull()
			want, isNull = append(want, nil), append(isNull, true)
		case i%5 == 0:
			f.Col(1).AppendList([]Value{})
			want, isNull = append(want, []string{}), append(isNull, false)
		default:
			var vals []Value
			var ws []string
			for j := 0; j < i%4+1; j++ {
				switch {
				case (i+j)%6 == 0:
					vals, ws = append(vals, NullOf(KindString)), append(ws, "<nil>")
				case (i+j)%9 == 0:
					vals, ws = append(vals, Str("")), append(ws, "")
				default:
					s := fmt.Sprintf("t%d_%d", i, j)
					vals, ws = append(vals, Str(s)), append(ws, s)
				}
			}
			f.Col(1).AppendList(vals)
			want, isNull = append(want, ws), append(isNull, false)
		}
	}
	return f, want, isNull
}

// explode of a list of strings, the common case, is the generated column as a
// window of the element column and the others repeated: for the whole frame,
// for windows of it (whose list boundaries start part way into the elements),
// and with null and empty lists and null elements.
func TestExplodeOfWindowsOfAListColumn(t *testing.T) {
	const n = 200
	f, want, _ := listFrame(n)
	gen := []Field{{Name: "tag", Kind: KindString}}
	for _, w := range [][2]int{{0, n}, {0, 1}, {3, 4}, {1, 50}, {37, 120}, {n - 1, n}, {60, 60}} {
		lo, hi := w[0], w[1]
		in := f
		if lo != 0 || hi != n {
			in = f.Slice(lo, hi)
		}
		if in.NumRows() != hi-lo {
			t.Fatalf("slice [%d,%d) has %d rows", lo, hi, in.NumRows())
		}
		total := 0
		for r := lo; r < hi; r++ {
			total += len(want[r])
		}
		if _, ok := in.generateContiguous(1, GenExplode, false, gen, []int{0, 2}, total); ok != (total > 0) {
			t.Fatalf("window [%d,%d): the contiguous expansion applied = %v, with %d elements", lo, hi, ok, total)
		}
		out, err := in.Generate(1, GenExplode, false, gen, []int{0, 2})
		if err != nil {
			t.Fatal(err)
		}
		var exp []string
		for r := lo; r < hi; r++ {
			for _, e := range want[r] {
				cell := "NULL"
				if e != "<nil>" {
					cell = e
				}
				exp = append(exp, fmt.Sprintf("%d,%s", r, cell))
			}
		}
		var got []string
		for r := 0; r < out.NumRows(); r++ {
			cell := "NULL"
			if !out.IsNull(r, 2) {
				cell = out.At(r, 2).S
			}
			if out.At(r, 1).F != float64(out.At(r, 0).I)/4 {
				t.Fatalf("window [%d,%d): the repeated price of row %d is wrong", lo, hi, r)
			}
			got = append(got, fmt.Sprintf("%d,%s", out.At(r, 0).I, cell))
		}
		if strings.Join(got, "|") != strings.Join(exp, "|") {
			t.Fatalf("window [%d,%d): got %d rows, want %d\n got  %v\n want %v", lo, hi, len(got), len(exp), got[:min(len(got), 8)], exp[:min(len(exp), 8)])
		}
	}
	// a window of a list column reads the same cells as the rows it covers
	win := f.Slice(10, 40)
	for r := 0; r < win.NumRows(); r++ {
		if win.IsNull(r, 1) != f.IsNull(r+10, 1) {
			t.Fatalf("row %d: null differs", r)
		}
		if !win.IsNull(r, 1) && fmt.Sprint(win.At(r, 1)) != fmt.Sprint(f.At(r+10, 1)) {
			t.Fatalf("row %d: list differs: %v vs %v", r, win.At(r, 1), f.At(r+10, 1))
		}
	}
}
