package frame

import (
	"strconv"
	"testing"
	"time"
)

// gatherSource is a column of every scalar kind with nulls scattered through
// it, and a column that has widened, so both gather paths are exercised.
func gatherSources(n int) ([]Field, []*Column) {
	fields := []Field{
		{Name: "i", Kind: KindInt},
		{Name: "s", Kind: KindString},
		{Name: "f", Kind: KindFloat},
		{Name: "b", Kind: KindBool},
		{Name: "t", Kind: KindTimestamp},
		DecimalField("d", 18, 2),
		{Name: "w", Kind: KindInt},  // widened below
		{Name: "nn", Kind: KindInt}, // never null
	}
	cols := make([]*Column, len(fields))
	for c, f := range fields {
		cols[c] = NewColumnFor(f, n)
	}
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := 0; i < n; i++ {
		null := i%7 == 3
		app := func(c int, v Value) {
			if null {
				cols[c].AppendNull()
			} else {
				cols[c].Append(v)
			}
		}
		app(0, Int(int64(i)))
		app(1, Str("s-"+strconv.Itoa(i)))
		app(2, Float(float64(i)/3))
		app(3, Bool(i%2 == 0))
		app(4, Time(base.Add(time.Duration(i)*time.Second)))
		app(5, Decimal(int64(i*100+i%100), 2))
		if i%11 == 5 {
			cols[6].Append(Str("not a number"))
		} else {
			app(6, Int(int64(-i)))
		}
		cols[7].Append(Int(int64(i * 2)))
	}
	return fields, cols
}

// The specification of a gather, written the slow way: the cell at idx[i], or
// a null for a negative index, appended in order.
func gatherByHand(fields []Field, parts [][]GatherPart) *Frame {
	out := New(fields)
	for c := range fields {
		for _, p := range parts[c] {
			for _, j := range p.Idx {
				if j < 0 {
					out.cols[c].AppendNull()
				} else {
					out.cols[c].AppendFrom(p.Src, int(j))
				}
			}
		}
	}
	return out
}

func sameCells(t *testing.T, got, want *Frame, what string) {
	t.Helper()
	if got.NumRows() != want.NumRows() || got.NumCols() != want.NumCols() {
		t.Fatalf("%s: %dx%d, want %dx%d", what, got.NumRows(), got.NumCols(), want.NumRows(), want.NumCols())
	}
	if !got.Consistent() {
		t.Fatalf("%s: columns of unequal length", what)
	}
	for c := 0; c < want.NumCols(); c++ {
		for r := 0; r < want.NumRows(); r++ {
			a, b := got.At(r, c), want.At(r, c)
			if a.Null != b.Null || a.Kind != b.Kind || (!a.Null && a.String() != b.String()) {
				t.Fatalf("%s: row %d col %d is %s (null=%v kind=%v), want %s (null=%v kind=%v)",
					what, r, c, a, a.Null, a.Kind, b, b.Null, b.Kind)
			}
		}
	}
}

// A gather is a copy, and a copy has one correct answer whichever path or
// however many workers produce it. The index vectors here fan out, skip,
// reverse and pad, and the output is long enough to span several chunks so
// the chunk boundaries fall inside parts and parts fall inside chunks.
func TestGatherMatchesCellByCellCopy(t *testing.T) {
	const n = 10_000
	fields, cols := gatherSources(n)

	var idx []int32
	for i := 0; i < 3*gatherChunk/2; i++ {
		switch {
		case i%13 == 0:
			idx = append(idx, -1)
		case i%5 == 0:
			idx = append(idx, int32(n-1-(i%n)))
		default:
			idx = append(idx, int32(i%n))
		}
	}
	// Three parts of uneven length per column, cut so one boundary lands
	// mid-word in the null bitmap.
	cuts := []int{0, 1000 + 37, len(idx) - 4096 - 13, len(idx)}
	parts := make([][]GatherPart, len(fields))
	for c := range fields {
		for k := 0; k+1 < len(cuts); k++ {
			parts[c] = append(parts[c], GatherPart{Src: cols[c], Idx: idx[cuts[k]:cuts[k+1]]})
		}
	}
	want := gatherByHand(fields, parts)
	for _, workers := range []int{1, 3, 16} {
		got := Gather(fields, parts, workers)
		sameCells(t, got, want, "workers="+strconv.Itoa(workers))
		// The gathered frame has the same shape in memory as the appended
		// one, so what the budget is told does not depend on which path ran.
		if got.Bytes() != want.Bytes() {
			t.Errorf("workers=%d: gathered frame retains %d bytes, appended one %d",
				workers, got.Bytes(), want.Bytes())
		}
	}
}

func TestGatherOfNothing(t *testing.T) {
	fields, cols := gatherSources(10)
	parts := make([][]GatherPart, len(fields))
	for c := range fields {
		parts[c] = []GatherPart{{Src: cols[c], Idx: nil}}
	}
	got := Gather(fields, parts, 4)
	if got.NumRows() != 0 || got.NumCols() != len(fields) {
		t.Fatalf("empty gather gave %dx%d", got.NumRows(), got.NumCols())
	}
	for c := range fields {
		if got.Col(c).Kind() != fields[c].Kind {
			t.Errorf("column %d is %v, want %v", c, got.Col(c).Kind(), fields[c].Kind)
		}
	}
	if Gather(nil, nil, 4).NumRows() != 0 {
		t.Error("a gather of no columns has rows")
	}
}

// A widened column cannot be copied as a flat array, and a decimal column
// gathered under a field of a different scale would silently rescale, so both
// stay off the fast path.
func TestGatherFastPathIsOnlyForFlatUniformColumns(t *testing.T) {
	fields, cols := gatherSources(100)
	one := []GatherPart{{Src: cols[0], Idx: []int32{1, 2}}}
	if !gatherable(fields[0], one) {
		t.Error("a uniform int column should take the fast path")
	}
	if gatherable(fields[6], []GatherPart{{Src: cols[6], Idx: []int32{1}}}) {
		t.Error("a widened column took the fast path")
	}
	if gatherable(DecimalField("d", 18, 4), []GatherPart{{Src: cols[5], Idx: []int32{1}}}) {
		t.Error("a decimal at another scale took the fast path")
	}
	if gatherable(Field{Kind: KindString}, one) {
		t.Error("an int column took the fast path under a string field")
	}
	if !gatherable(fields[0], []GatherPart{{Src: nil, Idx: nil}}) {
		t.Error("an empty part should not disqualify the fast path")
	}
}

// The fast path writes nulls as bits into a shared array from several
// goroutines; the chunking is what keeps them off each other's words. This
// pins the one property that argument depends on.
func TestGatherChunkIsWordAligned(t *testing.T) {
	if gatherChunk%64 != 0 {
		t.Fatalf("gatherChunk is %d, which is not a multiple of 64", gatherChunk)
	}
}
