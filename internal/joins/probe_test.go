package joins

import (
	"fmt"
	"strconv"
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// The flat table has to behave exactly as the map it replaced: every key
// found, chains in ascending row order, a null key indexed nowhere, and the
// zero key — which shares its bit pattern with an empty slot's key — found like
// any other.
func TestFlatTableFindsEveryKeyInRowOrder(t *testing.T) {
	const n = 10_000
	f := frame.NewSized([]frame.Field{{Name: "k", Kind: frame.KindInt}}, n)
	for i := 0; i < n; i++ {
		switch {
		case i%97 == 0:
			f.Col(0).Append(frame.NullOf(frame.KindInt))
		default:
			f.Col(0).Append(frame.Int(int64(i % 1000))) // ~10 rows per key, key 0 included
		}
	}
	tb := newTable(nil, n, bindPacked(f, []int{0}))

	for k := int64(0); k < 1000; k++ {
		var got []int
		for e := tb.first(k); e != 0; e = tb.after(e) {
			got = append(got, tb.row(e-1))
		}
		var want []int
		for i := 0; i < n; i++ {
			if i%97 != 0 && int64(i%1000) == k {
				want = append(want, i)
			}
		}
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("key %d: chain %v, want %v", k, got, want)
		}
	}
	for _, miss := range []int64{-1, 1000, 1 << 40} {
		if e := tb.first(miss); e != 0 {
			t.Errorf("key %d is absent and was found at %d", miss, e)
		}
	}
	if tb.first(0) == 0 {
		t.Error("key 0 was not found; an empty slot and the zero key are being confused")
	}
}

// Same contract over rendered string keys, through the bucket indirection the
// partitioned build uses.
func TestFlatTableOverStringsAndBuckets(t *testing.T) {
	const n = 5_000
	f := frame.NewSized([]frame.Field{{Name: "k", Kind: frame.KindString}}, n)
	for i := 0; i < n; i++ {
		f.Col(0).Append(frame.Str("c-" + strconv.Itoa(i%500)))
	}
	// Every other row, so positions and rows differ.
	var rows []int
	for i := 0; i < n; i += 2 {
		rows = append(rows, i)
	}
	tb := newTable(rows, 0, bindString(f, []int{0}))
	for k := 0; k < 500; k++ {
		key, _ := bindString(f, []int{0})(k) // row k carries key "c-k"
		var got []int
		for e := tb.first(key); e != 0; e = tb.after(e) {
			got = append(got, tb.row(e-1))
		}
		var want []int
		for i := 0; i < n; i += 2 {
			if i%500 == k {
				want = append(want, i)
			}
		}
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("key %q: chain %v, want %v", key, got, want)
		}
	}
}

// An empty build side is a table with no entries and must still answer.
func TestFlatTableOverNothing(t *testing.T) {
	f := frame.New([]frame.Field{{Name: "k", Kind: frame.KindInt}})
	tb := newTable(nil, 0, bindPacked(f, []int{0}))
	if tb.first(0) != 0 || tb.first(42) != 0 {
		t.Error("an empty table found something")
	}
}

// The full join now runs on the same engine as the other four, so it gets the
// same proof: identical output whatever the worker count — including the
// unmatched right rows, which come from per-worker bitmaps merged at the end.
func TestFullJoinIsIdenticalAcrossWorkerCounts(t *testing.T) {
	l, r := bigSides(parallelThreshold * 2)
	serial := runWith(t, l, r, Full, 1)
	for _, w := range []int{2, 5, 12, 64} {
		sameFrame(t, runWith(t, l, r, Full, w), serial, fmt.Sprintf("full join, %d workers", w))
	}
	// The unmatched right rows are there. A right key whose every left
	// candidate was nulled by bigSides (keys divisible by 20, since the left
	// side's five candidates for each key are 20,000 apart) matches nothing,
	// so the full join must carry rows beyond the left join's, each with a
	// null left-hand id and the key carried across from the right.
	left := runWith(t, l, r, Left, 1)
	if serial.NumRows() <= left.NumRows() {
		t.Fatalf("full join has %d rows, left join %d; the unmatched right rows are missing",
			serial.NumRows(), left.NumRows())
	}
	id, key := serial.Index("id"), serial.Index("key")
	for i := left.NumRows(); i < serial.NumRows(); i++ {
		if !serial.At(i, id).Null || serial.At(i, key).Null {
			t.Fatalf("unmatched right row %d: id null=%v key null=%v, want null id and carried key",
				i, serial.At(i, id).Null, serial.At(i, key).Null)
		}
	}
}

// A left row whose matches straddle a morsel boundary, and a morsel whose
// every row fans out, must come back in order with nothing lost. The build
// side carries three rows per key so the fan-out is real.
func TestProbeMorselsPreserveOrderUnderFanOut(t *testing.T) {
	n := morselRows*3 + 17
	l := frame.NewSized([]frame.Field{
		{Name: "id", Kind: frame.KindInt},
		{Name: "key", Kind: frame.KindInt},
	}, n)
	for i := 0; i < n; i++ {
		l.Col(0).Append(frame.Int(int64(i)))
		l.Col(1).Append(frame.Int(int64(i % 100)))
	}
	r := frame.NewSized([]frame.Field{
		{Name: "key", Kind: frame.KindInt},
		{Name: "tag", Kind: frame.KindString},
	}, 300)
	for rep := 0; rep < 3; rep++ {
		for k := 0; k < 100; k++ {
			r.Col(0).Append(frame.Int(int64(k)))
			r.Col(1).Append(frame.Str(fmt.Sprintf("%d/%d", k, rep)))
		}
	}
	for _, typ := range []Type{Inner, Left, Full} {
		out := runWith(t, l, r, typ, 8)
		if got, want := out.NumRows(), 3*n; got != want {
			t.Fatalf("%s: %d rows, want %d", typ, got, want)
		}
		id, tag := out.Index("id"), out.Index("tag")
		for i := 0; i < out.NumRows(); i++ {
			if got, want := out.At(i, id).I, int64(i/3); got != want {
				t.Fatalf("%s: row %d has id %d, want %d (order lost)", typ, i, got, want)
			}
			if got, want := out.At(i, tag).S, fmt.Sprintf("%d/%d", (i/3)%100, i%3); got != want {
				t.Fatalf("%s: row %d has tag %q, want %q (fan-out order lost)", typ, i, got, want)
			}
		}
	}
}

// More workers than morsels, and more workers than rows, must not break the
// bookkeeping or leave a worker's bitmap unmerged.
func TestMoreWorkersThanWork(t *testing.T) {
	l, r := bigSides(parallelThreshold)
	for _, typ := range []Type{Inner, Left, Full, Semi, Anti} {
		sameFrame(t, runWith(t, l, r, typ, 1000), runWith(t, l, r, typ, 1),
			string(typ)+" with 1000 workers")
	}
	small, smallR := orders(), customers()
	for _, typ := range []Type{Inner, Left, Full, Semi, Anti} {
		res, err := Execute(small, smallR, Spec{
			Type: typ, LeftKeys: []string{"cust_id"}, RightKeys: []string{"cust_id"}, Workers: 1000,
		})
		if err != nil {
			t.Fatal(err)
		}
		if !res.Frame.Consistent() {
			t.Fatalf("%s over fixtures with 1000 workers: inconsistent frame", typ)
		}
	}
}

// Nothing the probe emits per output row is a function call into the frame:
// the per-row work is the key, the lookup and two integer appends. This pins
// the allocation profile that argument rests on — a gather allocates the output
// columns and the index vectors and nothing per cell.
func TestJoinAllocatesNothingPerCell(t *testing.T) {
	l, r := bigSides(parallelThreshold * 2)
	spec := Spec{Type: Inner, LeftKeys: []string{"key"}, RightKeys: []string{"key"}, Workers: 1}
	allocs := testing.AllocsPerRun(3, func() {
		if _, err := Execute(l, r, spec); err != nil {
			t.Fatal(err)
		}
	})
	// The output is 95k rows by 3 columns. A per-cell or per-row allocation
	// would put this in the hundreds of thousands; the gather path is in the
	// dozens, and the bound leaves room for the index vectors and morsels.
	if allocs > 200 {
		t.Errorf("an inner join of 100k rows made %.0f allocations; the output path is allocating per cell", allocs)
	}
}
