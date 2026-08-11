package joins

import (
	"fmt"
	"testing"

	"github.com/xogtatech/etl-engine-go/internal/frame"
)

// bigSides builds inputs past parallelThreshold, with the awkward cases the
// fixtures encode reproduced at scale: null keys, orphan keys, and a right side
// carrying duplicate keys so one left row fans out to several output rows.
func bigSides(n int) (*frame.Frame, *frame.Frame) {
	right := n / 5

	l := frame.New([]frame.Field{
		{Name: "id", Kind: frame.KindInt},
		{Name: "key", Kind: frame.KindInt},
	})
	l.Rows = make([][]frame.Value, 0, n)
	for i := 0; i < n; i++ {
		var k frame.Value
		switch {
		case i%20 == 0:
			k = frame.NullOf(frame.KindInt) // never matches
		case i%37 == 0:
			k = frame.Int(int64(right + i)) // orphan: no such right row
		default:
			k = frame.Int(int64(i % right))
		}
		l.Rows = append(l.Rows, []frame.Value{frame.Int(int64(i)), k})
	}

	r := frame.New([]frame.Field{
		{Name: "key", Kind: frame.KindInt},
		{Name: "label", Kind: frame.KindString},
	})
	r.Rows = make([][]frame.Value, 0, right+50)
	for i := 0; i < right; i++ {
		r.Rows = append(r.Rows, []frame.Value{frame.Int(int64(i)), frame.Str(fmt.Sprintf("l-%d", i))})
	}
	// Duplicate keys on the build side: a left row must fan out, in right-row
	// order, on both paths.
	for i := 0; i < 50; i++ {
		r.Rows = append(r.Rows, []frame.Value{frame.Int(int64(i)), frame.Str(fmt.Sprintf("dup-%d", i))})
	}
	return l, r
}

func runWith(t *testing.T, l, r *frame.Frame, typ Type, workers int) *frame.Frame {
	t.Helper()
	res, err := Execute(l, r, Spec{
		Type:      typ,
		LeftKeys:  []string{"key"},
		RightKeys: []string{"key"},
		Workers:   workers,
	})
	if err != nil {
		t.Fatalf("%s join with %d workers: %v", typ, workers, err)
	}
	return res.Frame
}

// The whole justification for the partitioned path is that it changes speed and
// nothing else. If this test ever fails, the benchmark numbers are meaningless.
func TestParallelMatchesSerialExactly(t *testing.T) {
	l, r := bigSides(parallelThreshold * 2)

	for _, typ := range []Type{Inner, Left, Semi, Anti} {
		serial := runWith(t, l, r, typ, 1)
		for _, w := range []int{2, 4, 12} {
			par := runWith(t, l, r, typ, w)

			if got, want := par.NumRows(), serial.NumRows(); got != want {
				t.Fatalf("%s, %d workers: %d rows, serial gives %d", typ, w, got, want)
			}
			if got, want := len(par.Fields), len(serial.Fields); got != want {
				t.Fatalf("%s, %d workers: %d columns, serial gives %d", typ, w, got, want)
			}
			for i := range serial.Fields {
				if par.Fields[i] != serial.Fields[i] {
					t.Fatalf("%s, %d workers: column %d is %v, serial gives %v",
						typ, w, i, par.Fields[i], serial.Fields[i])
				}
			}
			// Row order is part of the contract here, not just the multiset:
			// two runs of the same pipeline must produce identical files.
			for i := range serial.Rows {
				for c := range serial.Rows[i] {
					a, b := par.Rows[i][c], serial.Rows[i][c]
					if a.Null != b.Null || (!a.Null && a.String() != b.String()) {
						t.Fatalf("%s, %d workers: row %d col %d is %q(null=%v), serial gives %q(null=%v)",
							typ, w, i, c, a.String(), a.Null, b.String(), b.Null)
					}
				}
			}
		}
	}
}

// The partitioned path must keep the rule the fixtures exist to check.
func TestParallelStillNeverMatchesANullKey(t *testing.T) {
	n := parallelThreshold * 2
	l, r := bigSides(n)

	inner := runWith(t, l, r, Inner, 12)
	key := inner.Index("key")
	for i, row := range inner.Rows {
		if row[key].Null {
			t.Fatalf("row %d of the inner join carries a null key", i)
		}
	}

	anti := runWith(t, l, r, Anti, 12)
	var nulls int
	for _, row := range anti.Rows {
		if row[anti.Index("key")].Null {
			nulls++
		}
	}
	if want := (n + 19) / 20; nulls != want {
		t.Errorf("anti join holds %d null-key rows, want %d", nulls, want)
	}
}

// Below the threshold the serial path runs whatever the worker count, so the
// small-input behaviour the contract tests cover is unaffected.
func TestSmallInputsStayOnTheSerialPath(t *testing.T) {
	res, err := Execute(orders(), customers(), Spec{
		Type:      Inner,
		LeftKeys:  []string{"cust_id"},
		RightKeys: []string{"cust_id"},
		Workers:   12,
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := res.Frame.NumRows(); got != 3 {
		t.Errorf("fixture inner join with 12 workers gave %d rows, want 3", got)
	}
}
