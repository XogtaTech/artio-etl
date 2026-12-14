package execute

import (
	"errors"
	"runtime"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/frame"
)

func numbered(batches, rows int) (frame.Stream, [][]int64) {
	fields := []frame.Field{{Name: "n", Kind: frame.KindInt}}
	var all [][]int64
	var frames []*frame.Frame
	next := int64(0)
	for b := 0; b < batches; b++ {
		f := frame.New(fields)
		var vals []int64
		for r := 0; r < rows; r++ {
			_ = f.Append([]frame.Value{frame.Int(next)})
			vals = append(vals, next)
			next++
		}
		frames = append(frames, f)
		all = append(all, vals)
	}
	return func(yield func(*frame.Frame, error) bool) {
		for _, f := range frames {
			if !yield(f, nil) {
				return
			}
		}
	}, all
}

func TestParallelMapKeepsInputOrder(t *testing.T) {
	// Batches bigger than a morsel are cut into pieces, and workers finish in
	// any order; the rows must come out in the order they went in.
	s, _ := numbered(7, morselRows*2+123)
	out := ParallelMap(s, 8, func(f *frame.Frame) (*frame.Frame, error) {
		time.Sleep(time.Duration(f.At(0, 0).I%3) * time.Millisecond)
		return f, nil
	})
	want := int64(0)
	for f, err := range out {
		if err != nil {
			t.Fatal(err)
		}
		for r := 0; r < f.NumRows(); r++ {
			if got := f.At(r, 0).I; got != want {
				t.Fatalf("row %d arrived as %d", want, got)
			}
			want++
		}
	}
	if want != int64(7*(morselRows*2+123)) {
		t.Fatalf("saw %d rows", want)
	}
}

func TestParallelMapDeliversThePrefixBeforeAnError(t *testing.T) {
	s, _ := numbered(40, 1000)
	boom := errors.New("boom")
	seen := 0
	out := ParallelMap(s, 6, func(f *frame.Frame) (*frame.Frame, error) {
		if f.At(0, 0).I >= 20000 {
			return nil, boom
		}
		return f, nil
	})
	var failure error
	for f, err := range out {
		if err != nil {
			failure = err
			break
		}
		seen += f.NumRows()
	}
	if !errors.Is(failure, boom) {
		t.Fatalf("error = %v", failure)
	}
	if seen < 20000-morselRows || seen > 20000+morselRows {
		// the failing morsel is somewhere around 20000 and nothing after it may arrive
		t.Fatalf("delivered %d rows before the error", seen)
	}
}

func TestParallelMapStopsItsGoroutinesWhenTheConsumerLeaves(t *testing.T) {
	before := runtime.NumGoroutine()
	for i := 0; i < 20; i++ {
		s, _ := numbered(30, 5000)
		out := ParallelMap(s, 8, func(f *frame.Frame) (*frame.Frame, error) { return f, nil })
		for range out {
			break
		}
	}
	deadline := time.Now().Add(2 * time.Second)
	for runtime.NumGoroutine() > before+2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if n := runtime.NumGoroutine(); n > before+2 {
		t.Fatalf("%d goroutines left behind (had %d)", n-before, before)
	}
}
