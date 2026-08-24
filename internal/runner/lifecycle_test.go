package runner

import (
	"testing"

	"github.com/xogtatech/etl-engine-go/internal/frame"
)

// A stream nobody ranges over never returns, so the cursor behind it stays
// open until the process does. Drain exists for the guard-skip paths that can
// produce exactly that.
func TestDrainRunsAStreamNobodyConsumed(t *testing.T) {
	fields := []frame.Field{{Name: "x", Kind: frame.KindInt}}
	started := false
	n := streaming(fields, func(yield func(*frame.Frame, error) bool) {
		started = true
		f := frame.NewSized(fields, 1)
		if err := f.Append([]frame.Value{frame.Int(7)}); err != nil {
			t.Fatal(err)
		}
		yield(f, nil)
	})

	if n.taken {
		t.Fatal("an untouched node already counted as taken")
	}
	if err := n.drain(); err != nil {
		t.Fatal(err)
	}
	if !started {
		t.Fatal("drain never ran the stream")
	}
	// Draining counts the rows honestly rather than leaving the zero an
	// unconsumed node would have reported.
	if n.rows != 1 {
		t.Fatalf("drained node reports %d rows, want 1", n.rows)
	}
	if _, err := n.take(); err == nil {
		t.Fatal("a drained node allowed a second consumption")
	}
}

func TestDrainLeavesMaterialisedAndTakenNodesAlone(t *testing.T) {
	f := frame.New([]frame.Field{{Name: "x", Kind: frame.KindInt}})
	if err := f.Append([]frame.Value{frame.Int(1)}); err != nil {
		t.Fatal(err)
	}

	m := materialised(f)
	if err := m.drain(); err != nil {
		t.Fatal(err)
	}
	if m.frame != f {
		t.Error("drain disturbed a materialised node")
	}

	var ran bool
	s := streaming(f.Fields, func(yield func(*frame.Frame, error) bool) {
		ran = true
		yield(frame.NewSized(f.Fields, 0), nil)
	})
	if _, err := s.take(); err != nil {
		t.Fatal(err)
	}
	ran = false
	if err := s.drain(); err != nil {
		t.Fatal(err)
	}
	if ran {
		t.Error("drain re-ran a stream that was already handed to a consumer")
	}
}
