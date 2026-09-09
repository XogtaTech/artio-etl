package joins

import (
	"errors"
	"testing"

	"github.com/xogtatech/snook-etl/internal/frame"
	"github.com/xogtatech/snook-etl/internal/memory"
)

// The refusal has to reach the path a pipeline actually takes.
//
// The resident join learned to stop rather than exceed a stated ceiling. The
// sharded one — which is what the runner uses — kept setting OverBudget and
// carrying on, so a run under a budget it could not meet returned an answer and
// no error. Held was measured, recorded, and ignored: the same "reporting is
// not enforcement" the resident path had already been corrected for, left in
// the place that matters more.
func TestTheShardedPathRefusesToo(t *testing.T) {
	// Above any single partition and far below the result, so what trips the
	// refusal is the working set rather than the answer's size.
	const budget = 2 << 20
	left, right, _ := fanOutSides()
	b := memory.Budget{Allocated: budget, Dir: t.TempDir()}

	for _, workers := range []int{1, 2} {
		var stats Stats
		spec := Spec{Type: Inner, LeftKeys: []string{"key"}, RightKeys: []string{"key"},
			Workers: workers, Budget: b}
		var streamed int64
		var got error
		for f, err := range ExecuteSharded(frame.Batches(left, 500), frame.Batches(right, 500),
			spec, b, &stats) {
			if err != nil {
				got = err
				break
			}
			streamed += f.Bytes()
		}
		var exceeded *memory.Exceeded
		if !errors.As(got, &exceeded) {
			t.Errorf("workers=%d: streamed %d bytes against a %s budget without refusing "+
				"(the join recorded holding %d, overBudget=%v)",
				workers, streamed, memory.FormatSize(budget), stats.Held, stats.OverBudget)
		}
	}
}

// And it must not refuse the case streaming exists for.
//
// A result far larger than the budget is a fan-out, and on the resident path it
// is refused because the frame is held. Streaming does not hold it — batches
// pass through to whoever is consuming them — so the same shape must succeed
// here. Enforcing a ceiling on bytes that were never on the heap would make the
// streaming path useless for the one thing it is better at.
func TestTheShardedPathStreamsAFanOutItDoesNotHold(t *testing.T) {
	left, right, wantRows := fanOutSides()
	// Between the two: comfortably above the ~2MiB working set, and well below
	// the 42MiB result, so a pass means the result was streamed rather than held.
	b := memory.Budget{Allocated: 8 << 20, Dir: t.TempDir()}

	var stats Stats
	spec := Spec{Type: Inner, LeftKeys: []string{"key"}, RightKeys: []string{"key"},
		Workers: 2, Budget: b}
	rows, streamed := 0, int64(0)
	for f, err := range ExecuteSharded(frame.Batches(left, 500), frame.Batches(right, 500),
		spec, b, &stats) {
		if err != nil {
			t.Fatalf("a fan-out that is streamed rather than held was refused: %v", err)
		}
		rows += f.NumRows()
		streamed += f.Bytes()
	}
	if rows != wantRows {
		t.Errorf("streamed %d rows, want %d", rows, wantRows)
	}
	if streamed <= b.Allocated {
		t.Fatalf("the fixture streamed %s, which is inside the %s budget; it proves nothing",
			memory.FormatSize(streamed), memory.FormatSize(b.Allocated))
	}
	if stats.Held > b.Allocated {
		t.Errorf("the working set was %s against a %s budget; the fixture is testing the "+
			"wrong thing", memory.FormatSize(stats.Held), memory.FormatSize(b.Allocated))
	}
}
