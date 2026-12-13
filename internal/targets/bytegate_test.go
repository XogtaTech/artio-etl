package targets

import (
	"errors"
	"sync"
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/memory"
)

// The bytes dealt and not yet written never exceed the budget, however many
// writers are taking them.
func TestTheGateHoldsDealtBytesToTheBudget(t *testing.T) {
	g := newByteGate(memory.Budget{Allocated: 1000, Policy: memory.Refuse}, "test")
	var (
		mu       sync.Mutex
		held     int64
		peak     int64
		wg       sync.WaitGroup
		work     = make(chan int64, 64)
		released int
	)
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for n := range work {
				mu.Lock()
				held -= n
				released++
				mu.Unlock()
				g.release(n)
			}
		}()
	}
	for i := 0; i < 500; i++ {
		n := int64(100 + i%300)
		if err := g.acquire(n); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		held += n
		peak = max(peak, held)
		mu.Unlock()
		work <- n
	}
	close(work)
	wg.Wait()
	if peak > 1000 {
		t.Fatalf("held %d bytes at once against a budget of 1000", peak)
	}
	if released != 500 {
		t.Fatalf("released %d of 500", released)
	}
}

// A batch the budget cannot hold by itself is refused, and the write leaves
// nothing behind; under permit it is admitted alone.
func TestAParallelWriteRefusesABatchLargerThanTheBudget(t *testing.T) {
	f := fixture(t, 5000)
	budget := memory.Budget{Allocated: memory.SizeOfFrame(f) / 2, Policy: memory.Refuse}

	_, err := WriteStreamParallel(frame.Of(f), f.Fields, "t.big", "overwrite",
		Options{Warehouse: t.TempDir(), Format: "csv", Budget: budget}, 4)
	var ex *memory.Exceeded
	if !errors.As(err, &ex) || ex.Shape != memory.ShapeOversizeBatch {
		t.Fatalf("err = %v, want an oversized-batch refusal", err)
	}

	budget.Policy = memory.Permit
	got, err := WriteStreamParallel(frame.Of(f), f.Fields, "t.big", "overwrite",
		Options{Warehouse: t.TempDir(), Format: "csv", Budget: budget}, 4)
	if err != nil || got.RowCount != 5000 {
		t.Fatalf("permit: %v, %+v", err, got)
	}
}

// Batches that each fit a small budget all land, the producer waiting for the
// writers rather than failing.
func TestAParallelWriteUnderASmallBudgetKeepsEveryRow(t *testing.T) {
	const rows = 20_000
	f := fixture(t, rows)
	one := memory.SizeOfFrame(f) / (rows / 500)
	got, err := WriteStreamParallel(frame.Batches(f, 500), f.Fields, "t.small", "overwrite",
		Options{Warehouse: t.TempDir(), Format: "csv", Budget: memory.Budget{Allocated: 3 * one}}, 8)
	if err != nil {
		t.Fatal(err)
	}
	if got.RowCount != rows {
		t.Fatalf("wrote %d rows, want %d", got.RowCount, rows)
	}
}
