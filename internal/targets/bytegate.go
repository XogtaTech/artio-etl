package targets

import (
	"sync"

	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/memory"
)

// byteGate bounds, in bytes, the batches dealt to writers and not yet written.
//
// The queues bound the count of batches — writers x (queueDepth + 1) — and a
// count is not a size: the same count is a few megabytes of narrow rows and
// gigabytes of wide ones. The gate holds the bytes of every batch from the
// moment it is dealt until its writer has taken it, and the producer waits
// while admitting the next batch would take that past the run's budget. A
// batch that exceeds the budget by itself can never be admitted, and is
// refused (MEMORY_BUDGET_EXCEEDED) rather than held; under the permit policy
// it is admitted alone instead.
//
// A nil gate (no budget declared) admits everything, as before.
type byteGate struct {
	budget memory.Budget
	where  string
	mu     sync.Mutex
	cond   *sync.Cond
	held   int64
}

func newByteGate(budget memory.Budget, where string) *byteGate {
	if budget.Unbounded() {
		return nil
	}
	g := &byteGate{budget: budget, where: where}
	g.cond = sync.NewCond(&g.mu)
	return g
}

// acquire waits until n bytes fit beside what is held, and refuses n that
// never could.
func (g *byteGate) acquire(n int64) error {
	if g == nil {
		return nil
	}
	if g.budget.Refuses(n) {
		return g.budget.Refusal(memory.ShapeOversizeBatch, g.where, n,
			"One batch is larger than the budget by itself: raise --memory, or read smaller batches")
	}
	g.mu.Lock()
	for g.held > 0 && g.held+n > g.budget.Allocated {
		g.cond.Wait()
	}
	g.held += n
	g.mu.Unlock()
	return nil
}

func (g *byteGate) release(n int64) {
	if g == nil {
		return
	}
	g.mu.Lock()
	g.held -= n
	g.mu.Unlock()
	g.cond.Broadcast()
}

// batchBytes is what a gate counts for a batch; zero when there is no gate, so
// an unbudgeted run does not walk its strings to size them.
func (g *byteGate) batchBytes(b *frame.Frame) int64 {
	if g == nil {
		return 0
	}
	return memory.SizeOfFrame(b)
}

// dealt is a batch on its way to a writer, with the bytes the gate holds for it.
type dealt struct {
	b *frame.Frame
	n int64
}
