package sources

import (
	"context"
	"sync"
)

// An inflightGate bounds the batches decoded and not yet taken by the
// consumer, over every unit of a scan together. A unit takes a place before it
// decodes a batch and the place is given back when the consumer has the batch
// (or the batch is dropped). Without it the bound was per unit, and at 48
// threads a scan held 49 units' worth of read-ahead: at 50M rows most of the
// table decoded at once (docs/RIVALS.md, fourteenth round).
//
// The unit whose batches the consumer is taking (the head of the delivery
// order) is never held back, nor are the next two: units further ahead could
// otherwise hold every place while the consumer waits on the one unit that
// cannot get one, which is a deadlock, seen first with seven-row batches in
// the decode tests. Those units' own read-ahead is bounded by their channels
// and slots as before.
type inflightGate struct {
	mu    sync.Mutex
	cond  *sync.Cond
	count int
	cap   int
	head  int
}

func newInflightGate(cap int) *inflightGate {
	g := &inflightGate{cap: cap}
	g.cond = sync.NewCond(&g.mu)
	return g
}

// inflightLookahead is how many units past the head are exempt from the
// gate as the head is: when the head's last batch is taken the consumer moves
// to the next unit, and a unit that had been held back by the gate has
// nothing ready for it. Two units of read-ahead at the front costs at most
// two units' own buffers and measured the difference between a scan that
// stalls at every unit boundary and one that does not (fourteenth round).
const inflightLookahead = 2

// acquire takes a place for unit seq, waiting while the gate is full unless
// seq is the head or within the lookahead past it. False once ctx is done
// (the caller's AfterFunc wakes it).
func (g *inflightGate) acquire(ctx context.Context, seq int) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	for g.count >= g.cap && seq > g.head+inflightLookahead && ctx.Err() == nil {
		g.cond.Wait()
	}
	if ctx.Err() != nil {
		return false
	}
	g.count++
	return true
}

func (g *inflightGate) release() {
	g.mu.Lock()
	g.count--
	g.cond.Broadcast()
	g.mu.Unlock()
}

func (g *inflightGate) setHead(seq int) {
	g.mu.Lock()
	g.head = seq
	g.cond.Broadcast()
	g.mu.Unlock()
}

func (g *inflightGate) wake() {
	g.mu.Lock()
	g.cond.Broadcast()
	g.mu.Unlock()
}
