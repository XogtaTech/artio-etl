package predicate

import (
	"sync"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// The masks a selection builds (a three-valued answer per row for every
// condition, and the live set the costly conditions read) are as long as the
// batch: 128 KB each at the scan's batch size, a dozen per batch. Allocated
// fresh they were most of what the selection cost once the loops themselves
// were tight (a large allocation is zeroed by the runtime, swept by the
// collector, and returned to the OS by the scavenger, to be faulted in again
// for the next batch). They are pooled instead, and cleared on the way out,
// which the leaves rely on: a cell they skip reads as false. A mask is put
// back only by the selection that took it, once its answer has been read;
// an ownership-check build poisons it there instead (frame.ReleaseScratch).

var (
	truthPool sync.Pool // *[]truth
	livePool  sync.Pool // *[]bool
)

func getMask(n int) []truth {
	if p, _ := truthPool.Get().(*[]truth); p != nil {
		if b := *p; cap(b) >= n {
			b = b[:n]
			clear(b)
			return b
		}
	}
	return make([]truth, n)
}

func putMask(m []truth) {
	if cap(m) >= 4096 && frame.ReleaseScratch(m) {
		truthPool.Put(&m)
	}
}

func getLive(n int) []bool {
	if p, _ := livePool.Get().(*[]bool); p != nil {
		if b := *p; cap(b) >= n {
			b = b[:n]
			clear(b)
			return b
		}
	}
	return make([]bool, n)
}

func putLive(l []bool) {
	if cap(l) >= 4096 && frame.ReleaseScratchBools(l) {
		livePool.Put(&l)
	}
}
