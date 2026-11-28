package memory

import (
	"os"
	"runtime"
	"runtime/metrics"
)

// Reclaim runs a collection at a phase boundary where a large transient has
// just died: the window plan's scratch once the plan is built, the fused
// pass's interleaved buffers once they are split, the collected batches
// once the frame holds them. The collector's goal is a multiple of the live
// heap it last saw, and it last saw the transient alive; left alone it lets
// the next phase allocate that much again on top before it runs, which is
// what put window_wide at 16 to 34 GB resident for a 7 GB live set at 50M
// rows (fourteenth round). A collection here costs tens of milliseconds on
// 48 threads and is skipped while the heap is small, where it would cost
// more than it saves.
//
//	ARTIO_NO_RECLAIM=1        switches it off
//	ARTIO_RECLAIM_FLOOR=2g    the garbage that makes a collection worth it (default 1g)
//
// What a collection costs is not the collection. Its goal afterwards is a
// multiple of what it found live, which at a boundary is the run's smallest
// point; the runtime's scavenger returns what the heap holds above that goal,
// and the next phase faults the pages back in, every thread at once. The first
// run in a process does not pay this (its heap is growing, and the goal sits
// above what is mapped); runs after it in the same process pay it at every
// boundary, 1.5 to 2x on join_window_agg and window_wide at 50M rows on 48
// threads (sixteenth round). Nothing the program can set changes what the
// runtime does after a collection: a collection between runs and holding the
// percentage so the goal stays where the heap stood were both measured and
// gained nothing. Transparent huge pages on the host (`always`) take the
// fault cost away, and the README says so; one pipeline per process, as the
// CLI runs, never sees it.
//
// A collection costs in proportion to the live heap (50 to 70 ms on a 48-thread
// box with a 5 GB live set) and buys in proportion to the garbage it takes
// back, so it runs only when at least reclaimFloor has accumulated since the
// last one: join_window_agg at 50M, three collections for little, went from
// 478 to 688 ms before the floor and back with it.
func Reclaim() {
	if noReclaim {
		return
	}
	s := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}, {Name: "/gc/heap/live:bytes"}}
	metrics.Read(s)
	if s[0].Value.Kind() != metrics.KindUint64 || s[1].Value.Kind() != metrics.KindUint64 {
		return
	}
	objects, live := s[0].Value.Uint64(), s[1].Value.Uint64()
	if objects < live+reclaimFloor {
		return
	}
	runtime.GC()
}

var (
	reclaimFloor = envBytes("ARTIO_RECLAIM_FLOOR", 1<<30)
	noReclaim    = os.Getenv("ARTIO_NO_RECLAIM") == "1"
)

// envBytes reads a size such as 2g from the environment, or returns def.
func envBytes(name string, def uint64) uint64 {
	if v := os.Getenv(name); v != "" {
		if n, err := ParseSize(v); err == nil && n > 0 {
			return uint64(n)
		}
	}
	return def
}
