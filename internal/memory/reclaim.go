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
//	SNOOK_NO_RECLAIM=1        switches it off
//	SNOOK_RECLAIM_FLOOR=2g    the garbage that makes a collection worth it (default 1g)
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
	reclaimFloor = envBytes("SNOOK_RECLAIM_FLOOR", 1<<30)
	noReclaim    = os.Getenv("SNOOK_NO_RECLAIM") == "1"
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
