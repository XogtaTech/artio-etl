package memory

import (
	"runtime/debug"
	"runtime/metrics"
	"time"
)

// The soft limit in gcpolicy.go is a fraction of the machine, which on a
// 755 GB host is no bound at all: with the percentage at 400 the heap grows
// to five times what is live, and a 50M-row shape that holds about 16 GB was
// measured at 82 GB resident (docs/RIVALS.md, thirteenth round). The figure a
// host that size should see is a multiple of the data, not of the host.
//
// So a limit can follow the live heap. Every few milliseconds the controller
// reads the live heap the last collection found and sets the soft limit to a
// multiple of it, within a floor (small runs are left alone) and the ceiling
// the policy already chose. Above the limit the collector works harder.
//
// Measured at 50M rows on the 48-thread, 377 GB box (fourteenth round) it is
// not the right tool: at a multiple of 3 the limit is where the collector runs
// all the time, and everything took 3,076 ms against 1,844 at GOGC 200 for
// the same 34 GB; at 5 it saved 5 GB of 54 and cost nothing, which GOGC 200
// does better. So it is off by default and the percentage carries the trade;
// the knob stays for a host where a hard ceiling matters more than the time.
//
//	ARTIO_LIVE_FACTOR   the multiple (default 0, off)
const liveLimitFactor = 0.0

// startLiveLimit runs the controller until the process ends. ceiling is the
// limit the policy set; the controller never raises above it.
func startLiveLimit(factor float64, floor, ceiling int64) {
	if factor <= 0 || ceiling <= 0 {
		return
	}
	go func() {
		sample := []metrics.Sample{{Name: "/gc/heap/live:bytes"}}
		var current int64 = ceiling
		t := time.NewTicker(10 * time.Millisecond)
		defer t.Stop()
		for range t.C {
			metrics.Read(sample)
			if sample[0].Value.Kind() != metrics.KindUint64 {
				return
			}
			live := int64(float64(sample[0].Value.Uint64()) * factor)
			want := min(max(live, floor), ceiling)
			// Move only on a change worth a call: a tenth either way.
			if want > current+current/10 || want < current-current/10 {
				debug.SetMemoryLimit(want)
				current = want
			}
		}
	}()
}
