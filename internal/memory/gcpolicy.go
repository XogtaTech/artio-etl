package memory

import (
	"os"
	"runtime/debug"
	"strconv"
	"strings"
)

// The process's garbage-collection policy.
//
// Measured on the 5M-row function shapes (docs/COMPARISON-20261104.md), GOGC
// trades memory for time at a poor rate here: 200 and 400 bought 0-15% of wall
// time and cost 1.7x and 2.5x the peak RSS, and the ordering was not stable
// run to run. The engine already holds its large buffers (frames, Arrow
// batches) for a short, predictable time, so the default stays at Go's 100.
//
// What a default of 100 does not give is a ceiling. A soft limit does: with it
// the collector works harder as the heap nears the limit instead of letting
// the process be killed or swap, and it costs nothing below it. It is set to
// 80% of the memory the machine reports available, unless the run declares a
// budget, in which case a quarter above the budget is the limit (the budget
// bounds what the operators hold; the rest is the scan's read-ahead and the
// runtime's own).
//
// On a large machine the trade changes. Measured at 50M rows on a 48-thread,
// 755 GB host (docs/RIVALS.md, thirteenth round), GOGC 400 bought 6 to 20% on
// the shapes that allocate most (everything, explode_agg, join_window_agg) and
// nothing was slower, for roughly twice the RSS. The fourteenth round measured
// the same shapes at 200 against 400 on a 377 GB host, with the scan's
// read-ahead bounded: everything 1,844 against 1,978 ms for 34 against 54 GB,
// quality_gate 849 against 883 ms for 14 against 21 GB, join_window_agg 566
// against 635 ms for 9 against 13 GB, window_wide and filter_heavy level. The
// 400 tier bought nothing that round and cost up to 20 GB, so it is gone.
// The default percentage follows the memory the process may use (the host,
// or the cgroup limit when lower):
//
//	under 32 GiB     100  (laptops and small containers, unchanged)
//	32 GiB and up    200
//
// The soft limit above is what keeps a bigger heap from paging: the collector
// works harder as the heap nears 80% of the memory, whatever the percentage.
//
// Overrides, read once at start:
//
//	ARTIO_GOGC          an integer percentage, or "off" (only sensible with a limit)
//	ARTIO_MEMORY_LIMIT  bytes, or a size such as 6g; "off" removes the limit
//	ARTIO_LIVE_FACTOR   the live-heap multiple the limit follows (livelimit.go)
//
// The standard GOGC and GOMEMLIMIT variables still work and win over the
// defaults, but not over the ARTIO_ ones. An explicit GOGC also switches the
// size-based default percentage off.

// ApplyGCPolicy sets the process's GC percentage and soft memory limit.
// budget is the run's declared memory budget in bytes, or zero.
func ApplyGCPolicy(budget int64) {
	if v := strings.TrimSpace(os.Getenv("ARTIO_GOGC")); v != "" {
		if strings.EqualFold(v, "off") {
			debug.SetGCPercent(-1)
		} else if n, err := strconv.Atoi(v); err == nil {
			debug.SetGCPercent(n)
		}
	} else if os.Getenv("GOGC") == "" {
		if pct := DefaultGCPercent(Available()); pct != 100 {
			debug.SetGCPercent(pct)
		}
	}
	if v := strings.TrimSpace(os.Getenv("ARTIO_MEMORY_LIMIT")); v != "" {
		if strings.EqualFold(v, "off") {
			debug.SetMemoryLimit(1<<63 - 1)
			return
		}
		if n, err := ParseSize(v); err == nil && n > 0 {
			debug.SetMemoryLimit(n)
			return
		}
	}
	if os.Getenv("GOMEMLIMIT") != "" {
		return
	}
	var ceiling int64
	switch {
	case budget > 0:
		ceiling = budget + budget/4
	default:
		if avail := Available(); avail > 0 {
			ceiling = avail / 10 * 8
		}
	}
	if ceiling > 0 {
		debug.SetMemoryLimit(ceiling)
	}
	// Within that ceiling, a limit that follows the live heap (livelimit.go).
	factor := liveLimitFactor
	if v := strings.TrimSpace(os.Getenv("ARTIO_LIVE_FACTOR")); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			factor = f
		}
	}
	startLiveLimit(factor, 1<<30, ceiling)
}

// DefaultGCPercent is the collector percentage used when neither ARTIO_GOGC
// nor GOGC is set, for a process that may use avail bytes (0 when unknown).
func DefaultGCPercent(avail int64) int {
	const gib = 1 << 30
	if avail >= 32*gib {
		return 200
	}
	return 100
}
