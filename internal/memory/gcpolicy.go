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
// Overrides, read once at start:
//
//	SNOOK_GOGC          an integer percentage, or "off" (only sensible with a limit)
//	SNOOK_MEMORY_LIMIT  bytes, or a size such as 6g; "off" removes the limit
//
// The standard GOGC and GOMEMLIMIT variables still work and win over the
// defaults, but not over the SNOOK_ ones.

// ApplyGCPolicy sets the process's GC percentage and soft memory limit.
// budget is the run's declared memory budget in bytes, or zero.
func ApplyGCPolicy(budget int64) {
	if v := strings.TrimSpace(os.Getenv("SNOOK_GOGC")); v != "" {
		if strings.EqualFold(v, "off") {
			debug.SetGCPercent(-1)
		} else if n, err := strconv.Atoi(v); err == nil {
			debug.SetGCPercent(n)
		}
	}
	if v := strings.TrimSpace(os.Getenv("SNOOK_MEMORY_LIMIT")); v != "" {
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
	switch {
	case budget > 0:
		debug.SetMemoryLimit(budget + budget/4)
	default:
		if avail := Available(); avail > 0 {
			debug.SetMemoryLimit(avail / 10 * 8)
		}
	}
}
