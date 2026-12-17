//go:build windows

package joins

import (
	"syscall"
	"time"
)

// processCPU is the CPU time this process has used, user and kernel, on every
// thread. Unlike the wall clock it does not grow while the process waits for a
// CPU that something else on the machine holds.
func processCPU() time.Duration {
	self, err := syscall.GetCurrentProcess()
	if err != nil {
		panic(err)
	}
	var c, e, k, u syscall.Filetime
	if err := syscall.GetProcessTimes(self, &c, &e, &k, &u); err != nil {
		panic(err)
	}
	// Filetime counts 100 ns intervals.
	ticks := func(f syscall.Filetime) int64 { return int64(f.HighDateTime)<<32 | int64(f.LowDateTime) }

	return time.Duration((ticks(k) + ticks(u)) * 100)
}
