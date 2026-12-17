//go:build unix

package joins

import (
	"syscall"
	"time"
)

// processCPU is the CPU time this process has used, user and system, on every
// thread. Unlike the wall clock it does not grow while the process waits for a
// CPU that something else on the machine holds.
func processCPU() time.Duration {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		panic(err)
	}

	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}
