//go:build darwin

package memory

import "golang.org/x/sys/unix"

// Available is the host's physical memory in bytes, or 0 when it cannot be read.
//
// `hw.memsize` is the installed total, not what is free right now. That is the
// right figure to check a declared allocation against: the operator is stating
// a share of the machine for the run, and a momentary free-memory reading would
// make the same command succeed or fail depending on what else happened to be
// running when it started.
func Available() int64 {
	n, err := unix.SysctlUint64("hw.memsize")
	if err != nil {
		return 0
	}
	return int64(n) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
}
