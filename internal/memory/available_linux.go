//go:build linux

package memory

import (
	"bufio"
	"os"
	"strconv"
	"strings"
)

// Available is the host's physical memory in bytes, or 0 when it cannot be read.
//
// `MemTotal` rather than `MemAvailable`, for the reason given in the darwin
// build: the budget is a declared share of the machine, so it is checked
// against what the machine has rather than against what it happens to have
// spare at the moment the run starts.
//
// A cgroup limit lower than the host's memory wins, so a container is sized by
// what it may use.
func Available() int64 {
	host := hostTotal()
	if c := cgroupLimit(); c > 0 && (host == 0 || c < host) {
		return c
	}
	return host
}

// cgroupLimit is the cgroup v2 (or v1) memory limit, or 0 when there is none.
func cgroupLimit() int64 {
	for _, p := range []string{"/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory/memory.limit_in_bytes"} {
		b, err := os.ReadFile(p) // #nosec G304 -- p is one of the two constant cgroup paths in the loop above, never input
		if err != nil {
			continue
		}
		n, err := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
		if err != nil || n <= 0 || n >= 1<<60 {
			continue
		}
		return n
	}
	return 0
}

func hostTotal() int64 {
	f, err := os.Open("/proc/meminfo")
	if err != nil {
		return 0
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, "MemTotal:") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			return 0
		}
		kb, err := strconv.ParseInt(fields[1], 10, 64)
		if err != nil {
			return 0
		}
		return kb * 1024
	}
	return 0
}
