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
// A cgroup limit would be the better bound inside a container and is not read
// here; on a host without one this is the same number.
func Available() int64 {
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
