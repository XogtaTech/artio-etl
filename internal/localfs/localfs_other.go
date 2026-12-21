//go:build !linux && !darwin && !windows

package localfs

import (
	"os"
	"runtime"
)

// On this OS the filesystem type is not inspected, so nothing is taken for a
// local disk.
func of(*os.File) (FS, error) {
	return FS{Name: "a filesystem not inspected on " + runtime.GOOS}, nil
}
