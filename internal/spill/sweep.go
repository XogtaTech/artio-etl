package spill

import (
	"os"
	"path/filepath"
	"strings"
)

// A process that is killed cannot remove its own spill files. Nobody can read
// them without its key, which went with it (seal.go), but they take up the disk,
// and those of v1.7.5 and before hold rows in the clear. So each spill directory holds a file, lockName, that its
// process keeps locked for as long as it uses the directory. The kernel lets go
// of the lock when the process ends, however it ends, and no sooner; a later run
// that can take it knows the directory is nobody's. A pid would not say so: it
// is used again, and two containers that share a volume count their own.
const (
	dirPrefix = "artio-etl-spill-"
	lockName  = "lock"
)

// Sweep removes the spill directories under dir ("" is the OS temp directory)
// that a process which has since ended left behind, and returns them. It takes
// only a directory named by this package, owned by this user, whose lock file is
// there and free. One without a lock file was left by a version before v1.7.5
// or is being made at this moment, and is not touched. On a filesystem that is
// not a local disk, where another host's lock may not be seen, nothing is.
func Sweep(dir string) (removed []string, err error) {
	if dir == "" {
		dir = os.TempDir()
	}
	if !canLock(dir) {
		return nil, nil
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		if !e.IsDir() || !strings.HasPrefix(e.Name(), dirPrefix) { // a symlink is no directory here
			continue
		}
		path := filepath.Join(dir, e.Name())
		if !ownedByUs(path) {
			continue
		}
		lock, free := takeLock(filepath.Join(path, lockName))
		if !free {
			continue
		}
		rerr := os.RemoveAll(path)
		_ = lock.Close()
		if rerr != nil {
			if err == nil {
				err = rerr
			}
			continue
		}
		removed = append(removed, path)
	}
	return removed, err
}
