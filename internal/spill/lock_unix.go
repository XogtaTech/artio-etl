//go:build unix

package spill

import (
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"

	"github.com/xogtatech/artio-etl/internal/localfs"
)

func canLock(dir string) bool {
	fs, err := localfs.OfPath(dir)
	return err == nil && fs.Local
}

func ownedByUs(path string) bool {
	var st unix.Stat_t
	return unix.Lstat(path, &st) == nil && st.Uid == uint32(os.Geteuid()) // #nosec G115 -- a uid is 32 bits
}

func tryLock(f *os.File) error { return unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB) }

// holdLock makes dir's lock file, already locked when it first has its name, so
// that no sweep finds it free. Where the filesystem has no locks the directory
// has no lock file, and a sweep leaves it alone.
func holdLock(dir string) (*os.File, error) {
	tmp := filepath.Join(dir, lockName+".new")
	f, err := os.OpenFile(tmp, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600) // #nosec G304 -- a fixed name inside the run's own fresh spill directory
	if err != nil {
		return nil, err
	}
	if tryLock(f) != nil {
		_ = f.Close()
		return nil, os.Remove(tmp)
	}
	if err := os.Rename(tmp, filepath.Join(dir, lockName)); err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}

// takeLock locks an existing lock file, and says no when a live process holds
// it, when it is not there, or when the name has come to mean another file.
func takeLock(path string) (*os.File, bool) {
	f, err := os.OpenFile(path, os.O_RDWR|unix.O_NOFOLLOW, 0) // #nosec G304 -- the fixed lock name inside a directory this package named and this user owns
	if err != nil {
		return nil, false
	}
	if tryLock(f) == nil {
		held, err1 := f.Stat()
		named, err2 := os.Lstat(path)
		if err1 == nil && err2 == nil && os.SameFile(held, named) {
			return f, true
		}
	}
	_ = f.Close()
	return nil, false
}
