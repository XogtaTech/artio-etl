// Package localfs says whether an open directory is on a local disk of the
// run host.
//
// A file delivery to a local directory may receive revealed (clear) values
// without its connection stating egress "permitted": the run is already on
// the host (internal/egress). That holds only for a disk of the host. A
// directory that is, or lies under, a mount of a network or FUSE filesystem
// (NFS, SMB/CIFS, 9p, Ceph, an S3 or other FUSE mount, virtiofs) sends what is
// written to it to another system, whatever its path looks like.
//
// The answer comes from the filesystem holding the open directory (fstatfs),
// not from its path, so a symlink or a mount on the way cannot change it.
// Only filesystems known to be local disks count as local: an unrecognised
// type, or an OS on which the type is not inspected, is not local.
package localfs

import (
	"os"
	"path/filepath"
)

// FS is the filesystem an open directory or file is on.
type FS struct {
	// Name is the filesystem type, as the OS names it (ext4, apfs, nfs,
	// fuse, ...), or a description when it is not recognised.
	Name string
	// Local is set only for a filesystem known to be a disk of this host.
	Local bool
	// Network is set for a filesystem known to reach another system: a
	// network filesystem or a FUSE mount.
	Network bool
}

// Of is the filesystem the open file f is on.
func Of(f *os.File) (FS, error) { return of(f) }

// OfPath opens p, following symlinks, and reports the filesystem it is on.
func OfPath(p string) (FS, error) {
	f, err := os.Open(filepath.Clean(p))
	if err != nil {
		return FS{}, err
	}
	defer f.Close()
	return of(f)
}
