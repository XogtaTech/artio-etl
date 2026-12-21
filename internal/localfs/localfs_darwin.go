//go:build darwin

package localfs

import (
	"os"
	"strings"

	"golang.org/x/sys/unix"
)

// local are the filesystem types of a disk of this host. The mount must also
// carry MNT_LOCAL.
var local = map[string]bool{"apfs": true, "hfs": true, "msdos": true, "exfat": true, "ufs": true}

func of(f *os.File) (FS, error) {
	var st unix.Statfs_t
	if err := unix.Fstatfs(int(f.Fd()), &st); err != nil {
		return FS{}, err
	}
	return classify(unix.ByteSliceToString(st.Fstypename[:]), st.Flags&unix.MNT_LOCAL != 0), nil
}

func classify(name string, mntLocal bool) FS {
	if local[name] && mntLocal {
		return FS{Name: name, Local: true}
	}
	switch {
	case name == "smbfs", name == "nfs", name == "afpfs", name == "webdav", name == "cifs", name == "ftp",
		strings.Contains(name, "fuse"):
		return FS{Name: name, Network: true}
	}
	if name == "" {
		name = "an unnamed filesystem"
	}
	if !mntLocal {
		return FS{Name: name + " (not a local mount)", Network: true}
	}
	return FS{Name: name}
}
