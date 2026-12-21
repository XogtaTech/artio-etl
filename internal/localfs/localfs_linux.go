//go:build linux

package localfs

import (
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

// local are the statfs magic numbers of filesystems on a disk (or in memory)
// of this host (linux/magic.h).
var local = map[int64]string{
	0xEF53:     "ext2/ext3/ext4",
	0x58465342: "xfs",
	0x9123683E: "btrfs",
	0x01021994: "tmpfs",
	0x858458F6: "ramfs",
	0x2FC12FC1: "zfs",
	0xF2F52010: "f2fs",
	0x794C7630: "overlayfs",
	0x52654973: "reiserfs",
	0x3153464A: "jfs",
	0xCA451A4E: "bcachefs",
	0x4D44:     "vfat",
	0x2011BAB0: "exfat",
	0x5346544E: "ntfs",
	0x7366746E: "ntfs3",
}

// network are filesystems that reach another system, named for the message.
var network = map[int64]string{
	0x6969:     "nfs",
	0x517B:     "smb",
	0xFF534D42: "cifs",
	0xFE534D42: "smb2",
	0x65735546: "fuse",
	0x01021997: "9p",
	0x00C36400: "ceph",
	0x5346414F: "afs",
	0x6B414653: "kafs",
	0x73757245: "coda",
	0x564C:     "ncp",
	0x01161970: "gfs2",
	0x7461636F: "ocfs2",
	0x0BD00BD0: "lustre",
	0x47504653: "gpfs",
	0x13661366: "orangefs",
	0x19830326: "fhgfs",
	0xAAD7AAEA: "panfs",
}

func of(f *os.File) (FS, error) {
	var st unix.Statfs_t
	if err := unix.Fstatfs(int(f.Fd()), &st); err != nil {
		return FS{}, err
	}
	return classify(int64(st.Type)), nil
}

func classify(magic int64) FS {
	magic &= 0xFFFFFFFF
	if name, ok := local[magic]; ok {
		return FS{Name: name, Local: true}
	}
	if name, ok := network[magic]; ok {
		return FS{Name: name, Network: true}
	}
	return FS{Name: fmt.Sprintf("an unrecognised filesystem (statfs type 0x%x)", magic)}
}
