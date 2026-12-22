//go:build windows

package localfs

import (
	"os"
	"strings"

	"golang.org/x/sys/windows"
)

// local are the filesystems of a disk of this host, on a fixed, removable
// or RAM drive.
var local = map[string]bool{"NTFS": true, "REFS": true, "FAT": true, "FAT32": true, "EXFAT": true}

func of(f *os.File) (FS, error) {
	h := windows.Handle(f.Fd())
	// The final path, after every link and junction: \\?\C:\... or
	// \\?\UNC\server\share\... for a share.
	buf := make([]uint16, windows.MAX_LONG_PATH)
	n, err := windows.GetFinalPathNameByHandle(h, &buf[0], uint32(len(buf)), 0)
	if err != nil {
		return FS{}, err
	}
	final := windows.UTF16ToString(buf[:n])
	if strings.HasPrefix(strings.ToUpper(final), `\\?\UNC\`) {
		return FS{Name: "a network share", Network: true}, nil
	}
	vol := make([]uint16, windows.MAX_LONG_PATH)
	p, err := windows.UTF16PtrFromString(final)
	if err != nil {
		return FS{}, err
	}
	if err := windows.GetVolumePathName(p, &vol[0], uint32(len(vol))); err != nil {
		return FS{}, err
	}
	name := make([]uint16, windows.MAX_PATH+1)
	if err := windows.GetVolumeInformationByHandle(h, nil, 0, nil, nil, nil, &name[0], uint32(len(name))); err != nil {
		return FS{}, err
	}
	return classify(windows.UTF16ToString(name), windows.GetDriveType(&vol[0])), nil
}

func classify(fsName string, drive uint32) FS {
	switch drive {
	case windows.DRIVE_REMOTE:
		return FS{Name: fsName + " (a network drive)", Network: true}
	case windows.DRIVE_FIXED, windows.DRIVE_REMOVABLE, windows.DRIVE_RAMDISK:
		if local[strings.ToUpper(fsName)] {
			return FS{Name: fsName, Local: true}
		}
	}
	if fsName == "" {
		fsName = "an unnamed filesystem"
	}
	if strings.Contains(strings.ToUpper(fsName), "FUSE") || strings.Contains(strings.ToUpper(fsName), "DOKAN") {
		return FS{Name: fsName, Network: true}
	}
	return FS{Name: fsName}
}
