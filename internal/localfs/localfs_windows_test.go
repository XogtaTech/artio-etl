//go:build windows

package localfs

import (
	"testing"

	"golang.org/x/sys/windows"
)

func TestWindowsFilesystemTypes(t *testing.T) {
	cases := []struct {
		fs             string
		drive          uint32
		local, network bool
	}{
		{"NTFS", windows.DRIVE_FIXED, true, false},
		{"ReFS", windows.DRIVE_FIXED, true, false},
		{"exFAT", windows.DRIVE_REMOVABLE, true, false},
		{"NTFS", windows.DRIVE_REMOTE, false, true},
		{"FUSE-sshfs", windows.DRIVE_FIXED, false, true},
		{"Dokan", windows.DRIVE_FIXED, false, true},
		{"CDFS", windows.DRIVE_CDROM, false, false},
	}
	for _, c := range cases {
		got := classify(c.fs, c.drive)
		if got.Local != c.local || got.Network != c.network {
			t.Errorf("%s on drive type %d: %+v", c.fs, c.drive, got)
		}
	}
}
