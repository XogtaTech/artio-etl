//go:build darwin

package localfs

import "testing"

func TestDarwinFilesystemTypes(t *testing.T) {
	cases := []struct {
		name     string
		mntLocal bool
		local    bool
		network  bool
	}{
		{"apfs", true, true, false},
		{"hfs", true, true, false},
		{"apfs", false, false, true},
		{"smbfs", false, false, true},
		{"nfs", false, false, true},
		{"macfuse", true, false, true},
		{"osxfuse", true, false, true},
		{"webdav", false, false, true},
		{"devfs", true, false, false},
	}
	for _, c := range cases {
		got := classify(c.name, c.mntLocal)
		if got.Local != c.local || got.Network != c.network {
			t.Errorf("%s local=%v: %+v", c.name, c.mntLocal, got)
		}
	}
}
