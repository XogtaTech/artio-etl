//go:build linux

package localfs

import "testing"

func TestLinuxFilesystemTypes(t *testing.T) {
	for magic, want := range map[int64]FS{
		0xEF53:     {Name: "ext2/ext3/ext4", Local: true},
		0x58465342: {Name: "xfs", Local: true},
		0x6969:     {Name: "nfs", Network: true},
		0xFF534D42: {Name: "cifs", Network: true},
		0xFE534D42: {Name: "smb2", Network: true},
		0x65735546: {Name: "fuse", Network: true},
		0x01021997: {Name: "9p", Network: true},
		0x00C36400: {Name: "ceph", Network: true},
	} {
		if got := classify(magic); got != want {
			t.Errorf("0x%x: %+v, want %+v", magic, got, want)
		}
	}
	if got := classify(0x12345678); got.Local || got.Name != "an unrecognised filesystem (statfs type 0x12345678)" {
		t.Errorf("unknown: %+v", got)
	}
	// statfs reports f_type sign-extended on some architectures.
	if got := classify(int64(int32(-0x00ACB2BE))); got.Name != "cifs" {
		t.Errorf("sign-extended cifs: %+v", got)
	}
}
