package egress

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/localfs"
)

// B-01 (pentest 2026-12-21): a local base is permitted by default only when
// it is on a local disk. A base that is, or is a symlink to, a network or
// FUSE mount is protected, and validate says why.
func TestALocalBaseOnANetworkFilesystemIsProtected(t *testing.T) {
	real := fsOfPath
	t.Cleanup(func() { fsOfPath = real })
	share := t.TempDir()
	base := filepath.Join(t.TempDir(), "out")
	if err := os.Symlink(share, base); err != nil {
		t.Fatal(err)
	}
	var asked string
	fsOfPath = func(p string) (localfs.FS, error) {
		asked = p
		return localfs.FS{Name: "cifs", Network: true}, nil
	}
	conns := &contract.Connections{Connections: map[string]contract.Connection{"files": {Driver: "file", BasePath: base}}}
	d := &contract.Deliver{Connection: "files", Kind: "file"}
	policy, why, err := ForConnection(conns, d, "")
	if err != nil || policy != Protected || !strings.Contains(why, "cifs") || asked != base {
		t.Fatalf("%s (%s, %v), asked %q", policy, why, err, asked)
	}
	// Stated permitted by the environment, it is permitted.
	conns.Connections["files"] = contract.Connection{Driver: "file", BasePath: base, Egress: Permitted}
	if policy, why, _ := ForConnection(conns, d, ""); policy != Permitted {
		t.Fatalf("%s (%s)", policy, why)
	}
	// A filesystem not recognised as a local disk is not one either.
	fsOfPath = func(string) (localfs.FS, error) { return localfs.FS{Name: "an unrecognised filesystem"}, nil }
	conns.Connections["files"] = contract.Connection{Driver: "file", BasePath: base}
	if policy, why, _ := ForConnection(conns, d, ""); policy != Protected {
		t.Fatalf("%s (%s)", policy, why)
	}
	// The real thing: a temporary directory of this host is a local disk.
	fsOfPath = real
	conns.Connections["files"] = contract.Connection{Driver: "file", BasePath: share}
	if policy, why, _ := ForConnection(conns, d, ""); policy != Permitted {
		t.Fatalf("a temporary directory: %s (%s)", policy, why)
	}
}
