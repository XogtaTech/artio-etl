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

// L1-2: validate and delivery check the same filesystem. A base that does not
// exist yet is judged by its nearest existing parent's filesystem, where it
// would be created, and the reason says it does not exist yet (delivery
// refuses it until it does); under a network mount it is protected as an
// existing base there would be. A path that cannot be a directory, or whose
// filesystem cannot be read, is protected.
func TestALocalBaseThatDoesNotExistIsJudgedByItsNearestExistingParent(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "a-file")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	d := &contract.Deliver{Connection: "files", Kind: "file"}
	ask := func(base string) (string, string) {
		t.Helper()
		conns := &contract.Connections{Connections: map[string]contract.Connection{"files": {Driver: "file", BasePath: base}}}
		policy, why, err := ForConnection(conns, d, "")
		if err != nil {
			t.Fatal(err)
		}
		return policy, why
	}
	real := fsOfPath
	t.Cleanup(func() { fsOfPath = real })
	var asked string
	fsOfPath = func(p string) (localfs.FS, error) {
		asked = p
		return localfs.FS{Name: "nfs", Network: true}, nil
	}
	missing := filepath.Join(dir, "missing", "sub")
	if policy, why := ask(missing); policy != Protected || !strings.Contains(why, "nfs") || !strings.Contains(why, "does not exist yet") || asked != dir {
		t.Errorf("missing base under a network mount: %s (%s), asked %q", policy, why, asked)
	}
	fsOfPath = real
	if policy, why := ask(missing); policy != Permitted || !strings.Contains(why, "does not exist yet") {
		t.Errorf("missing base on a local disk: %s (%s)", policy, why)
	}
	for _, base := range []string{file, filepath.Join(file, "sub")} {
		if policy, why := ask(base); policy != Protected || !strings.Contains(why, "is not a directory") {
			t.Errorf("%s: %s (%s)", base, policy, why)
		}
	}
	fsOfPath = func(string) (localfs.FS, error) { return localfs.FS{}, os.ErrPermission }
	if policy, why := ask(dir); policy != Protected || !strings.Contains(why, "could not be read") {
		t.Errorf("unreadable: %s (%s)", policy, why)
	}
}
