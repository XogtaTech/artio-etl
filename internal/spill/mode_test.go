package spill

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// Spilled files hold the rows themselves, so they are readable by their owner
// and nobody else.
//
// The directory they sit in is 0700 and that would be enough on an ordinary
// machine. It is not the whole story: --spill-dir points a run at whatever an
// operator gives it, and on a shared volume the parent's mode is theirs to set.
// A file that is safe on its own does not depend on that.
func TestSpilledFilesAreNotReadableByOthers(t *testing.T) {
	fields := []frame.Field{{Name: "pan", Kind: frame.KindString}}
	root := t.TempDir()
	r, err := NewRun(root, "modes", 2, fields, 8)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	found := 0
	err = filepath.Walk(root, func(p string, fi os.FileInfo, err error) error {
		if err != nil || fi.IsDir() {
			return err
		}
		found++
		if m := fi.Mode().Perm(); m&0o077 != 0 {
			t.Errorf("%s is mode %04o — readable beyond its owner, and it holds rows", p, m)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if found == 0 {
		t.Fatal("no spill files were created; the test checked nothing")
	}
}
