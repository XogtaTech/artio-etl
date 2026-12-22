package localfs

import (
	"runtime"
	"testing"
)

// A temporary directory of the test host is on a local disk where the
// filesystem is inspected, and on no other OS.
func TestATemporaryDirectoryIsLocal(t *testing.T) {
	fs, err := OfPath(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	inspected := runtime.GOOS == "linux" || runtime.GOOS == "darwin" || runtime.GOOS == "windows"
	if fs.Local != inspected || fs.Name == "" {
		t.Fatalf("%s: %+v", runtime.GOOS, fs)
	}
}
