package sources

import (
	"net/url"
	"testing"
)

// A connection's file URL names a local directory on every OS. On Windows
// file:///C:/data must become C:/data, not /C:/data (which joins to the
// invalid \C:\data), and file://server/share is a UNC share.
func TestFileURLPath(t *testing.T) {
	for _, c := range []struct{ goos, in, want string }{
		{"linux", "file:///srv/landing", "/srv/landing"},
		{"darwin", "file:///Users/x/landing", "/Users/x/landing"},
		{"windows", "file:///C:/Users/x/landing", "C:/Users/x/landing"},
		{"windows", "file:///c:/landing", "c:/landing"},
		{"windows", "file://localhost/C:/landing", "C:/landing"},
		{"windows", "file://server/share/landing", `\\server\share\landing`},
		{"windows", "file:///landing", "/landing"},
	} {
		u, err := url.Parse(c.in)
		if err != nil {
			t.Fatal(err)
		}
		if got := fileURLPath(u, c.goos); got != c.want {
			t.Errorf("%s %s: got %q, want %q", c.goos, c.in, got, c.want)
		}
	}
}
