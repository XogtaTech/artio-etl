package sources

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The EBCDIC plan keeps mainframeconv's own warnings (Config.Warnings) for
// the stream to carry and the run to record; a plain plan has none. The
// plan is tested directly because no option this engine accepts today
// (CheckFileSource's list) makes mainframeconv warn: the plumbing is there
// for the day one does.
func TestEBCDICPlanKeepsMainframeconvWarnings(t *testing.T) {
	dir, _ := generated(t)
	cpy, err := os.ReadFile(filepath.Join(dir, "txn.cpy"))
	if err != nil {
		t.Fatal(err)
	}
	plan := func(opts map[string]any) *ebcdicPlan {
		t.Helper()
		src, _ := ebcdicSource("txn.dat", opts)
		p, err := planEBCDIC(src, string(cpy), txnColumns)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	if p := plan(nil); len(p.warnings) != 0 {
		t.Fatalf("a plain plan warned: %q", p.warnings)
	}
	p := plan(map[string]any{"s3_endpoint": "http://store.example:9000"})
	if len(p.warnings) != 1 || !strings.Contains(p.warnings[0], "s3_endpoint http://store.example:9000 is plain http") {
		t.Fatalf("warnings: %q", p.warnings)
	}
}
