package transforms

import (
	"os"
	"sort"
	"strings"
	"testing"
)

// TestDumpNames writes the registry to a file when DUMP_TRANSFORMS is set, so
// the coverage report is driven by what is actually registered rather than by
// grepping for register( calls, which cannot see the loop registrations.
func TestDumpNames(t *testing.T) {
	path := os.Getenv("DUMP_TRANSFORMS")
	if path == "" {
		t.Skip("set DUMP_TRANSFORMS to a path to dump the registry")
	}
	n := Names()
	sort.Strings(n)
	if err := os.WriteFile(path, []byte(strings.Join(n, "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Logf("wrote %d names to %s", len(n), path)
}
