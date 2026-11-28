package targets

import (
	"os"
	"testing"

	"github.com/xogtatech/artio-etl/internal/memory"
)

// The tests of the streamed merge exercise its partitioned path, so by default
// a first load does not hold its batches (firstload.go); the tests of that path
// say so (holdingFirstLoads).
func TestMain(m *testing.M) {
	mergeHold = func(memory.Budget) int64 { return 0 }
	os.Exit(m.Run())
}

func holdingFirstLoads(t *testing.T, bytes int64) {
	t.Helper()
	was := mergeHold
	mergeHold = func(memory.Budget) int64 { return bytes }
	t.Cleanup(func() { mergeHold = was })
}
