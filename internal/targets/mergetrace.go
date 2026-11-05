package targets

import (
	"fmt"
	"os"
	"time"
)

// SNOOK_MERGE_TRACE=1 prints the stages of an Iceberg merge (the scan of open
// rows, the frame build, the data-file write, the equality-delete write, the
// commit) with their wall time on stderr, one line each. It is for profiling
// a merge, not part of its behaviour.
var mergeTraceOn = os.Getenv("SNOOK_MERGE_TRACE") != ""

// stage returns a function that, called, prints the time since stage was.
func stage(name string) func(extra ...any) {
	if !mergeTraceOn {
		return func(...any) {}
	}
	start := time.Now()
	return func(extra ...any) {
		fmt.Fprintf(os.Stderr, "merge-trace %-28s %8.0f ms %v\n", name, float64(time.Since(start).Microseconds())/1000, extra)
	}
}
