package targets

import (
	"context"
	"runtime"
	"sort"
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/memory"
)

// The sharded merge and the serial one land the same table.
//
// Partitions are merged by several workers at once, and the whole case for
// that resting on hashing — a key's incoming rows and its open rows land in
// the same partition, so no two workers can touch the same key — is only worth
// as much as a test that runs both and compares. The rows are ordered before
// comparison because a merge names rows rather than sequencing them: which
// worker wrote which partition first is not a property of the answer.
//
// Enough keys to fill every partition, so the parallel path is doing real work
// rather than finding thirty-one empty partitions and one full one.
func TestTheShardedAndSerialMergesLandTheSameTable(t *testing.T) {
	// The merge uses at most GOMAXPROCS workers; eight for the length of the
	// test, so the sharded path is the same on a four-CPU runner as here.
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(8))
	rows := make([]histRow, 0, 300)
	for i := 1; i <= 300; i++ {
		city := "Lyon"
		switch i % 3 {
		case 0:
			city = "Nice" // a change: closes the open version and opens one
		case 1:
			city = "Lyon" // unchanged where the fixture already says Lyon
		default:
			city = "Oslo"
		}
		rows = append(rows, histRow{int64(i), city, true, 400, 0, "u"})
	}

	var serial, sharded []string
	var serialRes, shardedRes *MergeResult
	for _, workers := range []int{1, 8} {
		cat, tbl := historizedFixture(t, 2)
		incoming := historyFrame(t, rows)
		spec := snapshotSpec(400)
		spec.Workers = workers
		budget := memory.Budget{Allocated: 1 << 20, Dir: t.TempDir()}
		res, err := MergeIcebergStream(context.Background(), tbl,
			frame.Batches(incoming, 16), incoming.Fields, spec, budget)
		if err != nil {
			t.Fatalf("workers=%d: %v", workers, err)
		}
		got := historyContents(t, reload(t, cat))
		sort.Strings(got)
		if workers == 1 {
			serial, serialRes = got, res
		} else {
			sharded, shardedRes = got, res
		}
	}

	if len(serial) != len(sharded) {
		t.Fatalf("serial landed %d rows, sharded %d", len(serial), len(sharded))
	}
	for i := range serial {
		if serial[i] != sharded[i] {
			t.Fatalf("row %d: serial %q, sharded %q", i, serial[i], sharded[i])
		}
	}
	if serialRes.RowsWritten != shardedRes.RowsWritten ||
		serialRes.RowsClosed != shardedRes.RowsClosed ||
		serialRes.RowsUnchanged != shardedRes.RowsUnchanged ||
		serialRes.AbsentDeletes != shardedRes.AbsentDeletes ||
		serialRes.RowsDeleted != shardedRes.RowsDeleted {
		t.Fatalf("counts differ: serial %+v, sharded %+v", serialRes, shardedRes)
	}
	if shardedRes.Workers != 8 {
		t.Fatalf("sharded merge reported %d workers", shardedRes.Workers)
	}
	if serialRes.Workers != 1 {
		t.Fatalf("serial merge reported %d workers", serialRes.Workers)
	}
}

// A bounded budget holds the worker count down, because each worker holds a
// partition of both sides while it merges. A ceiling that cannot fit two of
// them merges one at a time rather than exceeding it.
func TestABoundedBudgetLimitsTheMergeWorkers(t *testing.T) {
	cases := []struct {
		budget    int64
		partBytes int64
		ceiling   int
		want      int
	}{
		{0, 1 << 20, 16, min(16, maxProcs())},       // unbounded: the machine
		{1 << 30, 1 << 20, 16, min(16, maxProcs())}, // room for everyone
		{4 << 20, 1 << 20, 16, 2},                   // room for two
		{1 << 20, 1 << 20, 16, 1},                   // room for none: still one
	}
	for _, c := range cases {
		got := mergeWorkers(0, c.ceiling, memory.Budget{Allocated: c.budget}, c.partBytes)
		if got != c.want {
			t.Fatalf("budget %d, partition %d: %d workers, want %d",
				c.budget, c.partBytes, got, c.want)
		}
	}
	// An explicit count is honoured, up to the partition count.
	if got := mergeWorkers(4, 32, memory.Budget{}, 1<<20); got != 4 {
		t.Fatalf("explicit 4 gave %d", got)
	}
	if got := mergeWorkers(64, 16, memory.Budget{}, 1<<20); got != 16 {
		t.Fatalf("explicit 64 against a ceiling of 16 gave %d", got)
	}
}

func maxProcs() int { return runtime.GOMAXPROCS(0) }
