package targets

import (
	"context"
	"fmt"
	"sort"
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/memory"
)

// The two merges are two implementations, and they have to land one table.
//
// MergeIceberg takes the whole batch in hand. MergeIcebergStream takes it a
// batch at a time, partitions both the incoming rows and the table's open rows
// to disk by a hash of the key, and merges those partitions in parallel. They share
// historyMergeFrames and nothing else: the partitioning, the spill encoding
// and the order rows come back in are the streamed path's own.
//
// How many partitions it uses is decided by the memory budget — eight when the
// budget is unbounded, thirty-two when it is not — so the number of partitions
// a merge runs with is an operational fact about the machine. If the answer
// depended on it, a history table would come out differently on a smaller box.
//
// The test that claimed this before compared the streamed merge against a
// list of expected rows written by hand and never ran the resident one. A
// hand-written list is a third implementation, and agreeing with it is not the
// same claim as the two agreeing with each other: it holds only for the rows
// somebody thought to write down.
func mergeCase(t *testing.T, name string, incoming []histRow, batchRows int, budget memory.Budget,
	streamed bool) ([]string, *MergeResult) {
	t.Helper()
	cat, tbl := historizedFixture(t, 2)
	f := historyFrame(t, incoming)

	var res *MergeResult
	var err error
	if streamed {
		res, err = MergeIcebergStream(context.Background(), tbl,
			frame.Batches(f, batchRows), f.Fields, snapshotSpec(400), budget)
	} else {
		res, err = MergeIceberg(context.Background(), tbl, f, snapshotSpec(400))
	}
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	got := historyContents(t, reload(t, cat))
	// The table is a set of rows; the two paths need not write them in one
	// order, and Iceberg does not promise one back. What must match is which
	// rows are there.
	sort.Strings(got)

	return got, res
}

// mergeInput is a batch wide enough that thirty-two partitions are all in use
// and several keys land in each, with every case the merge distinguishes:
// unchanged, changed, unseen, and a key the table has never had.
func mergeInput() []histRow {
	rows := make([]histRow, 0, 200)
	for i := int64(1); i <= 200; i++ {
		city := fmt.Sprintf("city-%03d", i)
		if i%3 == 0 {
			// A third of them repeat what the fixture already holds for the
			// keys it has, which is the unchanged case.
			city = "London"
		}
		rows = append(rows, histRow{i, city, true, 400, 0, "u"})
	}

	return rows
}

func TestTheStreamedAndResidentMergesLandTheSameTable(t *testing.T) {
	incoming := mergeInput()
	want, wantRes := mergeCase(t, "resident", incoming, 0, memory.Budget{}, false)
	if len(want) == 0 {
		t.Fatal("the resident merge landed nothing; the comparison would prove nothing")
	}

	for _, c := range []struct {
		name   string
		batch  int
		budget memory.Budget
	}{
		// Unbounded: eight partitions, nothing spills to disk.
		{"streamed, unbounded budget", 64, memory.Budget{Dir: t.TempDir()}},
		// Bounded: thirty-two partitions, and small enough to spill.
		{"streamed, bounded budget", 64, memory.Budget{Allocated: 64 << 10, Dir: t.TempDir()}},
		// One row per batch, which is the arrival pattern a slow source gives
		// and the one that exercises the batch boundary on every row.
		{"streamed, one row a batch", 1, memory.Budget{Allocated: 64 << 10, Dir: t.TempDir()}},
	} {
		got, res := mergeCase(t, c.name, incoming, c.batch, c.budget, true)
		if len(got) != len(want) {
			t.Fatalf("%s: landed %d rows, the resident merge lands %d", c.name, len(got), len(want))
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("%s: row %d is %q, the resident merge gives %q", c.name, i, got[i], want[i])
			}
		}
		// The counts are what a run manifest reports and what an operator
		// reads, so they are part of the answer rather than commentary on it.
		if res.RowsWritten != wantRes.RowsWritten || res.RowsClosed != wantRes.RowsClosed ||
			res.RowsUnchanged != wantRes.RowsUnchanged || res.RowsDeleted != wantRes.RowsDeleted {
			t.Errorf("%s: reported written=%d closed=%d unchanged=%d deleted=%d; the resident merge reports %d/%d/%d/%d",
				c.name, res.RowsWritten, res.RowsClosed, res.RowsUnchanged, res.RowsDeleted,
				wantRes.RowsWritten, wantRes.RowsClosed, wantRes.RowsUnchanged, wantRes.RowsDeleted)
		}
	}
}
