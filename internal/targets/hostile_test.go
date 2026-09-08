package targets

import (
	"context"
	"fmt"
	"testing"

	"github.com/xogtatech/snook-etl/internal/frame"
	"github.com/xogtatech/snook-etl/internal/memory"
)

// The streamed merge under the shape its design assumes away.
//
// The merge partitions both sides to disk and holds one partition of each at a
// time, which is what makes it usable on a pod. The rows it supersedes are the
// exception: they accumulate across every partition and stay resident until
// the commit. The package comment calls them "its changes, not the table", and
// for a delta merge arriving with a day's updates that is exactly right.
//
// The shape that is not a delta is a snapshot that changes a tracked column on
// every key — a full reload, a source that rewrote a field, a system migrated
// from one code list to another. Then every open row is superseded, the
// accumulator is the table, and the one thing the streamed merge does not
// bound is the thing that grew.
//
// It cannot be spilled without work this does not do, so the claim made here
// is the weaker true one rather than the stronger false one: the merge reports
// what it held, and a run that did not fit says so.
func wideHistory(t *testing.T, keys int, city func(i int) string) []histRow {
	t.Helper()
	rows := make([]histRow, 0, keys)
	for i := 1; i <= keys; i++ {
		rows = append(rows, histRow{int64(i), city(i), true, 400, 0, "u"})
	}

	return rows
}

func TestAMergeThatSupersedesEverythingReportsWhatItHeld(t *testing.T) {
	cat, tbl := historizedFixture(t, 2)

	// Seed a history wide enough to matter, then change every one of its keys.
	seed := historyFrame(t, wideHistory(t, 4_000, func(i int) string {
		return fmt.Sprintf("old-%s", pad(i))
	}))
	if _, err := MergeIceberg(context.Background(), tbl, seed, snapshotSpec(300)); err != nil {
		t.Fatalf("seed: %v", err)
	}
	tbl = reload(t, cat)

	changed := historyFrame(t, wideHistory(t, 4_000, func(i int) string {
		return fmt.Sprintf("new-%s", pad(i))
	}))
	const budget = 64 << 10
	res, err := MergeIcebergStream(context.Background(), tbl,
		frame.Batches(changed, 256), changed.Fields, snapshotSpec(400),
		memory.Budget{Allocated: budget, Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("merge: %v", err)
	}

	// Every key had its tracked column changed, so every open row is closed
	// and a new version opened. If that is not what happened the fixture is
	// not exercising the shape.
	if res.RowsClosed != 4_000 {
		t.Fatalf("closed %d rows, want all 4000 — the fixture is not superseding everything", res.RowsClosed)
	}
	if res.Held <= 0 {
		t.Fatal("the merge reported holding nothing; the peak is not being measured")
	}
	if res.Held > budget && !res.OverBudget {
		t.Errorf("held %s under a %s budget and did not report it",
			memory.FormatSize(res.Held), memory.FormatSize(budget))
	}
	// And the figure has to be about the accumulator, not a rounding of one
	// partition: four thousand superseded rows are far more than a
	// thirty-second of the incoming side.
	if res.Held < int64(budget) {
		t.Errorf("held %s, which is under the %s budget though four thousand superseded rows "+
			"were resident; the accumulator is not in the figure",
			memory.FormatSize(res.Held), memory.FormatSize(budget))
	}
}

// A delta merge — the shape the design was written for — stays inside the
// budget, so the report above means something when it appears.
func TestADeltaMergeStaysWithinBudget(t *testing.T) {
	cat, tbl := historizedFixture(t, 2)
	seed := historyFrame(t, wideHistory(t, 4_000, func(i int) string {
		return fmt.Sprintf("old-%s", pad(i))
	}))
	if _, err := MergeIceberg(context.Background(), tbl, seed, snapshotSpec(300)); err != nil {
		t.Fatalf("seed: %v", err)
	}
	tbl = reload(t, cat)

	// Ten keys changed out of four thousand, which is what a day looks like.
	delta := historyFrame(t, wideHistory(t, 10, func(i int) string {
		return fmt.Sprintf("new-%s", pad(i))
	}))
	const budget = 1 << 20
	res, err := MergeIcebergStream(context.Background(), tbl,
		frame.Batches(delta, 4), delta.Fields, deltaTrackingSpec(),
		memory.Budget{Allocated: budget, Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("merge: %v", err)
	}
	if res.RowsClosed != 10 {
		t.Fatalf("closed %d rows, want 10", res.RowsClosed)
	}
	if res.OverBudget {
		t.Errorf("a ten-row delta against four thousand open rows reported holding %s, "+
			"over a %s budget — this is the shape the streamed merge is for",
			memory.FormatSize(res.Held), memory.FormatSize(budget))
	}
}

// deltaTrackingSpec is an SCD2 merge with no snapshot completeness: keys the
// batch does not mention are left open, which is what makes a delta a delta.
func deltaTrackingSpec() MergeSpec {
	s := scd2Spec()
	s.TrackedColumns = []string{"city"}

	return s
}

func pad(i int) string { return fmt.Sprintf("%040d", i) }
