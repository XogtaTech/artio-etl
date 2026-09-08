package targets

import (
	"context"
	"testing"

	"github.com/xogtatech/snook-etl/internal/frame"
	"github.com/xogtatech/snook-etl/internal/memory"
)

// The streamed merge, bounded so it spills into every partition and fed one
// row at a time: a snapshot that leaves the unchanged key alone, closes the
// changed one and inserts the unseen one, with the closed history untouched.
//
// The rows are written out by hand here, which makes this a test of what the
// streamed merge does and not of the two merges agreeing — it never runs the
// resident one. TestTheStreamedAndResidentMergesLandTheSameTable is that
// comparison, over a batch wide enough to fill every partition. Both are worth
// having: this one says what the answer is, that one says the answer does not
// depend on the machine's memory.
func TestAStreamedSnapshotMergeLandsTheExpectedRows(t *testing.T) {
	for _, version := range []int{1, 2} {
		cat, tbl := historizedFixture(t, version)
		incoming := historyFrame(t, []histRow{
			{1, "London", true, 400, 0, "u"}, // unchanged
			{2, "Nice", true, 400, 0, "u"},   // changed
			{7, "Oslo", true, 400, 0, "u"},   // unseen: an insert
		})
		budget := memory.Budget{Allocated: 1 << 20, Dir: t.TempDir()}
		res, err := MergeIcebergStream(context.Background(), tbl,
			frame.Batches(incoming, 1), incoming.Fields, snapshotSpec(400), budget)
		if err != nil {
			t.Fatalf("v%d: %v", version, err)
		}
		if res.RowsUnchanged != 1 || res.RowsClosed != 1 || res.AbsentDeletes != 0 || res.RowsWritten != 3 {
			t.Fatalf("v%d: reported %+v", version, res)
		}
		got := historyContents(t, reload(t, cat))
		for _, want := range []string{
			"1=London/true/(null)/false", // untouched, still open
			"2=Lyon/false/400/false",     // closed by the change
			"2=Nice/true/(null)/false",   // the new version
			"2=Paris/false/200/false",    // history intact
			"7=Oslo/true/(null)/false",   // inserted
		} {
			if !slicesContain(got, want) {
				t.Fatalf("v%d: missing %s in %v", version, want, got)
			}
		}
	}
}

// An empty stream merges nothing and commits nothing.
func TestAStreamedMergeOfNothingCommitsNothing(t *testing.T) {
	cat, tbl := historizedFixture(t, 2)
	before := historyContents(t, tbl)
	empty := historyFrame(t, nil)
	res, err := MergeIcebergStream(context.Background(), tbl,
		frame.Of(empty), empty.Fields, snapshotSpec(400), memory.Budget{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	if res.RowsWritten != 0 {
		t.Fatalf("reported %+v", res)
	}
	if after := historyContents(t, reload(t, cat)); len(after) != len(before) {
		t.Fatalf("the table changed: %v -> %v", before, after)
	}
}
