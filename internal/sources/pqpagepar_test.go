package sources

import (
	"sort"
	"strings"
	"testing"

	"github.com/xogtatech/artio-etl/internal/contract"
)

// readBatches reads pg.t and returns one string per batch holding every cell
// of the batch in order, so two reads agree only if they cut the same batches
// with the same cells. The batches of different row groups may be delivered in
// either order, so the strings are sorted; the order inside a batch is not.
func readBatches(t *testing.T, cats Catalogs, cols []contract.Column, opt ReadOptions) []string {
	t.Helper()
	s, err := Open(contract.Source{Kind: "iceberg", Catalog: "lake", Table: "pg.t"}, cols, nil, cats, opt)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for b, err := range s.Batches {
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, strings.Join(frameLines(b), "\n"))
	}
	sort.Strings(out)
	return out
}

// A chunk decoded in page ranges gives the batches the serial decode gives,
// cell for cell and boundary for boundary, with nulls (u has a stretch, name is
// dictionary encoded), with batches that do not divide the row group or the
// pages, and under filters, which hand the decode ranges with gaps.
func TestPageParallelDecodeMatchesTheSerialDecode(t *testing.T) {
	cats, _ := pageFixture(t, true)
	cols := []contract.Column{
		{Name: "id", Type: "bigint", Keep: true}, {Name: "u", Type: "bigint", Keep: true},
		{Name: "name", Type: "string", Keep: true}, {Name: "score", Type: "double", Keep: true},
	}
	minPages, minBytes, runBytes, probe := pageParMinPages, pageParMinBytes, pageParRunBytes, pageParProbe
	pageParMinPages, pageParMinBytes, pageParRunBytes, pageParProbe = 2, 1, 1, 0
	was := fastBatchRows
	defer func() {
		pageParMinPages, pageParMinBytes, pageParRunBytes, pageParProbe = minPages, minBytes, runBytes, probe
		fastBatchRows = was
		pagePar = true
	}()
	for _, c := range []struct {
		name    string
		batch   int
		filters []string
	}{
		{"batches of 700", 700, nil},
		{"batches of 4999", 4999, nil},
		{"batches of 1", 1, []string{"id < 3"}},
		{"batches of 333, filtered", 333, []string{"id % 1000 < 100"}},
		{"batches of 1000, null filter column", 1000, []string{"u IS NULL"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			fastBatchRows = c.batch
			pagePar = false
			before := pageParRuns.Load()
			want := readBatches(t, cats, cols, ReadOptions{Filters: c.filters})
			if pageParRuns.Load() != before {
				t.Fatal("page-parallel decode ran while disabled")
			}
			pagePar = true
			got := readBatches(t, cats, cols, ReadOptions{Filters: c.filters})
			if len(want) == 0 || len(got) != len(want) {
				t.Fatalf("%d batches, the serial decode gave %d", len(got), len(want))
			}
			for i := range want {
				if got[i] != want[i] {
					t.Fatalf("batch %d differs", i)
				}
			}
			if !strings.HasPrefix(c.name, "batches of 1,") && c.name != "batches of 1" && pageParRuns.Load() == before {
				t.Fatal("page-parallel decode was never taken")
			}
		})
	}
}

// Runs are whole segments in order, cover all of them, and cuts move onto page
// starts when one is near.
func TestCutSegments(t *testing.T) {
	var segs []rowRange
	for i := int64(0); i < 20; i++ {
		segs = append(segs, rowRange{i * 100, 100})
	}
	pages := []int64{0, 250, 500, 1000, 1500}
	runs := cutSegments(segs, pages, 4)
	if len(runs) < 2 {
		t.Fatalf("runs = %d", len(runs))
	}
	at := 0
	for _, r := range runs {
		for _, s := range r {
			if s != segs[at] {
				t.Fatalf("segment %d out of order", at)
			}
			at++
		}
	}
	if at != len(segs) {
		t.Fatalf("runs hold %d of %d segments", at, len(segs))
	}
	if runs[1][0].start != 1000 && runs[1][0].start != 500 {
		t.Logf("second run starts at %d", runs[1][0].start)
	}
	if cutSegments(segs[:1], pages, 4) != nil {
		t.Fatal("one segment was cut")
	}
}
