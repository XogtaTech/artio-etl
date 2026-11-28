package sources

import (
	"sort"
	"testing"

	"github.com/xogtatech/artio-etl/internal/contract"
)

// Late materialisation keeps exactly the rows iceberg-go's reader and the
// engine's filters keep, whatever share of the rows that is and wherever the
// kept rows fall: nothing, a scattering of two percent, every other row, a run
// that crosses row-group and file boundaries, and everything. The filters read
// only id (and grp for the null case), so name, score, tags, at and n32 are
// decoded for the survivors alone.
func TestLateMaterialisationMatchesIcebergGo(t *testing.T) {
	cats := fastFixture(t)
	cols := []contract.Column{
		{Name: "id", Type: "bigint", Keep: true}, {Name: "grp", Type: "bigint", Keep: true},
		{Name: "name", Type: "string", Keep: true}, {Name: "score", Type: "double", Keep: true},
		{Name: "tags", Type: "array<string>", Keep: true}, {Name: "at", Type: "timestamp", Keep: true},
		{Name: "n32", Type: "int", Keep: true},
	}
	cases := []struct {
		name    string
		filters []string
	}{
		{"0 percent", []string{"id % 1000 = 1500"}},
		{"2 percent scattered", []string{"id % 50 = 7"}},
		{"50 percent alternating", []string{"id % 2 = 0"}},
		{"50 percent contiguous across files", []string{"id >= 7500"}},
		{"run across a row-group boundary", []string{"id >= 1990", "id < 2010"}},
		{"runs and gaps", []string{"id % 1000 < 20"}},
		{"100 percent", []string{"id >= 0"}},
		{"null filter column", []string{"grp IS NULL"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Setenv("ARTIO_ICEBERG_FASTSCAN", "0")
			want := fastRows(t, cats, cols, c.filters)
			t.Setenv("ARTIO_ICEBERG_FASTSCAN", "")
			for _, late := range []bool{true, false} {
				was := lateScan
				lateScan = late
				before := lateBatches.Load()
				got := fastRows(t, cats, cols, c.filters)
				lateScan = was
				if took := lateBatches.Load() - before; late != (took > 0) {
					t.Fatalf("late=%v but %d batches took the late path", late, took)
				}
				if len(got) != len(want) {
					t.Fatalf("late=%v: rows = %d, iceberg-go read %d", late, len(got), len(want))
				}
				sort.Strings(got)
				sort.Strings(want)
				for i := range want {
					if got[i] != want[i] {
						t.Fatalf("late=%v: row %d differs:\n got  %s\n want %s", late, i, got[i], want[i])
					}
				}
			}
		})
	}
}
