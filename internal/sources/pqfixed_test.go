package sources

import (
	"sort"
	"testing"

	"github.com/xogtatech/artio-etl/internal/contract"
)

// The direct fixed-width decode gives the cells the Arrow record reader gives,
// nulls included (grp is null for every eleventh row, name for every
// thirteenth), for batches smaller than, equal to and larger than a row group,
// with and without filters (the filter columns are decoded directly, the rest
// late), and when nothing is left for the record reader to drive.
func TestDirectFixedDecodeMatchesTheArrowPath(t *testing.T) {
	cats := fastFixture(t)
	all := []contract.Column{
		{Name: "id", Type: "bigint", Keep: true}, {Name: "grp", Type: "bigint", Keep: true},
		{Name: "score", Type: "double", Keep: true}, {Name: "at", Type: "timestamp", Keep: true},
	}
	mixed := append(append([]contract.Column{}, all...),
		contract.Column{Name: "name", Type: "string", Keep: true},
		contract.Column{Name: "tags", Type: "array<string>", Keep: true},
		contract.Column{Name: "n32", Type: "int", Keep: true})
	for _, c := range []struct {
		name    string
		cols    []contract.Column
		batch   int
		filters []string
	}{
		{"default batch", mixed, 1 << 17, nil},
		{"batches of 7 rows", mixed, 7, nil},
		{"batches of 1000 (the row group)", mixed, 1000, nil},
		{"batches of 333", all, 333, nil},
		{"only fixed columns, one row a batch", all, 1, []string{"id % 97 = 3"}},
		{"filtered, late columns", mixed, 64, []string{"id % 50 = 7"}},
		{"null filter column", mixed, 100, []string{"grp IS NULL"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			was := fastBatchRows
			fastBatchRows = c.batch
			defer func() { fastBatchRows = was }()
			read := func(direct bool) []string {
				prev := directFixed
				directFixed = direct
				defer func() { directFixed = prev }()
				f, err := readFrame(t, cats, c.cols, ReadOptions{Filters: c.filters})
				if err != nil {
					t.Fatal(err)
				}
				return frameLines(f)
			}
			before := directFixedBatches.Load()
			want := read(false)
			if directFixedBatches.Load() != before {
				t.Fatal("the Arrow path took the direct decode")
			}
			got := read(true)
			if directFixedBatches.Load() == before {
				t.Fatal("the direct fixed decode was never taken")
			}
			if len(want) == 0 || len(got) != len(want) {
				t.Fatalf("rows = %d, the Arrow path read %d", len(got), len(want))
			}
			sort.Strings(got)
			sort.Strings(want)
			for i := range want {
				if got[i] != want[i] {
					t.Fatalf("row %d differs:\n got  %s\n want %s", i, got[i], want[i])
				}
			}
		})
	}
}
