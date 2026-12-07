package targets

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"

	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icecatalog "github.com/xogtatech/artio-ingest/third_party/iceberg-go/catalog"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/memory"
)

// A merge's data files are written by the parallel writers (mergewrite.go) and
// committed by path. This proves the table that results is the one iceberg-go's
// own writer lands (ARTIO_ICEBERG_FASTWRITE=0), for each encoding, resident and
// streamed, with the properties a commit carries, and that the direct path is
// what ran.

func fastMergeOutcome(t *testing.T, fast bool, run func(t *testing.T) []string) ([]string, int64) {
	t.Helper()
	if fast {
		t.Setenv("ARTIO_ICEBERG_FASTWRITE", "1")
	} else {
		t.Setenv("ARTIO_ICEBERG_FASTWRITE", "0")
	}
	before := fastMergeCommits.Load()
	got := run(t)
	return got, fastMergeCommits.Load() - before
}

func sameBothWays(t *testing.T, name string, run func(t *testing.T) []string) {
	t.Helper()
	t.Run(name, func(t *testing.T) {
		slow, n := fastMergeOutcome(t, false, run)
		if n != 0 {
			t.Fatalf("the direct write ran %d times with it switched off", n)
		}
		fast, n := fastMergeOutcome(t, true, run)
		if n == 0 {
			t.Fatal("the direct write did not run")
		}
		if len(fast) == 0 {
			t.Fatal("nothing was written; the comparison proves nothing")
		}
		if strings.Join(fast, "\n") != strings.Join(slow, "\n") {
			t.Fatalf("direct write landed\n%s\niceberg-go landed\n%s", strings.Join(fast, "\n"), strings.Join(slow, "\n"))
		}
	})
}

func TestTheDirectMergeWriteLandsWhatIcebergGoLands(t *testing.T) {
	ctx := context.Background()
	big := func() [][2]any {
		var rows [][2]any
		for i := int64(1); i <= 40; i++ {
			rows = append(rows, [2]any{i * 2, fmt.Sprintf("new-%d", i)}) // evens update, none inserted beyond 80
		}
		rows = append(rows, [2]any{int64(1000), "added"})
		return rows
	}
	for _, tc := range []struct {
		name    string
		version int
		enc     string
	}{{"cow", 1, EncodingCopyOnWrite}, {"mor", 2, EncodingMergeOnRead}} {
		sameBothWays(t, tc.name+"/replace", func(t *testing.T) []string {
			cat, tbl := customerFixture(t, tc.version)
			// grow the table so several files and key ranges exist
			var seed [][2]any
			for i := int64(10); i < 80; i++ {
				seed = append(seed, [2]any{i, "seed"})
			}
			if _, err := MergeIceberg(ctx, tbl, frameOf(t, seed), MergeSpec{Keys: []string{"cust_id"}, Strategy: tc.enc, Retention: RetainNothing}); err != nil {
				t.Fatal(err)
			}
			tbl = reload(t, cat)
			if _, err := MergeIceberg(ctx, tbl, frameOf(t, big()), MergeSpec{
				Keys: []string{"cust_id"}, Strategy: tc.enc, Retention: RetainNothing,
				SnapshotProps: iceberg.Properties{"artio.test": "snap"},
				TableProps:    iceberg.Properties{"artio.test.table": "tbl"},
			}); err != nil {
				t.Fatal(err)
			}
			tbl = reload(t, cat)
			if got := tbl.Properties()["artio.test.table"]; got != "tbl" {
				t.Fatalf("table property = %q", got)
			}
			if got := tbl.CurrentSnapshot().Summary.Properties["artio.test"]; got != "snap" {
				t.Fatalf("snapshot property = %q", got)
			}
			return contents(t, tbl)
		})
		sameBothWays(t, tc.name+"/truncate-first", func(t *testing.T) []string {
			cat, tbl := customerFixture(t, tc.version)
			if _, err := MergeIceberg(ctx, tbl, frameOf(t, [][2]any{{int64(2), "Lyon"}, {int64(9), "Oslo"}}), MergeSpec{
				Keys: []string{"cust_id"}, Strategy: tc.enc, Retention: RetainNothing, TruncateFirst: true,
			}); err != nil {
				t.Fatal(err)
			}
			return contents(t, reload(t, cat))
		})
		sameBothWays(t, tc.name+"/history-resident", func(t *testing.T) []string {
			cat, tbl := historizedFixture(t, tc.version)
			f := historyFrame(t, mergeInput())
			spec := snapshotSpec(400)
			spec.Strategy = tc.enc
			if _, err := MergeIceberg(ctx, tbl, f, spec); err != nil {
				t.Fatal(err)
			}
			return historyContents(t, reload(t, cat))
		})
		sameBothWays(t, tc.name+"/history-streamed", func(t *testing.T) []string {
			cat, tbl := historizedFixture(t, tc.version)
			f := historyFrame(t, mergeInput())
			spec := snapshotSpec(400)
			spec.Strategy = tc.enc
			if _, err := MergeIcebergStream(ctx, tbl, frame.Batches(f, 37), f.Fields, spec, memory.Budget{}); err != nil {
				t.Fatal(err)
			}
			got := historyContents(t, reload(t, cat))
			sort.Strings(got)
			return got
		})
	}

	// A copy-on-write merge into a table that holds equality deletes from a
	// merge-on-read one: the rewrite must read the files as the table does,
	// deletes applied, or the rows they removed come back. iceberg-go's own
	// rewrite does not apply them (it reads the file without its delete files
	// and so brings 2=Paris back), which is why this is checked against the
	// expected table and not against that path.
	t.Run("mor-then-cow", func(t *testing.T) {
		cat, tbl := customerFixture(t, 2)
		if _, err := MergeIceberg(ctx, tbl, frameOf(t, [][2]any{{int64(2), "Lyon"}, {int64(7), "Rome"}}), MergeSpec{
			Keys: []string{"cust_id"}, Strategy: EncodingMergeOnRead, Retention: RetainNothing,
		}); err != nil {
			t.Fatal(err)
		}
		tbl = reload(t, cat)
		if _, err := MergeIceberg(ctx, tbl, frameOf(t, [][2]any{{int64(3), "Bonn"}, {int64(8), "Kyiv"}}), MergeSpec{
			Keys: []string{"cust_id"}, Strategy: EncodingCopyOnWrite, Retention: RetainNothing,
		}); err != nil {
			t.Fatal(err)
		}
		got := strings.Join(contents(t, reload(t, cat)), ",")
		if want := "1=London,2=Lyon,3=Bonn,7=Rome,8=Kyiv"; got != want {
			t.Fatalf("got %s, want %s", got, want)
		}
	})

	// The same sequence with the direct write switched off, so the copy-on-write
	// merge is iceberg-go's own rewrite. That rewrite used to read a data file
	// without its delete files, bringing the row a merge-on-read merge had
	// removed (2=Paris) back; the vendored fork carries the upstream fix
	// (apache/iceberg-go 1df76d8). Nothing here may take the direct path.
	t.Run("mor-then-cow/iceberg-go-fallback", func(t *testing.T) {
		got, n := fastMergeOutcome(t, false, func(t *testing.T) []string {
			cat, tbl := customerFixture(t, 2)
			if _, err := MergeIceberg(ctx, tbl, frameOf(t, [][2]any{{int64(2), "Lyon"}, {int64(7), "Rome"}}), MergeSpec{
				Keys: []string{"cust_id"}, Strategy: EncodingMergeOnRead, Retention: RetainNothing,
			}); err != nil {
				t.Fatal(err)
			}
			tbl = reload(t, cat)
			if _, err := MergeIceberg(ctx, tbl, frameOf(t, [][2]any{{int64(3), "Bonn"}, {int64(8), "Kyiv"}}), MergeSpec{
				Keys: []string{"cust_id"}, Strategy: EncodingCopyOnWrite, Retention: RetainNothing,
			}); err != nil {
				t.Fatal(err)
			}
			return contents(t, reload(t, cat))
		})
		if n != 0 {
			t.Fatalf("the direct write ran %d times with it switched off", n)
		}
		if want := "1=London,2=Lyon,3=Bonn,7=Rome,8=Kyiv"; strings.Join(got, ",") != want {
			t.Fatalf("got %s, want %s (a deleted row came back through iceberg-go's rewrite)", strings.Join(got, ","), want)
		}
	})
}

// emptyHistorized is historizedFixture's table with nothing in it.
func emptyHistorized(t *testing.T, version int) (icecatalog.Catalog, *icetable.Table) {
	t.Helper()
	cat, tbl := historizedFixture(t, version)
	// Truncate it: a merge of nothing superseded, written first.
	_ = tbl
	ctx := context.Background()
	cat2, err := icecatalog.Load(ctx, "lake", iceberg.Properties{"type": "hadoop", "warehouse": t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	if err := cat2.CreateNamespace(ctx, icetable.Identifier{"dim"}, nil); err != nil {
		t.Fatal(err)
	}
	t2, err := cat2.CreateTable(ctx, icetable.Identifier{"dim", "customers"}, tbl.Schema(),
		icecatalog.WithProperties(iceberg.Properties{"format-version": fmt.Sprint(version)}))
	if err != nil {
		t.Fatal(err)
	}
	_ = cat
	return cat2, t2
}

// A first load held and written as it arrives lands the table the partitioned
// merge lands, including when a delete turns up after the rows of its key were
// written, and when rows carry no key.
func TestAHeldFirstLoadLandsWhatThePartitionedMergeLands(t *testing.T) {
	ctx := context.Background()
	rows := func(withDelete bool) []histRow {
		var in []histRow
		for i := int64(1); i <= 300; i++ {
			in = append(in, histRow{i, fmt.Sprintf("c%d", i), true, 10, 0, "u"})
		}
		if withDelete {
			in = append(in, histRow{7, "gone", true, 20, 0, "d"}, histRow{250, "gone", true, 20, 0, "d"})
		}
		return in
	}
	for _, withDelete := range []bool{false, true} {
		for _, tc := range []struct {
			name string
			enc  string
			v    int
		}{{"cow", EncodingCopyOnWrite, 2}, {"mor", EncodingMergeOnRead, 2}} {
			name := fmt.Sprintf("%s/delete=%v", tc.name, withDelete)
			var landed [3][]string
			var results [3]*MergeResult
			// 0 never holds; 1 GiB holds it all; the third holds two batches and
			// then gives them to the spill.
			mid := historyFrame(t, rows(false)[:64]).Bytes() * 5 / 2
			for i, hold := range []int64{0, 1 << 30, mid} {
				t.Run(fmt.Sprintf("%s/hold=%d", name, hold), func(t *testing.T) {
					holdingFirstLoads(t, hold)
					cat, tbl := emptyHistorized(t, tc.v)
					f := historyFrame(t, rows(withDelete))
					// a row with no key at all
					if err := f.Append([]frame.Value{frame.NullOf(frame.KindInt), frame.Str("nokey"), frame.Bool(true), frame.Int(10), frame.NullOf(frame.KindInt), frame.Bool(false), frame.Str("u")}); err != nil {
						t.Fatal(err)
					}
					spec := scd2Spec()
					spec.Strategy = tc.enc
					before := fastMergeCommits.Load()
					res, err := MergeIcebergStream(ctx, tbl, frame.Batches(f, 64), f.Fields, spec, memory.Budget{})
					if err != nil {
						t.Fatal(err)
					}
					if hold == 1<<30 && res.Partitions != 0 {
						t.Fatalf("the load was partitioned (%d) with a hold of %d", res.Partitions, hold)
					}
					if hold != 1<<30 && res.Partitions == 0 {
						t.Fatalf("the load was not partitioned with a hold of %d", hold)
					}
					if fastMergeCommits.Load() == before {
						t.Fatal("not written by the direct writers")
					}
					got := historyContents(t, reload(t, cat))
					sort.Strings(got)
					landed[i], results[i] = got, res
				})
			}
			if len(landed[0]) == 0 {
				t.Fatalf("%s: nothing landed", name)
			}
			for k := 1; k < 3; k++ {
				if strings.Join(landed[0], "\n") != strings.Join(landed[k], "\n") {
					t.Fatalf("%s: hold %d landed\n%v\npartitioned landed\n%v", name, k, landed[k], landed[0])
				}
				a, b := results[0], results[k]
				if a.RowsWritten != b.RowsWritten || a.MissingDeletes != b.MissingDeletes || a.RowsClosed != b.RowsClosed {
					t.Fatalf("%s: counts differ: partitioned %+v hold %d %+v", name, a, k, b)
				}
			}
			b := results[1]
			if withDelete && b.MissingDeletes == 0 {
				t.Fatalf("%s: the deletes were not counted", name)
			}
		}
	}
}
