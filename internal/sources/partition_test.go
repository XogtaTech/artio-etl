package sources

import (
	"encoding/json"
	"hash/fnv"
	"os"
	"regexp"
	"strconv"
	"testing"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// bounds reads the page numbers back out of a predicate, as (lo, hi) with -1
// standing for an unbounded end.
func bounds(t *testing.T, clause string) (int64, int64) {
	t.Helper()
	lo, hi := int64(-1), int64(-1)
	for _, m := range regexp.MustCompile(`(>=|<) '\((\d+),0\)'::tid`).FindAllStringSubmatch(clause, -1) {
		n, err := strconv.ParseInt(m[2], 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		if m[1] == ">=" {
			lo = n
		} else {
			hi = n
		}
	}
	return lo, hi
}

// Every row has to be read exactly once. The ranges must therefore start open
// below, end open above, and meet without a gap or an overlap in between —
// a gap silently drops rows and an overlap silently duplicates them.
func TestPageRangesCoverTheTableExactlyOnce(t *testing.T) {
	for _, c := range []struct {
		pages   int64
		readers int
	}{
		{1024, 2}, {1024, 4}, {1000, 3}, {1001, 7}, {4096, 8}, {1024, 1024},
	} {
		parts := pageRanges(c.pages, c.readers)
		if len(parts) == 0 {
			t.Errorf("%d pages over %d readers produced nothing", c.pages, c.readers)
			continue
		}
		if lo, _ := bounds(t, parts[0]); lo != -1 {
			t.Errorf("%d/%d: the first range starts at page %d, not the start of the table",
				c.pages, c.readers, lo)
		}
		if _, hi := bounds(t, parts[len(parts)-1]); hi != -1 {
			t.Errorf("%d/%d: the last range stops at page %d, so rows written past "+
				"the last analyze would be missed", c.pages, c.readers, hi)
		}
		for i := 1; i < len(parts); i++ {
			_, prevHi := bounds(t, parts[i-1])
			lo, _ := bounds(t, parts[i])
			if lo != prevHi {
				t.Errorf("%d/%d: range %d ends at %d and range %d starts at %d",
					c.pages, c.readers, i-1, prevHi, i, lo)
			}
		}
	}
}

// A reader with no pages to read is a wasted connection and an empty query.
func TestPageRangesDropsReadersWithNothingToDo(t *testing.T) {
	parts := pageRanges(3, 8)
	if len(parts) != 3 {
		t.Fatalf("3 pages over 8 readers gave %d ranges, want 3", len(parts))
	}
	if _, hi := bounds(t, parts[len(parts)-1]); hi != -1 {
		t.Fatalf("the surviving last range is still bounded above at %d", hi)
	}
}

// Splitting into one piece is not a split; the caller should take the plain
// single-connection path instead of paying for the machinery.
func TestPageRangesRefusesASplitOfOne(t *testing.T) {
	if got := pageRanges(1024, 1); got != nil {
		t.Fatalf("one reader produced %v, want nil", got)
	}
	if got := pageRanges(1, 4); got != nil {
		t.Fatalf("a one-page table produced %v, want nil", got)
	}
}

// checksum is order-independent, because a partitioned read deliberately does
// not preserve the order rows arrive in. It still catches a dropped row, a
// duplicated one, a lost null and a mistyped cell.
func checksum(f *frame.Frame) (uint64, int) {
	var sum uint64
	for i := 0; i < f.NumRows(); i++ {
		h := fnv.New64a()
		for c := range f.Fields {
			v := f.At(i, c)
			if v.Null {
				h.Write([]byte{0})
			} else {
				h.Write([]byte(v.String()))
			}
			h.Write([]byte{1})
		}
		sum += h.Sum64()
	}
	return sum, f.NumRows()
}

func streamChecksum(t *testing.T, s *Streamed) (uint64, int) {
	t.Helper()
	var sum uint64
	var rows int
	for f, err := range s.Batches {
		if err != nil {
			t.Fatal(err)
		}
		c, n := checksum(f)
		sum += c
		rows += n
	}
	return sum, rows
}

// The whole point of splitting a read is that it is invisible downstream apart
// from the ordering. A ctid range that is off by a page would drop or duplicate
// rows silently, which is exactly the failure this has to rule out.
func TestAPartitionedReadReturnsTheSameRows(t *testing.T) {
	path := os.Getenv("ARTIO_ETL_BENCH_CONNECTIONS")
	if path == "" {
		t.Skip("set ARTIO_ETL_BENCH_CONNECTIONS to a connections file")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var conns contract.Connections
	if err := json.Unmarshal(raw, &conns); err != nil {
		t.Fatal(err)
	}

	src := contract.Source{
		Kind: "jdbc", Connection: "finance_pg", Mode: "table", Table: "bench.customers",
	}
	cols := benchColumns(99, "cs")

	single, err := Open(src, cols, &conns, nil, ReadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	wantSum, wantRows := streamChecksum(t, single)

	for _, readers := range []int{2, 4, 8} {
		split, err := Open(src, cols, &conns, nil, ReadOptions{Readers: readers})
		if err != nil {
			t.Fatal(err)
		}
		gotSum, gotRows := streamChecksum(t, split)
		if gotRows != wantRows {
			t.Errorf("%d readers returned %d rows, one returned %d", readers, gotRows, wantRows)
		}
		if gotSum != wantSum {
			t.Errorf("%d readers returned different data (checksum %d against %d)",
				readers, gotSum, wantSum)
		}
	}
}

// The describe query of a partitioned read is the table query closed with a
// false condition. It once lost the space before WHERE/AND ("...eventsWHERE
// false", "...NOT NULLAND false"), which failed every multi-reader read.
func TestDescribeQueryOfAPartitionedReadIsWellFormed(t *testing.T) {
	cols := []contract.Column{{Name: "id", Type: "bigint", Keep: true}}
	src := contract.Source{Kind: "jdbc", Table: "bench.events"}

	plain, _, err := buildQueryWithFilters(src, cols, contract.Connection{}, nil, "pgx", 0)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := describeQuery(plain, false, true), `SELECT id FROM bench.events WHERE false`; got != want {
		t.Errorf("no filters: %q, want %q", got, want)
	}
	filtered, _, err := buildQueryWithFilters(src, cols, contract.Connection{}, []string{"id > 5"}, "pgx", 0)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := describeQuery(filtered, true, true), filtered+" AND false"; got != want {
		t.Errorf("with filters: %q, want %q", got, want)
	}
	if got := describeQuery(filtered, true, false); got != filtered {
		t.Errorf("a single connection describes the query itself, got %q", got)
	}
	if got, want := partQuery(filtered, "AND", "ctid < '(5,0)'::tid"), filtered+" AND ctid < '(5,0)'::tid"; got != want {
		t.Errorf("reader query %q, want %q", got, want)
	}
}

// A document's numPartitions is the read's parallelism unless the caller
// chose; it is what the PySpark engine hands Spark's JDBC reader.
func TestDeclaredReaders(t *testing.T) {
	src := func(v any) contract.Source {
		if v == nil {
			return contract.Source{}
		}
		return contract.Source{Options: map[string]any{"numPartitions": v}}
	}
	cases := []struct {
		name    string
		src     contract.Source
		callers int
		want    int
	}{
		{"nothing declared", src(nil), 0, 0},
		{"declared as text", src("8"), 0, 8},
		{"declared as a number", src(float64(24)), 0, 24},
		{"one is a single connection", src("1"), 0, 0},
		{"not a number", src("eight"), 0, 0},
		{"the caller wins", src("8"), 24, 24},
	}
	for _, c := range cases {
		if got := declaredReaders(c.src, c.callers); got != c.want {
			t.Errorf("%s: %d, want %d", c.name, got, c.want)
		}
	}
}
