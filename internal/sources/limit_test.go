package sources

import (
	"testing"

	"github.com/xogtatech/snook-etl/internal/contract"
	"github.com/xogtatech/snook-etl/internal/frame"
)

// Most dialects take a trailing LIMIT; SQL Server has none and takes TOP (n)
// after the SELECT, Oracle takes FETCH FIRST n ROWS ONLY.
func TestLimitSyntaxFollowsTheDialect(t *testing.T) {
	for _, d := range []string{"pgx", "mysql", "clickhouse", "trino", "snowflake", "databricks"} {
		top, tail := limitSyntax(d, 10)
		if top != "" || tail != " LIMIT 10" {
			t.Errorf("%s: top=%q tail=%q, want a trailing LIMIT", d, top, tail)
		}
	}
	if top, tail := limitSyntax("sqlserver", 10); top != "TOP (10) " || tail != "" {
		t.Errorf("sqlserver: top=%q tail=%q, want TOP (10)", top, tail)
	}
	// Oracle 12c's row-limiting clause.
	if top, tail := limitSyntax("oracle", 10); top != "" || tail != " FETCH FIRST 10 ROWS ONLY" {
		t.Errorf("oracle: top=%q tail=%q", top, tail)
	}
	if top, tail := limitSyntax("pgx", 0); top != "" || tail != "" {
		t.Errorf("no limit should render nothing, got %q/%q", top, tail)
	}
}

func TestLimitReachesTheQueryWithAndWithoutFilters(t *testing.T) {
	src := contract.Source{Kind: "jdbc", Table: "orders"}
	cols := []contract.Column{{Name: "id", Type: "bigint"}}
	conn := contract.Connection{}

	q, _, err := buildQueryWithFilters(src, cols, conn, nil, "pgx", 5)
	if err != nil {
		t.Fatal(err)
	}
	if want := `SELECT id FROM orders LIMIT 5`; q != want {
		t.Errorf("no filters: %q, want %q", q, want)
	}

	q, _, err = buildQueryWithFilters(src, cols, conn, []string{"id > 1"}, "pgx", 5)
	if err != nil {
		t.Fatal(err)
	}
	if want := `SELECT id FROM orders WHERE id > 1 LIMIT 5`; q != want {
		t.Errorf("with filters: %q, want %q", q, want)
	}

	q, _, err = buildQueryWithFilters(src, cols, conn, nil, "sqlserver", 5)
	if err != nil {
		t.Fatal(err)
	}
	if want := `SELECT TOP (5) id FROM orders`; q != want {
		t.Errorf("sqlserver: %q, want %q", q, want)
	}
}

// A document's own query is never rewritten: appending a clause to arbitrary
// SQL is wrong for a UNION and for anything that already limits. The stream cap
// is what holds there.
func TestModeSQLIsNotRewrittenByALimit(t *testing.T) {
	src := contract.Source{Kind: "jdbc", Mode: "sql", SQL: "select a from t union select b from u"}
	q, _, err := buildQueryWithFilters(src, nil, contract.Connection{}, nil, "pgx", 5)
	if err != nil {
		t.Fatal(err)
	}
	if q != src.SQL {
		t.Errorf("mode sql was rewritten: %q", q)
	}
}

func batchesOf(sizes ...int) frame.Stream {
	fields := []frame.Field{{Name: "n", Kind: frame.KindInt}}
	next := int64(0)
	return func(yield func(*frame.Frame, error) bool) {
		for _, n := range sizes {
			f := frame.New(fields)
			for i := 0; i < n; i++ {
				next++
				if err := f.Append([]frame.Value{frame.Int(next)}); err != nil {
					yield(nil, err)
					return
				}
			}
			if !yield(f, nil) {
				return
			}
		}
	}
}

// The cap holds across batch boundaries, truncating the batch that crosses it
// and never asking the source for another.
func TestLimitStreamTruncatesAtTheBoundary(t *testing.T) {
	for _, c := range []struct {
		limit    int
		sizes    []int
		want     int
		wantLast int64
	}{
		{5, []int{3, 3, 3}, 5, 5}, // stops mid-batch
		{3, []int{3, 3}, 3, 3},    // exactly a batch
		{100, []int{3, 3}, 6, 6},  // limit above the total
		{1, []int{4}, 1, 1},       // first row only
	} {
		got, last := 0, int64(0)
		for f, err := range limitStream(batchesOf(c.sizes...), c.limit) {
			if err != nil {
				t.Fatal(err)
			}
			got += f.NumRows()
			if f.NumRows() > 0 {
				last = f.At(f.NumRows()-1, 0).I
			}
		}
		if got != c.want || last != c.wantLast {
			t.Errorf("limit %d over %v: %d rows ending %d, want %d ending %d",
				c.limit, c.sizes, got, last, c.want, c.wantLast)
		}
	}
}

// Oracle folds an unquoted name to upper case, so a document that reads "id"
// is answered with "ID"; the stream's fields take the document's spelling.
func TestDeclaredCaseRestoresTheDocumentsSpelling(t *testing.T) {
	got := declaredCase([]string{"ID", "CUSTOMER", "EXTRA"}, []contract.Column{{Name: "id"}, {Name: "Customer"}})
	if got[0] != "id" || got[1] != "Customer" || got[2] != "EXTRA" {
		t.Errorf("%v", got)
	}
}
