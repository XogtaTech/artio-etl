package predicate

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// writeFakeOracle writes an executable that ignores its stdin and prints a
// canned oracle answer, standing in for scripts/spark_filter_oracle.py.
func writeFakeOracle(t *testing.T, answer string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "fake_oracle.sh")
	body := "#!/bin/sh\ncat >/dev/null\necho 'JVM chatter on stdout'\necho '" + answer + "'\n"
	if err := os.WriteFile(p, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestSparkOraclePlumbing(t *testing.T) {
	fake := writeFakeOracle(t, `{"a > 1":{"ids":[2,3]},"bad(":{"err":"ParseException: boom"}}`)
	t.Setenv("SQL_INVENTORY_SPARK_CMD", fake)
	mk, why := locateSpark("/nonexistent")
	if mk == nil {
		t.Fatalf("locateSpark: %s", why)
	}
	got := runOracle(t, mk(), []candidate{ok("a > 1"), refused("bad(")}, "/x.csv", false)
	if g := got["a > 1"]; !sameIDs(g.IDs, []int32{2, 3}) || g.Err != "" {
		t.Fatalf("a > 1: %+v", got["a > 1"])
	}
	if got["bad("].Err == "" {
		t.Fatalf("bad(: %+v", got["bad("])
	}

	duck := oracleAnswer{IDs: []int32{2, 3}}
	cases := []struct {
		name         string
		duck, spark  oracleAnswer
		engine       []int32
		wantS, wantD string
	}{
		{"all agree", duck, oracleAnswer{IDs: []int32{2, 3}}, []int32{2, 3}, "match", "same"},
		{"engine follows spark", duck, oracleAnswer{IDs: []int32{2}}, []int32{2}, "match", "DUCKDB!=SPARK (duckdb 2 rows, spark 1)"},
		{"engine differs", duck, oracleAnswer{IDs: []int32{2, 3}}, []int32{3}, "DIFF (engine 1 rows, spark 2)", "same"},
		{"spark errors", duck, oracleAnswer{Err: "x"}, []int32{3}, "spark error: x", "DUCKDB!=SPARK (one side errors)"},
		{"both error", oracleAnswer{Err: "y"}, oracleAnswer{Err: "x"}, []int32{3}, "spark error: x", "both error"},
	}
	for _, c := range cases {
		s, d := threeWay(true, true, c.duck, c.spark, c.engine, true)
		if s != c.wantS || d != c.wantD {
			t.Errorf("%s: got %q / %q, want %q / %q", c.name, s, d, c.wantS, c.wantD)
		}
	}
	if s, d := threeWay(true, true, duck, oracleAnswer{IDs: []int32{1}}, nil, false); s != "1 rows" || !strings.HasPrefix(d, "DUCKDB!=SPARK") {
		t.Errorf("refused row: %q / %q", s, d)
	}
	if s, d := threeWay(true, false, duck, oracleAnswer{}, nil, false); s != "-" || d != "-" {
		t.Errorf("spark off: %q / %q", s, d)
	}
}

// TestSQLInventoryBothWithFakeSpark runs the whole inventory in "both" mode
// with a fake Spark that knows no expression (so every answer is empty), in
// report mode: it must not fail, and the TSV must carry the oracle columns.
func TestSQLInventoryBothWithFakeSpark(t *testing.T) {
	if _, err := os.Stat("../../.bench-venv/bin/python"); err != nil {
		t.Skip("DuckDB oracle interpreter absent")
	}
	tsv := filepath.Join(t.TempDir(), "inv.tsv")
	t.Setenv("SQL_INVENTORY_ORACLE", "both")
	t.Setenv("SQL_INVENTORY_REPORT", "1")
	t.Setenv("SQL_INVENTORY_TSV", tsv)
	t.Setenv("SQL_INVENTORY_SPARK_CMD", writeFakeOracle(t, `{}`))
	TestSQLInventory(t)
	raw, err := os.ReadFile(tsv)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if !strings.Contains(lines[0], "\tspark\tduckdb_vs_spark\t") {
		t.Fatalf("header lacks oracle columns: %s", lines[0])
	}
	if !strings.Contains(string(raw), "DUCKDB!=SPARK") {
		t.Fatalf("no duckdb/spark disagreement flagged")
	}
}
