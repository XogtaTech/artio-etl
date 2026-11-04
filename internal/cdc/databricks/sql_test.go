package databricks

import (
	"testing"

	"github.com/xogtatech/snook-etl/internal/cdc"
)

func TestGeneratedSQL(t *testing.T) {
	tb, err := parseTable("main.sales.orders")
	if err != nil {
		t.Fatal(err)
	}
	cols := "`id`, `customer`, CAST(`amount` AS STRING)"
	for name, c := range map[string][2]string{
		"head":     {tb.headSQL(), "DESCRIBE HISTORY `main`.`sales`.`orders` LIMIT 1"},
		"history":  {tb.historySQL(), "DESCRIBE HISTORY `main`.`sales`.`orders`"},
		"describe": {tb.describeSQL(), "DESCRIBE TABLE `main`.`sales`.`orders`"},
		"cdf":      {tb.cdfSQL(), "SHOW TBLPROPERTIES `main`.`sales`.`orders` ('delta.enableChangeDataFeed')"},
		"snapshot": {tb.snapshotSQL(cols, 7), "SELECT `id`, `customer`, CAST(`amount` AS STRING) FROM `main`.`sales`.`orders` VERSION AS OF 7"},
		"changes": {tb.changesSQL(cols, 8, 12),
			"SELECT `id`, `customer`, CAST(`amount` AS STRING), _change_type, _commit_version, _commit_timestamp FROM table_changes('main.sales.orders', 8, 12) ORDER BY _commit_version"},
		"probe":  {tb.probeSQL(8), "SELECT count(*) FROM table_changes('main.sales.orders', 8, 8)"},
		"enable": {tb.enableCDF(), "ALTER TABLE `main`.`sales`.`orders` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"},
	} {
		if c[0] != c[1] {
			t.Errorf("%s:\n got %s\nwant %s", name, c[0], c[1])
		}
	}
}

func TestOddNamesAreQuotedInTheLiteral(t *testing.T) {
	tb, err := parseTable("my-cat.s1.order items")
	if err == nil {
		t.Fatalf("a space is refused: %v", tb)
	}
	tb, err = parseTable("my-cat.s1.t-2")
	if err != nil {
		t.Fatal(err)
	}
	want := "SELECT count(*) FROM table_changes('`my-cat`.`s1`.`t-2`', 3, 3)"
	if got := tb.probeSQL(3); got != want {
		t.Errorf("got %s want %s", got, want)
	}
}

func TestTwoPartNameIsRefusedWithTheFix(t *testing.T) {
	for _, name := range []string{"sales.orders", "orders", "a.b.c.d", "a..c", "a.b.`c", "a.b.c;drop", "a.b.c'"} {
		_, err := parseTable(name)
		if cdc.CodeOf(err) != cdc.ErrNotThreePart {
			t.Errorf("%q: %v", name, err)
		}
	}
	_, err := parseTable("sales.orders")
	if got := err.Error(); !contains(got, "catalog.schema.table") || !contains(got, "current_catalog()") {
		t.Errorf("the message does not name the fix: %s", got)
	}
}

func contains(s, sub string) bool {
	return len(sub) == 0 || (len(s) >= len(sub) && indexOf(s, sub) >= 0)
}

func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}
