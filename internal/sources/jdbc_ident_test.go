package sources

import (
	"strings"
	"testing"

	"github.com/xogtatech/artio-etl/internal/contract"
)

func buildFor(driver, table string, cols ...string) (string, error) {
	cs := make([]contract.Column, 0, len(cols))
	for _, c := range cols {
		cs = append(cs, contract.Column{Name: c, Keep: true})
	}
	if len(cs) == 0 {
		cs = append(cs, contract.Column{Name: "id", Keep: true})
	}
	q, _, err := buildQueryWithFilters(
		contract.Source{Kind: "jdbc", Connection: "c", Mode: "table", Table: table},
		cs, contract.Connection{}, []string{"id > 5"}, driver, 10)
	return q, err
}

// A table name is schema.table (or catalog.schema.table), each part a plain
// identifier or one quoted the way the dialect quotes. A comma, a comment, an
// operator or a fourth part is not a name: it is SQL, and it used to go into
// the FROM clause as SQL — a second table joined in, a comment swallowing the
// WHERE and the LIMIT that bound the read.
func TestATableNameIsAnIdentifierNotSQL(t *testing.T) {
	for _, driver := range []string{"pgx", "mysql", "sqlserver", "oracle", "clickhouse", "trino", "snowflake", "databricks", "odbc"} {
		for _, bad := range []string{
			"customers,secrets",
			"sales.customers,sales.secrets",
			"customers/**/JOIN/**/secrets/**/ON/**/1=1",
			"customers/*",
			"customers--",
			"customers#",
			"customers+1",
			"a.b.c.d",
			"customers\x00",
			`"customers`,
			`"cust""`,
			"[customers",
			"`customers",
			`""`,
			"1customers",
			"customers.",
			".customers",
			"customers; DROP TABLE audit",
			"customers WHERE 1=1",
			"(SELECT 1)",
		} {
			q, err := buildFor(driver, bad)
			if err == nil {
				t.Errorf("%s: table %q was accepted: %s", driver, bad, q)
				continue
			}
			if !strings.Contains(err.Error(), "UNSUPPORTED_SOURCE") {
				t.Errorf("%s: table %q: %v", driver, bad, err)
			}
		}
	}
}

// The same grammar for a column: a comment or a comma in a column name used
// to put a FROM of the author's choosing into the SELECT list.
func TestAColumnNameIsAnIdentifierNotSQL(t *testing.T) {
	for _, driver := range []string{"pgx", "mysql", "sqlserver", "oracle"} {
		for _, bad := range []string{
			"x/**/FROM/**/secrets--",
			"a,b",
			"a/*",
			"a--",
			"a+b",
			"a.b",
			"a\x00",
		} {
			if q, err := buildFor(driver, "sales.orders", "id", bad); err == nil {
				t.Errorf("%s: column %q was accepted: %s", driver, bad, q)
			}
		}
	}
}

// Plain identifiers go through bare, so each database folds their case the
// way it always has (Oracle and DB2 to upper, Postgres to lower). A quoted part
// is re-quoted in the dialect's own style, an embedded closing quote doubled.
func TestQuotedIdentifierPartsAreRequotedPerDialect(t *testing.T) {
	for _, c := range []struct{ driver, table, want string }{
		{"pgx", "sales.orders", "FROM sales.orders "},
		{"pgx", `sales."Order Items"`, `FROM sales."Order Items" `},
		{"pgx", `"we""ird".t`, `FROM "we""ird".t `},
		{"oracle", "RAW.Customer_Profile", "FROM RAW.Customer_Profile "},
		{"mysql", "shop.`order items`", "FROM shop.`order items` "},
		{"mysql", "shop.`a``b`", "FROM shop.`a``b` "},
		{"sqlserver", "dbo.[Order Items]", "FROM dbo.[Order Items] "},
		{"sqlserver", "dbo.[a]]b]", "FROM dbo.[a]]b] "},
		{"sqlserver", `dbo."Order Items"`, "FROM dbo.[Order Items] "},
		{"clickhouse", `db."t x"`, "FROM db.`t x` "},
		{"trino", "hive.sales.orders", "FROM hive.sales.orders "},
		{"databricks", "main.sales.`order items`", "FROM main.sales.`order items` "},
	} {
		q, err := buildFor(c.driver, c.table)
		if err != nil {
			t.Errorf("%s %q: %v", c.driver, c.table, err)
			continue
		}
		if !strings.Contains(q, c.want) {
			t.Errorf("%s %q:\n got %s\nwant it to contain %q", c.driver, c.table, q, c.want)
		}
	}
	q, err := buildFor("pgx", "sales.orders", "order_id", "Amount$1")
	if err != nil || !strings.HasPrefix(q, "SELECT order_id, Amount$1 FROM") {
		t.Errorf("plain columns: %s %v", q, err)
	}
}
