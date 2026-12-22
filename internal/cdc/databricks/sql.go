package databricks

import (
	"fmt"
	"strings"
	"unicode"

	"github.com/xogtatech/artio-etl/internal/cdc"
)

// tableName is a Unity Catalog three-part name.
type tableName struct{ catalog, schema, table string }

// parseTable refuses anything but catalog.schema.table, with the fix.
func parseTable(name string) (tableName, error) {
	parts := strings.Split(strings.TrimSpace(name), ".")
	if len(parts) != 3 {
		return tableName{}, cdc.Errorf(cdc.ErrNotThreePart,
			"%q is not a Unity Catalog three-part name. Name the table catalog.schema.table; run SELECT current_catalog(), current_schema() to see the session's, "+
				"or use the catalog's name from Catalog Explorer", name)
	}
	for _, p := range parts {
		if p == "" || strings.ContainsAny(p, "`'\"\\;") || strings.IndexFunc(p, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) >= 0 {
			return tableName{}, cdc.Errorf(cdc.ErrNotThreePart,
				"%q is not a table name: each of catalog, schema and table is non-empty and holds no quotes, backticks, semicolons or spaces", name)
		}
	}
	return tableName{parts[0], parts[1], parts[2]}, nil
}

func plainIdent(s string) bool {
	for i, r := range s {
		if !(r == '_' || (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (i > 0 && r >= '0' && r <= '9')) {
			return false
		}
	}
	return s != ""
}

// quote is one Spark SQL identifier: a backtick inside it is doubled, so a
// name the catalog hands back (which whoever can ALTER the table chooses) can
// never close the identifier and become SQL.
func quote(s string) string { return "`" + strings.ReplaceAll(s, "`", "``") + "`" }

// sql is the name as an identifier in a statement: every part quoted.
func (t tableName) sql() string {
	return quote(t.catalog) + "." + quote(t.schema) + "." + quote(t.table)
}

// literal is the name as the string table_changes() takes: bare when every part
// is a plain identifier, backtick-quoted per part otherwise.
func (t tableName) literal() string {
	if plainIdent(t.catalog) && plainIdent(t.schema) && plainIdent(t.table) {
		return t.catalog + "." + t.schema + "." + t.table
	}
	return t.sql()
}

func (t tableName) String() string { return t.catalog + "." + t.schema + "." + t.table }

// The statements, as the golden tests pin them. Versions are inlined as
// integers (never user text), so a range is a literal the warehouse can plan
// and a retry reads the same range.

func (t tableName) headSQL() string { return "DESCRIBE HISTORY " + t.sql() + " LIMIT 1" }

func (t tableName) historySQL() string { return "DESCRIBE HISTORY " + t.sql() }

func (t tableName) describeSQL() string { return "DESCRIBE TABLE " + t.sql() }

func (t tableName) cdfSQL() string {
	return "SHOW TBLPROPERTIES " + t.sql() + " ('delta.enableChangeDataFeed')"
}

func (t tableName) snapshotSQL(cols string, version int64) string {
	return fmt.Sprintf("SELECT %s FROM %s VERSION AS OF %d", cols, t.sql(), version)
}

func (t tableName) changesSQL(cols string, from, to int64) string {
	return fmt.Sprintf(
		"SELECT %s, _change_type, _commit_version, _commit_timestamp FROM table_changes('%s', %d, %d) ORDER BY _commit_version",
		cols, t.literal(), from, to)
}

// probeSQL asks the warehouse to plan and read one version of the feed, which
// is what proves the log and the change files for it still exist.
func (t tableName) probeSQL(version int64) string {
	return fmt.Sprintf("SELECT count(*) FROM table_changes('%s', %d, %d)", t.literal(), version, version)
}

// enableCDF is the statement that turns the feed on.
func (t tableName) enableCDF() string {
	return "ALTER TABLE " + t.sql() + " SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
}
