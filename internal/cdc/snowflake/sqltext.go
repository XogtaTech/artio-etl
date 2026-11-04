package snowflake

import (
	"fmt"
	"strings"
	"time"
)

// quoteIdent quotes a Snowflake identifier. Names come from the catalog or the
// document and are always quoted, so a name is never read as an expression.
func quoteIdent(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }

// quoteLit quotes a string literal.
func quoteLit(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

// tsLiteral is a timestamp as a Snowflake expression the AT and END clauses
// take. It is a literal, not a bind: the time-travel clauses are not documented
// to take bind variables, and the value is one this driver produced (a server
// timestamp), never text from a document.
func tsLiteral(t time.Time) string {
	return fmt.Sprintf("TO_TIMESTAMP_TZ('%s', 'YYYY-MM-DD HH24:MI:SS.FF9 TZHTZM')", t.UTC().Format("2006-01-02 15:04:05.000000000 -0700"))
}

// The metadata columns a CHANGES query adds.
const (
	colAction   = "METADATA$ACTION"
	colIsUpdate = "METADATA$ISUPDATE"
	colRowID    = "METADATA$ROW_ID"
)

// changesQuery is the statement one poll runs: the net change of every row of
// the table between from and to.
func changesQuery(tableRef, cols string, from, to time.Time) string {
	return fmt.Sprintf("SELECT %s, %s, %s, %s FROM %s CHANGES(INFORMATION => DEFAULT) AT(TIMESTAMP => %s) END(TIMESTAMP => %s)",
		cols, colAction, colIsUpdate, colRowID, tableRef, tsLiteral(from), tsLiteral(to))
}

// snapshotQuery reads the table as it was at t0.
func snapshotQuery(tableRef, cols string, t0 time.Time) string {
	return fmt.Sprintf("SELECT %s FROM %s AT(TIMESTAMP => %s)", cols, tableRef, tsLiteral(t0))
}

// alterChangeTracking is the statement that turns change tracking on.
func alterChangeTracking(tableRef string) string {
	return fmt.Sprintf("ALTER TABLE %s SET CHANGE_TRACKING = TRUE", tableRef)
}

const (
	sqlNow       = "SELECT CURRENT_TIMESTAMP()"
	sqlWarehouse = "SELECT CURRENT_WAREHOUSE()"
	sqlDatabase  = "SELECT CURRENT_DATABASE()"
)

// showTables lists the tables of a schema whose names match a LIKE pattern. The
// pattern's wildcards (_ and %) make it match more than the name, so callers
// filter the answer by name.
func showTables(db, schema, name string) string {
	return fmt.Sprintf("SHOW TABLES LIKE %s IN SCHEMA %s.%s", quoteLit(name), quoteIdent(db), quoteIdent(schema))
}

// columnsQuery reads a table's columns in order. Its two parameters are the
// schema and table names.
func columnsQuery(db string) string {
	return fmt.Sprintf("SELECT COLUMN_NAME, DATA_TYPE, NUMERIC_PRECISION, NUMERIC_SCALE FROM %s.INFORMATION_SCHEMA.COLUMNS "+
		"WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? ORDER BY ORDINAL_POSITION", quoteIdent(db))
}
