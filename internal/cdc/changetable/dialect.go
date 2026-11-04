package changetable

import (
	"database/sql"
	"fmt"
	"strings"
)

// dialect is what the driver needs to know about a database to write its few
// statements: how an identifier is quoted, how a parameter is written, and the
// isolation levels a consistent snapshot can be had at. The statements are
// plain ANSI SELECTs beyond that, which is why one driver serves any database
// the engine can open.
type dialect struct {
	name  string
	quote func(string) string
	// param is the n-th (1-based) placeholder.
	param func(n int) string
	// isolation are the transaction isolation levels to try, strongest
	// snapshot first.
	isolation []sql.IsolationLevel
	// fold is applied to each part of a table name the document typed, the way
	// the database folds an unquoted identifier (DB2 to upper case). Names that
	// came from the catalog are quoted as they are, never folded.
	fold func(string) string
	// isolationNote, when set, is logged once before the snapshot: the
	// dialect's connection cannot ask for a snapshot isolation level, so the
	// snapshot runs at the database's default.
	isolationNote string
}

func quoteWith(open, close string) func(string) string {
	return func(s string) string { return open + strings.ReplaceAll(s, close, close+close) + close }
}

var (
	dPostgres = dialect{name: "postgres", quote: quoteWith(`"`, `"`), param: func(n int) string { return fmt.Sprintf("$%d", n) },
		isolation: []sql.IsolationLevel{sql.LevelRepeatableRead, sql.LevelSerializable}}
	dMySQL = dialect{name: "mysql", quote: quoteWith("`", "`"), param: func(int) string { return "?" },
		isolation: []sql.IsolationLevel{sql.LevelRepeatableRead, sql.LevelSerializable}}
	dSQLServer = dialect{name: "sqlserver", quote: func(s string) string { return "[" + strings.ReplaceAll(s, "]", "]]") + "]" },
		param:     func(n int) string { return fmt.Sprintf("@p%d", n) },
		isolation: []sql.IsolationLevel{sql.LevelSnapshot, sql.LevelSerializable}}
	// DB2 and Teradata, through ODBC (the odbcsql build). Both quote with double
	// quotes and double an embedded one. DB2 folds an unquoted name to upper
	// case, so a table the document types in any case means the upper-case one;
	// Teradata is case-insensitive and keeps the spelling. The odbc driver
	// begins transactions at the connection's default level only, so the
	// snapshot is read at the default and says so.
	dDB2 = dialect{name: "db2", quote: quoteWith(`"`, `"`), param: func(int) string { return "?" },
		isolation: []sql.IsolationLevel{sql.LevelDefault}, fold: strings.ToUpper,
		isolationNote: odbcIsolationNote}
	dTeradata = dialect{name: "teradata", quote: quoteWith(`"`, `"`), param: func(int) string { return "?" },
		isolation: []sql.IsolationLevel{sql.LevelDefault}, isolationNote: odbcIsolationNote}
	// dANSI is every other database the engine opens (and the ODBC dialect a
	// DB2 or Teradata connection will use): double-quoted identifiers, ? marks.
	dANSI = dialect{name: "ansi", quote: quoteWith(`"`, `"`), param: func(int) string { return "?" },
		isolation: []sql.IsolationLevel{sql.LevelRepeatableRead, sql.LevelSerializable}}
)

const odbcIsolationNote = "the ODBC driver cannot ask for a snapshot isolation level, so the snapshot is read at the connection's default; " +
	"a change committed while it is read can appear in the base rows and again on the stream, which the merge applies idempotently, but the base table is not one instant"

// odbcDialect is the dialect of a db2:// or teradata:// connection ("" and
// every other flavour is not an ODBC one).
func odbcDialect(flavour string) (dialect, bool) {
	switch flavour {
	case "db2":
		return dDB2, true
	case "teradata":
		return dTeradata, true
	case "odbc":
		return dANSI, true
	}
	return dialect{}, false
}

// dialectFor maps a database/sql driver name to its dialect.
func dialectFor(driver string) dialect {
	switch driver {
	case "pgx":
		return dPostgres
	case "mysql":
		return dMySQL
	case "sqlserver":
		return dSQLServer
	}
	return dANSI
}

// qualified quotes a possibly schema-qualified name part by part.
func (d dialect) qualified(name string) string {
	parts := strings.Split(name, ".")
	for i, p := range parts {
		if d.fold != nil {
			p = d.fold(p)
		}
		parts[i] = d.quote(p)
	}
	return strings.Join(parts, ".")
}
