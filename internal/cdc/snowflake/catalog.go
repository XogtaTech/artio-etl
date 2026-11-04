package snowflake

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"strings"

	"github.com/xogtatech/snook-etl/internal/cdc"
)

// tableInfo is the table as SHOW TABLES states it, with the names resolved to
// the case the catalog holds them in.
type tableInfo struct {
	Database, Schema, Name string
	Kind                   string // TABLE, TRANSIENT, ...
	ChangeTracking         bool
	// RetentionDays is DATA_RETENTION_TIME_IN_DAYS: how far back time travel,
	// and so CHANGES, can read.
	RetentionDays int
}

// ref is the fully qualified, quoted name.
func (t tableInfo) ref() string {
	return quoteIdent(t.Database) + "." + quoteIdent(t.Schema) + "." + quoteIdent(t.Name)
}

// column is one column of the table.
type column struct {
	Name string
	Type colType
}

// readWarehouse is the session's current warehouse, "" when it has none.
func readWarehouse(ctx context.Context, db *sql.DB) (string, error) {
	var w sql.NullString
	if err := db.QueryRowContext(ctx, sqlWarehouse).Scan(&w); err != nil {
		return "", err
	}
	return strings.TrimSpace(w.String), nil
}

// checkWarehouse refuses a session with no warehouse: every poll is a SELECT
// over a table, and Snowflake runs one only on a warehouse.
func checkWarehouse(w string) error {
	if w != "" {
		return nil
	}
	return cdc.Errorf(cdc.ErrNoWarehouse,
		"the connection has no warehouse, and every poll runs a query that needs one. Add ?warehouse=<name> to the connection URL, "+
			"or set a default warehouse for the user (ALTER USER <user> SET DEFAULT_WAREHOUSE = <name>)")
}

// showRows reads the rows of a SHOW statement as maps keyed by lower-case
// column name, every value as text.
func showRows(rows *sql.Rows) ([]map[string]string, error) {
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	var out []map[string]string
	for rows.Next() {
		raw := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range raw {
			ptrs[i] = &raw[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		m := make(map[string]string, len(cols))
		for i, c := range cols {
			switch v := raw[i].(type) {
			case nil:
				m[strings.ToLower(c)] = ""
			case []byte:
				m[strings.ToLower(c)] = string(v)
			default:
				m[strings.ToLower(c)] = fmt.Sprint(v)
			}
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

// pickTable chooses the row of a SHOW TABLES answer that is the table: the
// exact name, else the one that differs only in case.
func pickTable(rows []map[string]string, name string) (map[string]string, bool) {
	var folded []map[string]string
	for _, r := range rows {
		switch n := r["name"]; {
		case n == name:
			return r, true
		case strings.EqualFold(n, name):
			folded = append(folded, r)
		}
	}
	if len(folded) == 1 {
		return folded[0], true
	}
	return nil, false
}

// tableFromShow reads a SHOW TABLES row.
func tableFromShow(database, schema string, r map[string]string) tableInfo {
	ti := tableInfo{Database: database, Schema: schema, Name: r["name"], Kind: strings.ToUpper(r["kind"])}
	ti.ChangeTracking = strings.EqualFold(strings.TrimSpace(r["change_tracking"]), "ON")
	if n, err := strconv.Atoi(strings.TrimSpace(r["retention_time"])); err == nil {
		ti.RetentionDays = n
	}
	return ti
}

// resolveTable finds schema.table. Snowflake folds an unquoted name to upper
// case, so a document that writes public.orders means PUBLIC.ORDERS: the name
// as written is tried first, then in upper case.
func resolveTable(ctx context.Context, db *sql.DB, schema, table string) (tableInfo, error) {
	var database string
	if err := db.QueryRowContext(ctx, sqlDatabase).Scan(&database); err != nil || database == "" {
		if err == nil {
			err = fmt.Errorf("the connection has no current database")
		}
		return tableInfo{}, cdc.Errorf(cdc.ErrUnsupportedConnection,
			"a snowflake cdc source needs a database in the connection URL (snowflake://account/<database>/<schema>): %s", failure("reading the current database", err))
	}
	candidates := []string{schema}
	if up := strings.ToUpper(schema); up != schema {
		candidates = append(candidates, up)
	}
	for _, sch := range candidates {
		rows, err := db.QueryContext(ctx, showTables(database, sch, table))
		if err != nil {
			if isNotExist(err) {
				continue
			}
			return tableInfo{}, classify(err, "looking for "+schema+"."+table)
		}
		list, err := showRows(rows)
		if err != nil {
			return tableInfo{}, classify(err, "looking for "+schema+"."+table)
		}
		if r, ok := pickTable(list, table); ok {
			return tableFromShow(database, sch, r), nil
		}
	}
	return tableInfo{}, cdc.Errorf(cdc.ErrTableNotFound,
		"%s.%s is not a table of database %s that this login can see (a view, a dynamic table or an external table cannot be followed with CHANGES, nor can a name this role has no privilege on)",
		schema, table, database)
}

// readColumns reads the table's columns in order.
func readColumns(ctx context.Context, db *sql.DB, ti tableInfo) ([]column, error) {
	rows, err := db.QueryContext(ctx, columnsQuery(ti.Database), ti.Schema, ti.Name)
	if err != nil {
		return nil, classify(err, "reading the columns of "+ti.Name)
	}
	defer rows.Close()
	var out []column
	for rows.Next() {
		var name, typ string
		var prec, scale sql.NullInt64
		if err := rows.Scan(&name, &typ, &prec, &scale); err != nil {
			return nil, classify(err, "reading the columns of "+ti.Name)
		}
		out = append(out, column{Name: name, Type: colType{Name: normType(typ), Precision: int(prec.Int64), Scale: int(scale.Int64)}})
	}
	if err := rows.Err(); err != nil {
		return nil, classify(err, "reading the columns of "+ti.Name)
	}
	if len(out) == 0 {
		return nil, cdc.Errorf(cdc.ErrTableNotFound, "%s has no columns this login can see", ti.ref())
	}
	return out, nil
}

// checkTable is every prerequisite the table's own state must meet.
func checkTable(ti tableInfo) error {
	if ti.Kind != "" && ti.Kind != "TABLE" && ti.Kind != "TRANSIENT" && ti.Kind != "TEMPORARY" {
		return cdc.Errorf(cdc.ErrTableNotFound, "%s is a %s, not a table; CHANGES follows tables", ti.ref(), strings.ToLower(ti.Kind))
	}
	if !ti.ChangeTracking {
		return cdc.Errorf(cdc.ErrChangeTrackingOff,
			"change tracking is off on %s, and the CHANGES clause needs it. Run: %s; (it records changes from the moment it is on, and the snapshot this stream takes starts after that)",
			ti.ref(), alterChangeTracking(ti.ref()))
	}
	if ti.RetentionDays <= 0 {
		return cdc.Errorf(cdc.ErrPositionUnavailable,
			"%s has DATA_RETENTION_TIME_IN_DAYS = 0, so time travel keeps nothing and no offset can be replayed. Run: ALTER TABLE %s SET DATA_RETENTION_TIME_IN_DAYS = 1 (or more)",
			ti.ref(), ti.ref())
	}
	return nil
}
