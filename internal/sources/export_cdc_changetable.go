package sources

import (
	"github.com/xogtatech/snook-etl/internal/cdc"
	"github.com/xogtatech/snook-etl/internal/contract"
)

// SQLTarget is the database/sql driver name and DSN for a connection, built the
// way a JDBC read builds it (the same URL dialects, jdbc: and semicolon forms,
// credential rules), so a changetable cdc source and a table read of one
// connection reach the same server the same way. The driver name tells the
// caller which dialect it speaks: pgx, mysql, sqlserver, oracle, odbc (only with -tags odbcsql), clickhouse, trino,
// snowflake or databricks.
func SQLTarget(c contract.Connection) (driver, target string, err error) {
	driver, target, err = dsn(c)
	if err != nil {
		return "", "", cdc.Errorf(cdc.ErrUnsupportedConnection, "a changetable source opens its connection with the engine's database dialects, and %v. "+
			"IBM DB2 and Teradata are reached through ODBC, in the build made with -tags odbcsql", err)
	}
	return driver, target, nil
}
