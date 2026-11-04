package sources

import (
	"github.com/xogtatech/snook-etl/internal/cdc"
	"github.com/xogtatech/snook-etl/internal/contract"
)

// SnowflakeDSN is the gosnowflake connection string for a Snowflake
// connection, built the way a JDBC read builds it (the same URL dialect and
// credential rules), so a cdc source and a table read of one connection reach
// the same account the same way, with the same warehouse and role.
func SnowflakeDSN(c contract.Connection) (string, error) {
	driver, target, err := dsn(c)
	if err != nil {
		return "", err
	}
	if driver != "snowflake" {
		return "", cdc.Errorf(cdc.ErrUnsupportedConnection, "a snowflake cdc source needs a Snowflake connection URL (snowflake://account.snowflakecomputing.com/database/schema?warehouse=W)")
	}
	return target, nil
}
