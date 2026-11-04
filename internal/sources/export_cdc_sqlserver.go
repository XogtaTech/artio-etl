package sources

import (
	"fmt"
	"github.com/xogtatech/snook-etl/internal/cdc"
	"net/url"

	"github.com/xogtatech/snook-etl/internal/contract"
)

// SQLServerDSN is the go-mssqldb connection string for a SQL Server
// connection, built the way a JDBC read builds it (the same URL dialects and
// credential rules, jdbc: and semicolon forms included), so a cdc source and a
// table read of one connection reach the same server the same way.
func SQLServerDSN(c contract.Connection) (string, error) {
	driver, target, err := dsn(c)
	if err != nil {
		return "", err
	}
	if driver != "sqlserver" {
		return "", cdc.Errorf(cdc.ErrUnsupportedConnection, "a sqlserver cdc source needs a SQL Server connection URL")
	}
	u, err := url.Parse(target)
	if err != nil {
		return "", fmt.Errorf("CONNECTION_UNAVAILABLE: invalid connection URL")
	}
	q := u.Query()
	if q.Get("app name") == "" {
		q.Set("app name", "snook-etl cdc")
	}
	u.RawQuery = q.Encode()
	return u.String(), nil
}
