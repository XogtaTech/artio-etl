package sources

import (
	"fmt"
	"net/url"

	"github.com/xogtatech/snook-etl/internal/cdc"
	"github.com/xogtatech/snook-etl/internal/contract"
)

// OracleDSN is the go-ora connection string for an Oracle connection, built
// the way a JDBC read builds it (the same URL dialects, jdbc:oracle:thin: and
// credential rules included), so a cdc source and a table read of one
// connection reach the same service the same way.
func OracleDSN(c contract.Connection) (string, error) {
	driver, target, err := dsn(c)
	if err != nil {
		return "", err
	}
	if driver != "oracle" {
		return "", cdc.Errorf(cdc.ErrUnsupportedConnection, "an oracle cdc source needs an Oracle connection URL, like oracle://host:1521/FREEPDB1")
	}
	u, err := url.Parse(target)
	if err != nil {
		return "", fmt.Errorf("CONNECTION_UNAVAILABLE: invalid connection URL")
	}
	return u.String(), nil
}
