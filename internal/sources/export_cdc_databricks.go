package sources

import (
	"strings"

	"github.com/xogtatech/snook-etl/internal/cdc"
	"github.com/xogtatech/snook-etl/internal/contract"
)

// DatabricksDSN is the databricks-sql-go DSN of a databricks:// connection,
// for the databricks cdc driver, which polls Delta's change feed with SQL and so
// needs the same connection a table read does. A connection without an
// httpPath names no SQL warehouse: CDC_NO_WAREHOUSE.
func DatabricksDSN(c contract.Connection) (string, error) {
	raw := strings.TrimPrefix(strings.TrimSpace(c.URL), "jdbc:")
	if !strings.HasPrefix(raw, "databricks:") {
		return "", cdc.Errorf(cdc.ErrUnsupportedConnection, "a databricks cdc source needs a databricks:// connection URL")
	}
	driver, target, err := dsn(c)
	if err != nil {
		if strings.Contains(err.Error(), "httpPath") {
			return "", cdc.Errorf(cdc.ErrNoWarehouse,
				"the connection names no SQL warehouse. Every poll of the change feed is a query, so add the warehouse's HTTP path: databricks://<workspace host>?httpPath=/sql/1.0/warehouses/<warehouse id> (Compute > SQL warehouses > Connection details)")
		}
		return "", err
	}
	if driver != "databricks" {
		return "", cdc.Errorf(cdc.ErrUnsupportedConnection, "a databricks cdc source needs a databricks:// connection URL")
	}
	return target, nil
}
