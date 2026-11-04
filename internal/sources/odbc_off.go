//go:build !odbcsql

package sources

import (
	"fmt"
	"net/url"
)

// odbcCompiled says whether this build carries the ODBC driver.
const odbcCompiled = false

// odbcDSN is what an odbc://, db2:// or teradata:// connection is in the
// default build: refused, with the build flavour that reads it.
func odbcDSN(scheme string, _ *url.URL, _, _ string) (string, string, error) {
	return "", "", fmt.Errorf(
		"CONNECTION_UNAVAILABLE: %s:// is read through ODBC, which this build does not include; "+
			"rebuild with `go build -tags %s ./cmd/snook-etl` (CGO, a unixODBC manager and the database's ODBC driver on the host)",
		scheme, OdbcTag)
}
