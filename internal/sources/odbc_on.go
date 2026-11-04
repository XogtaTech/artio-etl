//go:build odbcsql

package sources

import (
	"net/url"

	_ "github.com/alexbrainman/odbc"
)

// odbcCompiled says whether this build carries the ODBC driver.
const odbcCompiled = true

// odbcDSN is the database/sql driver name and connection string of an
// odbc://, db2:// or teradata:// connection.
func odbcDSN(scheme string, u *url.URL, user, pass string) (string, string, error) {
	cs, err := odbcConnString(scheme, u, user, pass)
	if err != nil {
		return "", "", err
	}
	return "odbc", cs, nil
}
