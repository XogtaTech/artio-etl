package sources

import (
	"fmt"
	"net/url"
	"sort"
	"strings"

	"github.com/xogtatech/snook-etl/internal/contract"
)

// The ODBC dialect: odbc://, db2:// and teradata:// connections.
//
// The pure-Go drivers cover every database this engine reads except IBM DB2
// and Teradata, which have no pure-Go driver worth running. They are reached
// through ODBC (github.com/alexbrainman/odbc, which is CGO and needs a unixODBC
// or Windows ODBC manager and the vendor's ODBC driver on the host). That
// drags a C toolchain into the build, so it is behind a build tag: the default
// binary stays CGO-free and static, and a connection of these schemes is a
// typed error naming the tag. `go build -tags odbcsql ./cmd/snook-etl` is the
// flavour that reads them. This file is the part that needs no C: the URL to
// ODBC connection string translation and the flavour of a scheme, so both are
// tested in the default build.

// OdbcTag is the build tag that compiles the ODBC dialect in.
const OdbcTag = "odbcsql"

// Default ODBC driver names, as the vendors register them. A connection
// overrides one with ?driver=.
const (
	db2ODBCDriver      = "IBM DB2 ODBC DRIVER"
	teradataODBCDriver = "Teradata Database ODBC Driver 20.00"
)

// odbcSchemes are the URL schemes that name an ODBC connection.
func isODBCScheme(s string) bool { return s == "odbc" || s == "db2" || s == "teradata" }

// ODBCFlavour is "db2", "teradata" or "odbc" for a connection of those
// schemes, and "" for any other. A caller that writes SQL (the changetable
// driver) uses it to pick the quoting rules, since the driver name is "odbc"
// for all three.
func ODBCFlavour(c contract.Connection) string { return odbcFlavourOf(c.URL) }

func odbcFlavourOf(raw string) string {
	raw = strings.TrimPrefix(strings.TrimSpace(raw), "jdbc:")
	scheme, _, ok := strings.Cut(raw, ":")
	if ok && isODBCScheme(strings.ToLower(scheme)) {
		return strings.ToLower(scheme)
	}
	return ""
}

// odbcConnString translates a db2://, teradata:// or odbc:// URL into an ODBC
// connection string.
//
//	db2://user:pw@host:50000/DBNAME     DRIVER={IBM DB2 ODBC DRIVER};HOSTNAME=host;PORT=50000;DATABASE=DBNAME;PROTOCOL=TCPIP;UID=user;PWD=pw
//	teradata://user:pw@host/DBNAME      DRIVER={Teradata Database ODBC Driver 20.00};DBCNAME=host;DATABASE=DBNAME;UID=user;PWD=pw
//	odbc://user:pw@/MYDSN               DSN=MYDSN;UID=user;PWD=pw
//
// Every other query parameter is appended as KEY=value, and ?driver= replaces
// the default driver name, so a site with another driver version or a
// keyword the engine does not know names it in the URL. A value with a
// semicolon, brace or leading space is braced, as the ODBC grammar says.
func odbcConnString(scheme string, u *url.URL, user, pass string) (string, error) {
	q := u.Query()
	db := strings.Trim(u.Path, "/")
	var kv [][2]string
	switch scheme {
	case "odbc":
		if db == "" && u.Host == "" {
			return "", fmt.Errorf("CONNECTION_UNAVAILABLE: an odbc connection names its data source, e.g. odbc://user:password@/MYDSN")
		}
		name := db
		if name == "" {
			name = u.Host
		}
		kv = append(kv, [2]string{"DSN", name})
	case "db2":
		if u.Host == "" {
			return "", fmt.Errorf("CONNECTION_UNAVAILABLE: a db2 connection needs its host, e.g. db2://host:50000/DBNAME")
		}
		kv = append(kv, [2]string{"DRIVER", driverOf(q, db2ODBCDriver)}, [2]string{"HOSTNAME", u.Hostname()})
		port := u.Port()
		if port == "" {
			port = "50000"
		}
		kv = append(kv, [2]string{"PORT", port})
		if db != "" {
			kv = append(kv, [2]string{"DATABASE", db})
		}
		kv = append(kv, [2]string{"PROTOCOL", "TCPIP"})
	case "teradata":
		if u.Host == "" {
			return "", fmt.Errorf("CONNECTION_UNAVAILABLE: a teradata connection needs its host, e.g. teradata://host/DATABASE")
		}
		kv = append(kv, [2]string{"DRIVER", driverOf(q, teradataODBCDriver)}, [2]string{"DBCNAME", u.Host})
		if db != "" {
			kv = append(kv, [2]string{"DATABASE", db})
		}
	default:
		return "", fmt.Errorf("CONNECTION_UNAVAILABLE: %q is not an ODBC scheme", scheme)
	}
	if user != "" {
		kv = append(kv, [2]string{"UID", user})
	}
	if pass != "" {
		kv = append(kv, [2]string{"PWD", pass})
	}
	q.Del("driver")
	keys := make([]string, 0, len(q))
	for k := range q {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if strings.ContainsAny(k, ";={}") || k == "" {
			return "", fmt.Errorf("CONNECTION_UNAVAILABLE: %q is not an ODBC connection keyword", k)
		}
		kv = append(kv, [2]string{k, q.Get(k)})
	}
	var b strings.Builder
	for i, p := range kv {
		if i > 0 {
			b.WriteByte(';')
		}
		b.WriteString(p[0])
		b.WriteByte('=')
		if p[0] == "DRIVER" {
			b.WriteString("{" + strings.ReplaceAll(p[1], "}", "}}") + "}")
		} else {
			b.WriteString(odbcValue(p[1]))
		}
	}
	return b.String(), nil
}

func driverOf(q url.Values, def string) string {
	if d := q.Get("driver"); d != "" {
		return d
	}
	return def
}

// odbcValue braces a value that would otherwise end or confuse the pair.
func odbcValue(v string) string {
	if v == "" || !(strings.ContainsAny(v, ";{}") || v[0] == ' ' || v[len(v)-1] == ' ') {
		return v
	}
	return "{" + strings.ReplaceAll(v, "}", "}}") + "}"
}
