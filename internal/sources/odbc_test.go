package sources

import (
	"net/url"
	"strings"
	"testing"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/contract"
)

func TestODBCConnStrings(t *testing.T) {
	cases := []struct{ name, url, user, pass, want string }{
		{"db2", "db2://u:p@dbhost:50001/SAMPLE", "u", "p",
			"DRIVER={IBM DB2 ODBC DRIVER};HOSTNAME=dbhost;PORT=50001;DATABASE=SAMPLE;PROTOCOL=TCPIP;UID=u;PWD=p"},
		{"db2 default port", "db2://dbhost/SAMPLE", "", "",
			"DRIVER={IBM DB2 ODBC DRIVER};HOSTNAME=dbhost;PORT=50000;DATABASE=SAMPLE;PROTOCOL=TCPIP"},
		{"teradata with driver and keyword", "teradata://td.example/ETL?driver=Teradata+Driver&CHARSET=UTF8", "u", "pw",
			"DRIVER={Teradata Driver};DBCNAME=td.example;DATABASE=ETL;UID=u;PWD=pw;CHARSET=UTF8"},
		{"odbc dsn", "odbc:///MYDSN", "u", "p;w}", "DSN=MYDSN;UID=u;PWD={p;w}}}"},
	}
	for _, c := range cases {
		u, err := url.Parse(c.url)
		if err != nil {
			t.Fatal(err)
		}
		got, err := odbcConnString(u.Scheme, u, c.user, c.pass)
		if err != nil || got != c.want {
			t.Errorf("%s: got %q, %v\nwant %q", c.name, got, err, c.want)
		}
	}
	u, _ := url.Parse("db2:///X")
	if _, err := odbcConnString("db2", u, "", ""); err == nil {
		t.Error("a db2 URL with no host should be refused")
	}
	u, _ = url.Parse("db2://h/X?a%3Bb=1")
	if _, err := odbcConnString("db2", u, "", ""); err == nil {
		t.Error("a keyword with a semicolon should be refused")
	}
}

func TestODBCFlavour(t *testing.T) {
	for url, want := range map[string]string{
		"db2://h/X": "db2", "teradata://h": "teradata", "jdbc:db2://h/X": "db2", "odbc:///D": "odbc",
		"postgres://h/x": "", "": "",
	} {
		if got := ODBCFlavour(contract.Connection{URL: url}); got != want {
			t.Errorf("%q: %q, want %q", url, got, want)
		}
	}
}

// Without -tags odbcsql the three schemes are refused, naming the tag; with it
// they resolve to the odbc driver. Both are asserted, whichever build runs.
func TestODBCSchemesFollowTheBuildTag(t *testing.T) {
	for _, raw := range []string{"odbc:///MYDSN", "db2://h:50000/SAMPLE", "teradata://h/ETL"} {
		drv, target, err := dsn(contract.Connection{URL: raw})
		if odbcCompiled {
			if err != nil || drv != "odbc" || target == "" {
				t.Errorf("%s: %q %q %v", raw, drv, target, err)
			}
			continue
		}
		if err == nil || !strings.Contains(err.Error(), "-tags "+OdbcTag) || !strings.HasPrefix(err.Error(), "CONNECTION_UNAVAILABLE") {
			t.Errorf("%s: want a refusal naming the tag, got %v", raw, err)
		}
		if drv != "" || target != "" {
			t.Errorf("%s: a refusal returned a driver or target", raw)
		}
	}
}

func TestSQLTargetRefusalIsTypedAndNamesTheTag(t *testing.T) {
	if odbcCompiled {
		t.Skip("the tagged build opens these")
	}
	_, _, err := SQLTarget(contract.Connection{URL: "db2://h/X"})
	if err == nil || !strings.Contains(err.Error(), cdc.ErrUnsupportedConnection) || !strings.Contains(err.Error(), OdbcTag) {
		t.Fatalf("got %v", err)
	}
}
