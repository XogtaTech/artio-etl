package sources

import (
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"

	"github.com/xogtatech/artio-etl/internal/contract"
)

func TestAMySQLSessionIsUTC(t *testing.T) {
	_, target, err := dsn(contract.Connection{URL: "mysql://u:p@db:3306/shop"})
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := mysqldriver.ParseDSN(target)
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.Params["time_zone"]; got != "'+00:00'" {
		t.Errorf("the session's time_zone is %q, so a TIMESTAMP reads in the server's zone", got)
	}
}

// An ODBC date or timestamp is what the database printed, whatever the zone of
// the host it is read on.
func TestAnODBCValueIsAWallClockInUTC(t *testing.T) {
	for _, zone := range []string{"Asia/Kolkata", "America/New_York"} {
		loc, err := time.LoadLocation(zone)
		if err != nil {
			t.Fatal(err)
		}
		got := odbcWallClock(time.Date(2026, 6, 1, 0, 30, 0, 5000, loc))
		if want := time.Date(2026, 6, 1, 0, 30, 0, 5000, time.UTC); !got.(time.Time).Equal(want) {
			t.Errorf("%s: %v, want %v", zone, got, want)
		}
	}
	if got := odbcWallClock("text"); got != "text" {
		t.Errorf("a value that is no time came back as %v", got)
	}
}
