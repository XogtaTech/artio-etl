package sources

import (
	"os"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// An Oracle DATE and TIMESTAMP are the wall clock the table holds and a zoned
// timestamp is its instant, whatever zone the server's machine is in, and a
// filter keeps the rows it names. ARTIO_CDC_ORACLE_DSN names the database, as
// for the cdc suite; ci/live.sh starts its server in New York.
func TestLiveAnOracleTimeDoesNotDependOnTheServersZone(t *testing.T) {
	url := os.Getenv("ARTIO_CDC_ORACLE_DSN")
	if url == "" {
		t.Skip("ARTIO_CDC_ORACLE_DSN is not set")
	}
	conn := contract.Connection{URL: url}
	driver, target, err := dsn(conn)
	if err != nil {
		t.Fatal(err)
	}
	db, err := openSQL(driver, target)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	_, _ = db.Exec(`DROP TABLE artio_instants`)
	defer db.Exec(`DROP TABLE artio_instants`)
	for _, q := range []string{
		`CREATE TABLE artio_instants (id NUMBER(9), d DATE, wall TIMESTAMP, zoned TIMESTAMP WITH TIME ZONE)`,
		`INSERT INTO artio_instants VALUES (1, DATE '2026-06-01', TIMESTAMP '2026-06-01 11:00:00', TIMESTAMP '2026-06-01 11:00:00 +00:00')`,
		`INSERT INTO artio_instants VALUES (2, DATE '2026-06-01', TIMESTAMP '2026-06-01 13:00:00', TIMESTAMP '2026-06-01 18:30:00 +05:30')`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	for _, column := range []string{"wall", "zoned"} {
		st, err := Open(contract.Source{Kind: "jdbc", Connection: "c", Table: "artio_instants"},
			[]contract.Column{{Name: "id", Type: "bigint"}, {Name: "d", Type: "date"}, {Name: "wall", Type: "timestamp"}, {Name: "zoned", Type: "timestamp"}},
			&contract.Connections{Connections: map[string]contract.Connection{"c": conn}}, nil,
			ReadOptions{Filters: []string{column + " >= '2026-06-01 12:00:00'"}})
		if err != nil {
			t.Fatal(err)
		}
		f, err := frame.Collect(st.Batches)
		if err != nil {
			t.Fatal(err)
		}
		if f == nil || f.NumRows() != 1 || f.At(0, 0).I != 2 {
			t.Fatalf("rows with %s since 12:00: want row 2 alone, got %v", column, f)
		}
		at := time.Date(2026, 6, 1, 13, 0, 0, 0, time.UTC)
		if !f.At(0, 1).T.Equal(time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)) || !f.At(0, 2).T.Equal(at) || !f.At(0, 3).T.Equal(at) {
			t.Errorf("row 2 reads as %v, %v, %v", f.At(0, 1).T, f.At(0, 2).T, f.At(0, 3).T)
		}
	}
}
