package sources

import (
	"os"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// A MySQL TIMESTAMP is the instant it was written at, and a filter on it keeps
// the rows since then, whatever zone the server is in. ARTIO_CDC_MYSQL_URL
// names the server, as for the cdc suite.
func TestLiveAMySQLTimestampIsAnInstant(t *testing.T) {
	url := os.Getenv("ARTIO_CDC_MYSQL_URL")
	if url == "" {
		t.Skip("ARTIO_CDC_MYSQL_URL is not set")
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
	db.SetMaxOpenConns(1)
	var was string
	if err := db.QueryRow(`SELECT @@global.time_zone`).Scan(&was); err != nil {
		t.Fatal(err)
	}
	defer db.Exec(`SET GLOBAL time_zone = '` + was + `'`)
	defer db.Exec(`DROP TABLE IF EXISTS artio_instants`)
	for _, q := range []string{
		`SET GLOBAL time_zone = 'America/New_York'`, `SET time_zone = '+00:00'`,
		`DROP TABLE IF EXISTS artio_instants`, `CREATE TABLE artio_instants (id int, updated timestamp)`,
		`INSERT INTO artio_instants VALUES (1, '2026-06-01 11:00:00'), (2, '2026-06-01 13:00:00')`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	st, err := Open(contract.Source{Kind: "jdbc", Connection: "c", Table: "artio_instants"},
		[]contract.Column{{Name: "id", Type: "bigint"}, {Name: "updated", Type: "timestamp"}},
		&contract.Connections{Connections: map[string]contract.Connection{"c": conn}}, nil,
		ReadOptions{Filters: []string{"updated >= '2026-06-01 12:00:00'"}})
	if err != nil {
		t.Fatal(err)
	}
	f, err := frame.Collect(st.Batches)
	if err != nil {
		t.Fatal(err)
	}
	if f.NumRows() != 1 || f.At(0, 0).I != 2 || !f.At(0, 1).T.Equal(time.Date(2026, 6, 1, 13, 0, 0, 0, time.UTC)) {
		t.Errorf("rows updated since 12:00 UTC: %d of them, want row 2 at 13:00 UTC", f.NumRows())
	}
}
