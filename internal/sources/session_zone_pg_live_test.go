package sources

import (
	"os"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/contract"
)

// A read split over connections, with a filter on a timestamptz that Postgres
// evaluates: the bound is the UTC instant the document means on every one of
// them, on a server whose sessions default to New York and a host in Kolkata.
// ARTIO_CDC_CT_URL names the database, as for the changetable suite.
func TestLiveAPartitionedReadKeepsAFilterOnInstants(t *testing.T) {
	url := os.Getenv("ARTIO_CDC_CT_URL")
	if url == "" {
		t.Skip("ARTIO_CDC_CT_URL is not set")
	}
	host, err := time.LoadLocation("Asia/Kolkata")
	if err != nil {
		t.Fatal(err)
	}
	was := time.Local
	time.Local = host
	defer func() { time.Local = was }()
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
	defer db.Exec(`DO $$ BEGIN EXECUTE format('ALTER DATABASE %I RESET timezone', current_database()); END $$`)
	defer db.Exec(`DROP TABLE IF EXISTS artio_instants`)
	for _, q := range []string{
		`DO $$ BEGIN EXECUTE format('ALTER DATABASE %I SET timezone = %L', current_database(), 'America/New_York'); END $$`,
		`DROP TABLE IF EXISTS artio_instants`, `CREATE TABLE artio_instants (id bigint, updated timestamptz, pad text)`,
		// A row a minute from 2026-01-01 00:00 UTC, over 5,000 pages.
		`INSERT INTO artio_instants SELECT g, timestamptz '2026-01-01 00:00+00' + g * interval '1 minute', repeat('x', 200) FROM generate_series(0, 199999) g`,
		`VACUUM ANALYZE artio_instants`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	since := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	want := 200_000 - int(since.Sub(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))/time.Minute)
	for _, readers := range []int{1, 4} {
		st, err := Open(contract.Source{Kind: "jdbc", Connection: "c", Table: "artio_instants"},
			[]contract.Column{{Name: "id", Type: "bigint"}, {Name: "updated", Type: "timestamp"}},
			&contract.Connections{Connections: map[string]contract.Connection{"c": conn}}, nil,
			ReadOptions{Readers: readers, Filters: []string{"updated >= '2026-03-01 12:00:00'"}})
		if err != nil {
			t.Fatal(err)
		}
		rows := 0
		for f, err := range st.Batches {
			if err != nil {
				t.Fatal(err)
			}
			for r := 0; r < f.NumRows(); r++ {
				if f.At(r, 1).T.Before(since) {
					t.Fatalf("%d readers: a row at %s", readers, f.At(r, 1).T)
				}
			}
			rows += f.NumRows()
		}
		if rows != want {
			t.Errorf("%d readers: %d rows since %s, want %d", readers, rows, since, want)
		}
	}
}
