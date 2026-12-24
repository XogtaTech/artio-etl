package cdcserve

import "testing"

// A time sequence on Postgres, whose sessions default to New York, from a host
// in Kolkata and one in New York. ARTIO_CDC_CT_URL names the database.
func TestLiveTimeSequencePostgres(t *testing.T) {
	for _, typ := range []string{"timestamptz", "timestamp"} {
		for _, host := range []string{"Asia/Kolkata", "America/New_York"} {
			t.Run(typ+" from "+host, func(t *testing.T) {
				e := newTB(t, "ARTIO_CDC_CT_URL", typ, host)
				e.exec(`DO $$ BEGIN EXECUTE format('ALTER DATABASE %I SET timezone = %L', current_database(), 'America/New_York'); END $$`)
				t.Cleanup(func() {
					_, _ = e.db.Exec(`DO $$ BEGIN EXECUTE format('ALTER DATABASE %I RESET timezone', current_database()); END $$`)
				})
				// Postgres's old offsets were already the instants they said.
				e.follow("changetable:2026-11-01T06:10:00Z")
			})
		}
	}
}
