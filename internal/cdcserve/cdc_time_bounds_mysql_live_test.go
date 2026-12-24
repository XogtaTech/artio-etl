package cdcserve

import "testing"

// A time sequence on MySQL, on a server in New York and one in Kolkata, from a
// host in the other. ARTIO_CDC_MYSQL_URL names the database.
func TestLiveTimeSequenceMySQL(t *testing.T) {
	for _, c := range []struct{ typ, server, host, legacy string }{
		// The server's wall clock at the third row, as earlier versions wrote it.
		{"timestamp(6)", "America/New_York", "Asia/Kolkata", "changetable:2026-11-01T01:10:00Z"},
		{"timestamp(6)", "Asia/Kolkata", "America/New_York", "changetable:2026-11-01T11:40:00Z"},
		{"datetime(6)", "America/New_York", "Asia/Kolkata", "changetable:2026-11-01T06:10:00Z"},
	} {
		t.Run(c.typ+" on "+c.server, func(t *testing.T) {
			e := newTB(t, "ARTIO_CDC_MYSQL_URL", c.typ, c.host)
			var was string
			if err := e.db.QueryRow(`SELECT @@global.time_zone`).Scan(&was); err != nil {
				t.Fatal(err)
			}
			if _, err := e.db.Exec(`SET GLOBAL time_zone = ?`, c.server); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _, _ = e.db.Exec(`SET GLOBAL time_zone = ?`, was) })
			e.follow(c.legacy)
		})
	}
}
