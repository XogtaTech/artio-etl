package mysql

// The recorder writes the raw binlog events of a scenario to testdata, so the
// decoder is tested on bytes a real server produced. It runs only when asked:
//
//	SNOOK_CDC_MYSQL_URL=mysql://root:pw@127.0.0.1:3306/cdc SNOOK_CDC_MYSQL_RECORD=1 go test ./internal/cdc/mysql -run TestRecord

import (
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"net/url"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	_ "github.com/go-sql-driver/mysql"
)

const typesDDL = "CREATE TABLE rec_types (" +
	"id bigint NOT NULL PRIMARY KEY, ti tinyint, tu tinyint unsigned, si smallint, mi mediumint, mu mediumint unsigned, " +
	"i int, iu int unsigned, bi bigint, bu bigint unsigned, d decimal(10,2), dw decimal(30,5), f float, db double, " +
	"b bit(12), dt datetime(3), ts timestamp(6) NULL, t time(3), dte date, y year, c char(5), v varchar(30), tx text, " +
	"l1 varchar(10) character set latin1, j json, e enum('a','b','c'), s set('x','y','z'), bl blob, bn binary(4), n int NULL)"

type recorded struct {
	Metadata string   `json:"binlogRowMetadata"`
	Events   []string `json:"events"` // hex of each raw event, header to checksum
}

func record(t *testing.T, metadata, out string, stmts []string) {
	raw := os.Getenv("SNOOK_CDC_MYSQL_URL")
	u, err := url.Parse(raw)
	if err != nil || raw == "" {
		t.Skip("SNOOK_CDC_MYSQL_URL is not set")
	}
	pass, _ := u.User.Password()
	db, err := sql.Open("mysql", u.User.Username()+":"+pass+"@tcp("+u.Host+")/cdc?time_zone=%27%2B00%3A00%27")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	must := func(q string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	must("SET GLOBAL binlog_row_metadata = '" + metadata + "'")
	must("DROP TABLE IF EXISTS rec_types")
	must(typesDDL)
	var before string
	if err := db.QueryRowContext(ctx, "SELECT @@global.gtid_executed").Scan(&before); err != nil {
		t.Fatal(err)
	}
	gs, _ := mysql.ParseMysqlGTIDSet(before)
	for _, s := range stmts {
		must(s)
	}
	var after string
	_ = db.QueryRowContext(ctx, "SELECT @@global.gtid_executed").Scan(&after)

	port, _ := strconv.ParseUint(u.Port(), 10, 16)
	syncer := replication.NewBinlogSyncer(replication.BinlogSyncerConfig{ServerID: 424242, Flavor: "mysql", Host: u.Hostname(), Port: uint16(port),
		User: u.User.Username(), Password: pass, RawModeEnabled: true, VerifyChecksum: true, DisableRetrySync: true})
	defer syncer.Close()
	st, err := syncer.StartSyncGTID(gs)
	if err != nil {
		t.Fatal(err)
	}
	rec := recorded{Metadata: metadata}
	want, _ := ParseGTIDSet(after)
	seen, _ := ParseGTIDSet(before)
	parser := replication.NewBinlogParser()
	parser.SetTimestampStringLocation(time.UTC)
	last := false
	for !last {
		cctx, cancel := context.WithTimeout(ctx, 20*time.Second)
		ev, err := st.GetEvent(cctx)
		cancel()
		if err != nil {
			t.Fatal(err)
		}
		rec.Events = append(rec.Events, hex.EncodeToString(append([]byte(nil), ev.RawData...)))
		// Track commits through a second, decoding pass over the same bytes.
		if pe, perr := parser.Parse(ev.RawData); perr == nil {
			if g, ok := pe.Event.(*replication.GTIDEvent); ok && pe.Header.EventType == replication.GTID_EVENT {
				seen.Add(uuidString(g.SID), g.GNO)
			}
			if want.Subset(seen) && pe.Header.EventType == replication.XID_EVENT {
				last = true
			}
		}
	}
	b, _ := json.MarshalIndent(rec, "", " ")
	if err := os.WriteFile(out, b, 0o644); err != nil {
		t.Fatal(err)
	}
	t.Logf("recorded %d events to %s", len(rec.Events), out)
}

func TestRecord(t *testing.T) {
	if os.Getenv("SNOOK_CDC_MYSQL_RECORD") == "" {
		t.Skip("SNOOK_CDC_MYSQL_RECORD is not set")
	}
	stmts := []string{
		`INSERT INTO rec_types VALUES (1, -5, 250, -300, -70000, 16000000, -2000000000, 4000000000, -9000000000000000000, 18446744073709551615,
			12345678.90, 1234567890123456789012345.12345, 1.1, 2.5e-3, b'101010101010', '2026-11-03 12:34:56.789', '2026-11-03 12:34:56.123456',
			'-12:34:56.500', '2026-11-03', 2026, 'ab', 'hello ''world''', 'long text', CONVERT(0x636166e9 USING latin1), '{"b": [1, 2, {"x": null}], "a": "s"}', 'b', 'x,z',
			'blob\0data', 'ab', 7)`,
		`INSERT INTO rec_types (id) VALUES (2)`,
		`UPDATE rec_types SET v = 'changed', n = NULL WHERE id = 1`,
		`UPDATE rec_types SET id = 10 WHERE id = 1`,
		`DELETE FROM rec_types WHERE id = 2`,
	}
	record(t, "FULL", "testdata/types_full.json", stmts)
	record(t, "MINIMAL", "testdata/types_minimal.json", append(append([]string{}, stmts...),
		`ALTER TABLE rec_types ADD COLUMN extra varchar(5) AFTER id`, `INSERT INTO rec_types (id, extra) VALUES (3, 'new')`))
}
