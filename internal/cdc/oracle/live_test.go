package oracle

import (
	"context"
	"database/sql"
	"encoding/json"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/contract"
)

// Reads the dictionary of a live database through the connector's own
// queries. It skips unless ARTIO_CDC_ORACLE_DSN is set (see
// internal/cdcserve/cdc_oracle_live_test.go for the database), and with
// ARTIO_CDC_ORACLE_RECORD=<dir> it writes the rows it read to testdata/, which
// the unit tests in catalog_test.go judge without a database.
func TestLiveReadCatalogAndRecord(t *testing.T) {
	dsn := os.Getenv("ARTIO_CDC_ORACLE_DSN")
	if dsn == "" {
		t.Skip("ARTIO_CDC_ORACLE_DSN is not set")
	}
	u, _ := url.Parse(dsn)
	u.Path = "/FREEPDB1"
	ddl, err := sql.Open("oracle", u.String())
	if err != nil {
		t.Fatal(err)
	}
	defer ddl.Close()
	for _, q := range []string{
		`DROP TABLE "C##ARTIOCDC"."CAT_T" PURGE`,
	} {
		_, _ = ddl.Exec(q)
	}
	for _, q := range []string{
		`CREATE TABLE "C##ARTIOCDC"."CAT_T" (id NUMBER(18) PRIMARY KEY, customer VARCHAR2(50), amount NUMBER(12,2), created TIMESTAMP(6), note CLOB)`,
		`ALTER TABLE "C##ARTIOCDC"."CAT_T" ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS`,
	} {
		if _, err := ddl.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	defer ddl.Exec(`DROP TABLE "C##ARTIOCDC"."CAT_T" PURGE`)
	time.Sleep(2 * time.Second)

	c, err := open(cdc.Config{Block: "b", Table: "C##ARTIOCDC.CAT_T", Connection: contract.Connection{URL: dsn, Driver: "oracle"},
		Options: cdc.Options{OptPDB: "FREEPDB1"}})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	oc := c.(*conn)
	ctx := context.Background()
	r := requirements{Owner: "C##ARTIOCDC", Table: "CAT_T", PDB: "FREEPDB1", Declared: map[string]string{"id": "bigint", "customer": "string"}}
	cat, err := readCatalog(ctx, oc.mine, oc.data, r)
	if err != nil {
		t.Fatal(err)
	}
	if err := check(cat, r); err != nil {
		t.Fatalf("a correctly set up database is refused: %v", err)
	}
	if !cat.CDB || cat.LogMode != "ARCHIVELOG" || !cat.hasAllColumns() || len(cat.Table.PK) != 1 || cat.PDB == nil || cat.PDB.ConID < 3 {
		t.Errorf("catalog = %+v", cat)
	}
	sh, err := buildShape(cat, r, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(sh.skipped) != 1 || sh.skipped[0] != "NOTE" {
		t.Errorf("skipped = %v (the CLOB is not projected)", sh.skipped)
	}
	logs, err := listLogs(ctx, oc.mine)
	if err != nil || len(logs) == 0 {
		t.Fatalf("logs: %v %v", logs, err)
	}
	if dir := os.Getenv("ARTIO_CDC_ORACLE_RECORD"); dir != "" {
		cat.CurrentSCN = 2149537 // a recorded database is not a moving one
		for name, v := range map[string]any{"free23_catalog.json": cat, "free23_logs.json": logs} {
			b, _ := json.MarshalIndent(v, "", "  ")
			if err := os.WriteFile(filepath.Join(dir, name), append(b, '\n'), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// hookedStream is a stream of one fresh table whose probes the test can
// steer through the connector's test hooks.
type hookedStream struct {
	t      *testing.T
	db     *sql.DB // the pluggable database, for the writes
	qt     string
	oc     *conn
	probes atomic.Uint64
	mu     sync.Mutex
	seen   map[int64]int // changes per key
	ended  chan error
}

func newHookedStream(t *testing.T, table string, hooks testHooks) *hookedStream {
	t.Helper()
	dsn := os.Getenv("ARTIO_CDC_ORACLE_DSN")
	if dsn == "" {
		t.Skip("ARTIO_CDC_ORACLE_DSN is not set")
	}
	u, _ := url.Parse(dsn)
	u.Path = "/FREEPDB1"
	db, err := sql.Open("oracle", u.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	s := &hookedStream{t: t, db: db, qt: `"C##ARTIOCDC"."` + table + `"`, seen: map[int64]int{}, ended: make(chan error, 1)}
	_, _ = db.Exec(`DROP TABLE ` + s.qt + ` PURGE`) // nosemgrep: go.lang.security.audit.database.string-formatted-query.string-formatted-query, go.lang.security.audit.sqli.gosql-sqli.gosql-sqli -- test code
	s.exec(`CREATE TABLE ` + s.qt + ` (id NUMBER(18) PRIMARY KEY, v VARCHAR2(20))`)
	s.exec(`ALTER TABLE ` + s.qt + ` ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS`)
	s.exec(`INSERT INTO ` + s.qt + ` VALUES (0, 'seed')`)
	t.Cleanup(func() { _, _ = db.Exec(`DROP TABLE ` + s.qt + ` PURGE`) }) // nosemgrep: go.lang.security.audit.database.string-formatted-query.string-formatted-query, go.lang.security.audit.sqli.gosql-sqli.gosql-sqli -- test code

	c, err := open(cdc.Config{Block: "b", Table: "C##ARTIOCDC." + table, Connection: contract.Connection{URL: dsn, Driver: "oracle"},
		Options: cdc.Options{OptPDB: "FREEPDB1", cdc.OptPollInterval: "50ms"}, Batch: cdc.BatchOptions{MaxRows: 1, MaxWait: 20 * time.Millisecond}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	s.oc = c.(*conn)
	// Every probe reads the on-disk SCN, so redoCap counts the probes.
	cap := hooks.redoCap
	hooks.redoCap = func() uint64 {
		s.probes.Add(1)
		if cap != nil {
			return cap()
		}
		return math.MaxUint64
	}
	s.oc.hooks = hooks

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	snap, off, err := c.Snapshot(ctx, "C##ARTIOCDC."+table)
	if err != nil {
		t.Fatal(err)
	}
	for _, err := range snap {
		if err != nil {
			t.Fatal(err)
		}
	}
	go func() {
		for b, err := range c.Stream(ctx, off) {
			if err != nil {
				s.ended <- err
				return
			}
			s.mu.Lock()
			for _, ch := range b.Changes {
				s.seen[ch.Key[0].I]++
			}
			s.mu.Unlock()
		}
		s.ended <- nil
	}()
	s.afterProbes(2)
	return s
}

func (s *hookedStream) exec(q string) {
	s.t.Helper()
	if _, err := s.db.Exec(q); err != nil {
		s.t.Fatalf("%s: %v", q, err)
	}
}

// afterProbes waits until the stream has probed n more times.
func (s *hookedStream) afterProbes(n uint64) {
	s.t.Helper()
	want := s.probes.Load() + n
	for deadline := time.Now().Add(time.Minute); s.probes.Load() < want; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			s.t.Fatal("the stream stopped probing")
		}
	}
}

// pastOnDisk waits until the redo on disk reaches past the SCN now and the
// stream has probed since, so its cycles have mined beyond it.
func (s *hookedStream) pastOnDisk() {
	s.t.Helper()
	target := s.scn()
	for deadline := time.Now().Add(time.Minute); ; time.Sleep(50 * time.Millisecond) {
		var d uint64
		if err := s.oc.mine.QueryRow(`SELECT MIN(LAST_REDO_CHANGE#) FROM V$THREAD WHERE STATUS = 'OPEN'`).Scan(&d); err != nil {
			s.t.Fatal(err)
		}
		if d > target {
			break
		}
		if time.Now().After(deadline) {
			s.t.Fatal("the on-disk SCN did not move")
		}
	}
	s.afterProbes(3)
}

func (s *hookedStream) scn() uint64 {
	s.t.Helper()
	var n uint64
	if err := s.oc.mine.QueryRow(`SELECT CURRENT_SCN FROM V$DATABASE`).Scan(&n); err != nil {
		s.t.Fatal(err)
	}
	return n
}

// expect inserts a last row, waits for it, then wants every key in want
// changed exactly the given number of times.
func (s *hookedStream) expect(want map[int64]int) {
	s.t.Helper()
	s.exec(`INSERT INTO ` + s.qt + ` VALUES (999, 'last')`)
	for deadline := time.Now().Add(time.Minute); ; time.Sleep(50 * time.Millisecond) {
		s.mu.Lock()
		n := s.seen[999]
		s.mu.Unlock()
		if n > 0 {
			break
		}
		select {
		case err := <-s.ended:
			s.t.Fatalf("the stream ended: %v", err)
		default:
		}
		if time.Now().After(deadline) {
			s.t.Fatal("the last insert never arrived")
		}
	}
	s.afterProbes(3)
	s.mu.Lock()
	defer s.mu.Unlock()
	want[999] = 1
	for id, n := range want {
		if s.seen[id] != n {
			s.t.Errorf("key %d changed %d times in the stream, want %d (all: %v)", id, s.seen[id], n, s.seen)
		}
	}
}

// A commit is complete in memory (gone from V$TRANSACTION, visible to every
// session, below CURRENT_SCN) before LGWR has written its redo, and LogMiner
// reads only what is written. The test holds the redo the connector may treat
// as readable below a transaction's commit (redoCap, standing in for an LGWR
// write that has not finished) across several cycles, with the transaction's
// statement made before those cycles' probes and a later commit behind it,
// then lets it through: every transaction arrives, once. A cycle that mined
// to CURRENT_SCN instead lost both: the next cycle started above the first
// one's statement and dropped commits at or below what it had delivered.
func TestLiveOracleACommitNotYetOnDiskIsNotSkipped(t *testing.T) {
	var redoCap atomic.Uint64
	redoCap.Store(math.MaxUint64)
	s := newHookedStream(t, "LGWR_T", testHooks{redoCap: redoCap.Load})
	tx, err := s.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`INSERT INTO ` + s.qt + ` VALUES (1, 'early')`); err != nil {
		t.Fatal(err)
	}
	s.afterProbes(3) // seen open by a few probes
	redoCap.Store(s.scn())
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	s.exec(`INSERT INTO ` + s.qt + ` VALUES (2, 'later')`)
	s.afterProbes(5) // neither commit readable for a few cycles
	redoCap.Store(math.MaxUint64)
	s.expect(map[int64]int{1: 1, 2: 1})
}

// The listing of the transactions open on the table can miss one (a
// committing transaction is out of V$TRANSACTION before its commit SCN is
// taken; probe). Here every probe misses every transaction, so each cycle
// starts above the first statement of one that is open across it: LogMiner
// returns the rest of it without its start SCN, and the cycle mines again
// from further back instead of handing over half a transaction.
func TestLiveOracleATransactionTheListingMissedArrivesWhole(t *testing.T) {
	s := newHookedStream(t, "MISS_T", testHooks{hideOpen: func() bool { return true }})
	tx, err := s.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`INSERT INTO ` + s.qt + ` VALUES (1, 'early')`); err != nil {
		t.Fatal(err)
	}
	s.pastOnDisk() // the cycles' floor moves past the insert
	if _, err := tx.Exec(`UPDATE ` + s.qt + ` SET v = 'touched' WHERE id = 0`); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	s.expect(map[int64]int{0: 1, 1: 1})
}
