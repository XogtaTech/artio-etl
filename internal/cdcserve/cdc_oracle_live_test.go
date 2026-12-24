package cdcserve

// Live Oracle change-data-capture tests. They skip unless ARTIO_CDC_ORACLE_DSN
// names the service of a container database's CDB$ROOT and a common user, and
// were written against gvenzl/oracle-free:23-slim (a CDB with the pluggable
// database FREEPDB1). The database setup, once, from the host:
//
//	docker run -d --name artio-cdc-oracle -p 52176:1521 -e ORACLE_PASSWORD=ArtioCdc_2026 \
//	    -v artio-cdc-oracle-data:/opt/oracle/oradata gvenzl/oracle-free:23-slim
//	# wait for "DATABASE IS READY TO USE!" in `docker logs`, then, as SYSDBA inside the
//	# container (docker exec -i artio-cdc-oracle sqlplus -s / as sysdba):
//	ALTER SYSTEM SET db_recovery_file_dest_size = 30G SCOPE = BOTH;
//	SHUTDOWN IMMEDIATE
//	STARTUP MOUNT
//	ALTER DATABASE ARCHIVELOG;
//	ALTER DATABASE OPEN;
//	ALTER PLUGGABLE DATABASE ALL OPEN;
//	ALTER PLUGGABLE DATABASE ALL SAVE STATE;
//	ALTER DATABASE ADD SUPPLEMENTAL LOG DATA;
//	CREATE USER c##artiocdc IDENTIFIED BY "Artio_Cdc_2026" CONTAINER = ALL;
//	GRANT CREATE SESSION, SET CONTAINER, LOGMINING, SELECT ANY TRANSACTION, FLASHBACK ANY TABLE,
//	      SELECT ANY TABLE, CREATE TABLE, UNLIMITED TABLESPACE, SELECT_CATALOG_ROLE,
//	      EXECUTE_CATALOG_ROLE TO c##artiocdc CONTAINER = ALL;
//	GRANT EXECUTE ON DBMS_LOGMNR TO c##artiocdc CONTAINER = ALL;
//	ALTER USER c##artiocdc SET CONTAINER_DATA = ALL CONTAINER = CURRENT;
//
// then
//
//	ARTIO_CDC_ORACLE_DSN='oracle://c%23%23artiocdc:Artio_Cdc_2026@127.0.0.1:52176/FREE' \
//	    ARTIO_CDC_ORACLE_CONTAINER=artio-cdc-oracle \
//	    go test ./internal/cdcserve -run LiveOracle -v -timeout 40m
//
// The user is common, so it mines from CDB$ROOT and, with ALTER SESSION SET
// CONTAINER, also owns the test tables in FREEPDB1 (schema C##ARTIOCDC); the
// document names the pluggable database in its pdb field. Each test makes its
// own table and drops it. ARTIO_CDC_ORACLE_CONTAINER (the container's name,
// DOCKER_HOST honoured) enables the tests that run RMAN and switch logs; the
// bench is ARTIO_CDC_ORACLE_BENCH=1 (cdc_oracle_bench_test.go). The Iceberg
// catalog is written under t.TempDir().

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/runner"

	_ "github.com/sijms/go-ora/v2"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/cdc/oracle"
	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/sources"
)

const oraOwner = "C##ARTIOCDC"

type oraLive struct {
	t     *testing.T
	url   string // CDB$ROOT, for the connector
	db    *sql.DB
	dir   string
	cats  sources.Catalogs
	conns *contract.Connections
	table string
	pdb   string
}

func oraEnv(t *testing.T) (dsn, pdbDSN, pdb string) {
	t.Helper()
	dsn = os.Getenv("ARTIO_CDC_ORACLE_DSN")
	if dsn == "" {
		t.Skip("ARTIO_CDC_ORACLE_DSN is not set")
	}
	pdb = os.Getenv("ARTIO_CDC_ORACLE_PDB")
	if pdb == "" {
		pdb = "FREEPDB1"
	}
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	u.Path = "/" + pdb
	return dsn, u.String(), pdb
}

func newOraLive(t *testing.T, table string) *oraLive {
	t.Helper()
	dsn, pdbDSN, pdb := oraEnv(t)
	db, err := sql.Open("oracle", pdbDSN)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(16)
	dir := t.TempDir()
	_ = os.MkdirAll(filepath.Join(dir, "lake"), 0o755)
	e := &oraLive{t: t, url: dsn, db: db, dir: dir, table: strings.ToUpper(table), pdb: pdb,
		cats:  sources.Catalogs{"lake": {Kind: "hadoop", Warehouse: filepath.Join(dir, "lake"), Access: "readwrite"}},
		conns: &contract.Connections{Connections: map[string]contract.Connection{"ora": {URL: dsn, Driver: "oracle"}}}}
	e.cleanup()
	t.Cleanup(func() {
		if os.Getenv("ARTIO_CDC_ORACLE_KEEP") == "" { // kept, a table can still be mined by name
			e.cleanup()
		}
		db.Close()
	})
	return e
}

func (e *oraLive) qt() string { return `"` + oraOwner + `"."` + e.table + `"` }

func (e *oraLive) cleanup() {
	_, _ = e.db.Exec(`DROP TABLE ` + e.qt() + ` PURGE`) // nosemgrep: go.lang.security.audit.database.string-formatted-query.string-formatted-query -- test code
}

func (e *oraLive) exec(q string, args ...any) {
	e.t.Helper()
	if _, err := e.db.Exec(q, args...); err != nil {
		e.t.Fatalf("%s: %v", q, err)
	}
}

// create makes the standard table, fills it with rows and logs every column.
func (e *oraLive) create(rows int) {
	e.exec(`CREATE TABLE ` + e.qt() + ` (id NUMBER(18) PRIMARY KEY, customer VARCHAR2(50), amount NUMBER(18))`)
	e.exec(`ALTER TABLE ` + e.qt() + ` ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS`)
	if rows > 0 {
		e.exec(fmt.Sprintf(`INSERT INTO %s SELECT LEVEL, 'cust' || LEVEL, LEVEL * 10 FROM DUAL CONNECT BY LEVEL <= %d`, e.qt(), rows))
	}
}

func (e *oraLive) source() contract.Source {
	return contract.Source{Kind: "cdc", Connection: "ora", Driver: "oracle", Table: oraOwner + "." + e.table, PDB: e.pdb, PollInterval: "100ms"}
}

func (e *oraLive) doc(load contract.Load) *contract.Document {
	return &contract.Document{Version: "1.9", Pipeline: contract.Pipeline{
		Name: "oralive_" + strings.ToLower(e.table),
		Blocks: []contract.Block{{
			Name:   "src",
			Source: e.source(),
			Columns: []contract.Column{
				{Name: "id", Type: "bigint", Keep: true},
				{Name: "customer", Type: "string", Keep: true, Transform: &contract.Transform{Fn: "upper"}},
				{Name: "amount", Type: "bigint", Keep: true},
			}}},
		Targets: []contract.Target{{Block: "src", Format: "iceberg", Catalog: "lake", Table: "cdc." + strings.ToLower(e.table), Load: load}},
	}}
}

func (e *oraLive) serve(doc *contract.Document, tune func(*CDCOptions)) *served {
	e.t.Helper()
	if err := doc.Validate(); err != nil {
		e.t.Fatal(err)
	}
	l, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := l.Addr().String()
	l.Close()
	ctx, cancel := context.WithCancel(context.Background())
	ready := make(chan struct{})
	opts := CDCOptions{
		Options: runner.Options{Connections: e.conns, Catalogs: e.cats},
		Batch:   cdc.BatchOptions{MaxRows: 10_000, MaxWait: 200 * time.Millisecond},
		Listen:  addr, Ready: ready,
	}
	if tune != nil {
		tune(&opts)
	}
	s := &served{cancel: cancel, done: make(chan error, 1), addr: addr}
	go func() { s.done <- Serve(ctx, doc, opts) }()
	select {
	case <-ready:
	case err := <-s.done:
		e.t.Fatalf("serve ended before it was ready: %v", err)
	case <-time.After(10 * time.Minute):
		e.t.Fatal("serve not ready")
	}
	e.t.Cleanup(cancel)
	return s
}

func (e *oraLive) src() map[int64]string {
	rows, err := e.db.Query(`SELECT id, UPPER(customer), amount FROM ` + e.qt()) // nosemgrep: go.lang.security.audit.database.string-formatted-query.string-formatted-query -- test code
	if err != nil {
		e.t.Fatal(err)
	}
	defer rows.Close()
	out := map[int64]string{}
	for rows.Next() {
		var id, amount int64
		var c sql.NullString
		if err := rows.Scan(&id, &c, &amount); err != nil {
			e.t.Fatal(err)
		}
		cs := "<null>"
		if c.Valid {
			cs = c.String
		}
		out[id] = fmt.Sprintf("%s|%d", cs, amount)
	}
	return out
}

func (e *oraLive) lakeTable() string { return "cdc." + strings.ToLower(e.table) }

func (e *oraLive) lake() (map[int64]string, error) {
	f, _, err := sources.Read(contract.Source{Kind: "iceberg", Catalog: "lake", Table: e.lakeTable()},
		[]contract.Column{{Name: "id", Type: "bigint"}, {Name: "customer", Type: "string"}, {Name: "amount", Type: "bigint"}}, nil, e.cats)
	if err != nil {
		return nil, err
	}
	out := map[int64]string{}
	id, c, a := f.Index("id"), f.Index("customer"), f.Index("amount")
	for r := 0; r < f.NumRows(); r++ {
		k := f.At(r, id).I
		if _, dup := out[k]; dup {
			return nil, fmt.Errorf("key %d is in the target twice", k)
		}
		cs := "<null>"
		if v := f.At(r, c); !v.Null {
			cs = v.S
		}
		out[k] = fmt.Sprintf("%s|%d", cs, f.At(r, a).I)
	}
	return out, nil
}

func (e *oraLive) waitEqual(timeout time.Duration) {
	e.t.Helper()
	deadline := time.Now().Add(timeout)
	last := ""
	for {
		l, err := e.lake()
		if err != nil {
			last = err.Error()
		} else if s := e.src(); len(s) == len(l) && diff(s, l) == fmt.Sprintf("%d vs %d rows: []", len(s), len(l)) {
			return
		} else {
			last = diff(s, l)
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("target never equalled the source: %s", last)
		}
		time.Sleep(300 * time.Millisecond)
	}
}

// writers runs concurrent inserts, updates and deletes until stopped.
func (e *oraLive) writers(n int, stop <-chan struct{}, wg *sync.WaitGroup) {
	for w := 0; w < n; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				k := int64(i*n + w)
				lo := 1 + k*7%190_000
				for _, q := range []string{
					fmt.Sprintf(`INSERT INTO %s VALUES (%d, 'new%d', %d)`, e.qt(), 1_000_000+k, k, k),
					fmt.Sprintf(`UPDATE %s SET amount = amount + 1, customer = 'upd' || id WHERE id BETWEEN %d AND %d`, e.qt(), lo, lo+20),
					fmt.Sprintf(`DELETE FROM %s WHERE id = %d`, e.qt(), 100_000+k),
				} {
					if _, err := e.db.Exec(q); err != nil {
						return
					}
				}
				time.Sleep(5 * time.Millisecond)
			}
		}(w)
	}
}

// A 200k-row table is snapshotted while it is written to; the target equals the
// source exactly afterwards.
func TestLiveOracleSnapshotThenStreamHasNoGapAndNoDuplicate(t *testing.T) {
	e := newOraLive(t, "cdc_snap")
	e.create(200_000)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	e.writers(2, stop, &wg)
	time.Sleep(300 * time.Millisecond)
	s := e.serve(e.doc(replaceLoad("merge-on-read")), nil)
	time.Sleep(3 * time.Second)
	close(stop)
	wg.Wait()
	e.exec(`INSERT INTO ` + e.qt() + ` VALUES (2000000, 'last', 1)`)
	e.waitEqual(3 * time.Minute)
	eventually(t, 60*time.Second, "caught up", func() bool { r := s.report(t); return r.CaughtUp && r.State == "streaming" })
	r := s.report(t)
	t.Logf("snapshot rows %d, %d changes in %d batches, p50 %dms p99 %dms, lag %d %s", r.SnapshotRows, r.Changes, r.Batches, r.LatencyP50Ms, r.LatencyP99Ms, r.Lag, r.LagUnit)
	if r.SnapshotRows < 200_000 {
		t.Errorf("snapshot rows = %d", r.SnapshotRows)
	}
	if r.LagUnit != "scn" {
		t.Errorf("lag unit = %q", r.LagUnit)
	}
	if err := s.stop(); err != nil {
		t.Fatal(err)
	}
}

// A multi-statement transaction lands in one batch and one commit.
func TestLiveOracleATransactionLandsInOneBatch(t *testing.T) {
	e := newOraLive(t, "cdc_tx")
	e.create(100)
	s := e.serve(e.doc(replaceLoad("")), func(o *CDCOptions) { o.Batch = cdc.BatchOptions{MaxRows: 1, MaxWait: 50 * time.Millisecond} })
	e.waitEqual(60 * time.Second)
	time.Sleep(2 * time.Second)
	before := s.report(t)
	tx, err := e.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if _, err := tx.Exec(fmt.Sprintf(`INSERT INTO %s SELECT %d + LEVEL, 'tx', 1 FROM DUAL CONNECT BY LEVEL <= 200`, e.qt(), 1000+i*200)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := tx.Exec(fmt.Sprintf(`UPDATE %s SET amount = 2 WHERE id > 1000`, e.qt())); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	e.waitEqual(60 * time.Second)
	after := s.report(t)
	if after.Batches-before.Batches != 1 || after.Transactions-before.Transactions != 1 || after.Changes-before.Changes != 2000 {
		t.Errorf("batches %d, transactions %d, changes %d; want 1, 1, 2000",
			after.Batches-before.Batches, after.Transactions-before.Transactions, after.Changes-before.Changes)
	}
}

// A transaction that rolls back to a savepoint lands as what it committed.
func TestLiveOraclePartialRollbackAndRolledBackTransaction(t *testing.T) {
	e := newOraLive(t, "cdc_rb")
	e.create(20)
	s := e.serve(e.doc(replaceLoad("")), nil)
	e.waitEqual(60 * time.Second)
	ctx := context.Background()
	exec := func(tx *sql.Tx, q string) {
		if _, err := tx.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	tx, err := e.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	exec(tx, `INSERT INTO `+e.qt()+` VALUES (500, 'kept', 1)`)
	exec(tx, `SAVEPOINT s1`)
	exec(tx, `INSERT INTO `+e.qt()+` VALUES (501, 'undone', 1)`)
	exec(tx, `UPDATE `+e.qt()+` SET amount = 99 WHERE id = 5`)
	exec(tx, `ROLLBACK TO SAVEPOINT s1`)
	exec(tx, `UPDATE `+e.qt()+` SET amount = 7 WHERE id = 6`)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	tx, err = e.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	exec(tx, `INSERT INTO `+e.qt()+` VALUES (502, 'never', 1)`)
	exec(tx, `UPDATE `+e.qt()+` SET amount = 98 WHERE id = 7`)
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	e.exec(`INSERT INTO ` + e.qt() + ` VALUES (503, 'after', 1)`)
	e.waitEqual(60 * time.Second)
	l, _ := e.lake()
	if _, ok := l[501]; ok {
		t.Error("a row inserted after the savepoint and rolled back to it reached the target")
	}
	if _, ok := l[502]; ok {
		t.Error("a rolled-back row reached the target")
	}
	_ = s.stop()
}

func (e *oraLive) hasColumn(name string, want map[int64]string) func() bool {
	return func() bool {
		f, _, err := sources.Read(contract.Source{Kind: "iceberg", Catalog: "lake", Table: e.lakeTable()},
			[]contract.Column{{Name: "id", Type: "bigint"}, {Name: name, Type: "string"}}, nil, e.cats)
		if err != nil || f.Index(name) < 0 {
			return false
		}
		got := map[int64]string{}
		for r := 0; r < f.NumRows(); r++ {
			if v := f.At(r, f.Index(name)); !v.Null {
				got[f.At(r, f.Index("id")).I] = v.S
			}
		}
		if len(got) != len(want) {
			return false
		}
		for k, v := range want {
			if got[k] != v {
				return false
			}
		}
		return true
	}
}

// A column added mid-stream reaches the target (rows written just before the
// ALTER are read from redo whose columns LogMiner can no longer name); a type
// change stops the stream with a typed error and the target keeps what it had.
func TestLiveOracleSchemaChangesMidStream(t *testing.T) {
	e := newOraLive(t, "cdc_ddl")
	e.create(50)
	s := e.serve(e.doc(replaceLoad("")), nil)
	e.waitEqual(30 * time.Second)

	// Written, then altered at once: the stream reads the first from redo
	// that predates the new column.
	e.exec(`INSERT INTO ` + e.qt() + ` VALUES (900, 'before the alter', 9)`)
	e.exec(`UPDATE ` + e.qt() + ` SET amount = amount + 1 WHERE id <= 5`)
	e.exec(`ALTER TABLE ` + e.qt() + ` ADD (note VARCHAR2(50))`)
	e.exec(`INSERT INTO ` + e.qt() + ` VALUES (1000, 'new', 7, 'hello')`)
	e.exec(`UPDATE ` + e.qt() + ` SET note = 'old row' WHERE id = 5`)
	eventually(t, 60*time.Second, "the added column in the target", e.hasColumn("note", map[int64]string{1000: "hello", 5: "old row"}))
	e.waitEqual(30 * time.Second)

	// An empty column may change type; the stream must not follow it.
	e.exec(`ALTER TABLE ` + e.qt() + ` ADD (extra NUMBER)`)
	e.exec(`INSERT INTO ` + e.qt() + ` (id, customer, amount, note) VALUES (1001, 'x', 1, 'n')`)
	e.waitEqual(30 * time.Second)
	e.exec(`ALTER TABLE ` + e.qt() + ` MODIFY (extra VARCHAR2(10))`)
	e.exec(`INSERT INTO ` + e.qt() + ` (id, customer, amount, note) VALUES (2000, 'after', 9, 'x')`)
	select {
	case err := <-s.done:
		if cdc.CodeOf(err) != cdc.ErrTypeChanged {
			t.Fatalf("stopped with %v, want the typed code", err)
		}
		t.Logf("stopped: %v", err)
	case <-time.After(60 * time.Second):
		t.Fatal("a type change did not stop the stream")
	}
	l, _ := e.lake()
	if _, ok := l[2000]; ok {
		t.Error("the row with the changed type reached the target")
	}
}

// A dropped key or projected column stops the stream with its own code.
func TestLiveOracleDroppedColumnsAreRefused(t *testing.T) {
	for name, tc := range map[string]struct {
		ddl  string
		code string
	}{
		"projected column": {`ALTER TABLE %s DROP COLUMN amount`, cdc.ErrColumnDropped},
		"key column":       {`ALTER TABLE %s DROP COLUMN id CASCADE CONSTRAINTS`, cdc.ErrKeyDropped},
	} {
		t.Run(name, func(t *testing.T) {
			e := newOraLive(t, "cdc_drop")
			e.create(20)
			s := e.serve(e.doc(replaceLoad("")), nil)
			e.waitEqual(30 * time.Second)
			e.exec(fmt.Sprintf(tc.ddl, e.qt()))
			select {
			case err := <-s.done:
				if cdc.CodeOf(err) != tc.code {
					t.Fatalf("stopped with %v, want %s", err, tc.code)
				}
				t.Logf("stopped: %v", err)
			case <-time.After(60 * time.Second):
				t.Fatal("the stream did not stop")
			}
		})
	}
}

func TestLiveOracleHistorizedKeepsClosedAndOpenVersions(t *testing.T) {
	e := newOraLive(t, "cdc_hist")
	e.create(0)
	e.exec(`INSERT INTO ` + e.qt() + ` SELECT 1, 'ann', 10 FROM DUAL UNION ALL SELECT 2, 'bob', 20 FROM DUAL UNION ALL SELECT 3, 'cy', 30 FROM DUAL`)
	doc := e.doc(contract.Load{Mode: "scd2", Keys: []string{"id"}, TrackedColumns: []string{"customer", "amount"},
		EffectiveFrom: "_cdc_ts", DeletedFlag: "is_deleted",
		Deletes: &contract.Deletes{DetectedBy: "operation", OperationColumn: "_cdc_op", Codes: []string{"D"}}})
	s := e.serve(doc, nil)
	step := func(sql string) { e.exec(fmt.Sprintf(sql, e.qt())); time.Sleep(900 * time.Millisecond) } // each in its own batch
	step(`UPDATE %s SET amount = 11 WHERE id = 1`)
	step(`UPDATE %s SET customer = 'robert' WHERE id = 2`)
	step(`DELETE FROM %s WHERE id = 3`)
	step(`UPDATE %s SET amount = 12 WHERE id = 1`)

	var got []string
	eventually(t, 60*time.Second, "six versions", func() bool {
		f, _, err := sources.Read(contract.Source{Kind: "iceberg", Catalog: "lake", Table: e.lakeTable()},
			[]contract.Column{{Name: "id", Type: "bigint"}, {Name: "customer", Type: "string"}, {Name: "amount", Type: "bigint"},
				{Name: "is_current", Type: "boolean"}, {Name: "effective_to", Type: "timestamp"}, {Name: "is_deleted", Type: "boolean"}}, nil, e.cats)
		if err != nil {
			return false
		}
		got = nil
		for r := 0; r < f.NumRows(); r++ {
			to := "open"
			if !f.At(r, f.Index("effective_to")).Null {
				to = "closed"
			}
			got = append(got, fmt.Sprintf("%d/%s/%d/current=%v/%s/deleted=%v", f.At(r, 0).I, f.At(r, 1).S, f.At(r, 2).I,
				f.At(r, f.Index("is_current")).B, to, f.At(r, f.Index("is_deleted")).B))
		}
		return len(got) == 6
	})
	want := []string{
		"1/ANN/10/current=false/closed/deleted=false", "1/ANN/11/current=false/closed/deleted=false", "1/ANN/12/current=true/open/deleted=false",
		"2/BOB/20/current=false/closed/deleted=false", "2/ROBERT/20/current=true/open/deleted=false",
		"3/CY/30/current=false/closed/deleted=true",
	}
	have := map[string]bool{}
	for _, g := range got {
		have[g] = true
	}
	for _, w := range want {
		if !have[w] {
			t.Errorf("missing version %s\nhave %v", w, got)
		}
	}
	_ = s.stop()
}

// The prerequisites are checked at startup and refused with the statement.
func TestLiveOracleSupplementalLoggingIsCheckedAtStartup(t *testing.T) {
	e := newOraLive(t, "cdc_supp")
	e.exec(`CREATE TABLE ` + e.qt() + ` (id NUMBER(18) PRIMARY KEY, customer VARCHAR2(50), amount NUMBER(18))`)
	e.exec(`INSERT INTO ` + e.qt() + ` VALUES (1, 'a', 1)`)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	run := func() error {
		doc := e.doc(replaceLoad(""))
		if err := doc.Validate(); err != nil {
			t.Fatal(err)
		}
		return Serve(ctx, doc, CDCOptions{Options: runner.Options{Connections: e.conns, Catalogs: e.cats}})
	}
	err := run()
	if cdc.CodeOf(err) != cdc.ErrSupplementalLogging || !strings.Contains(err.Error(), "ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS") {
		t.Fatalf("no table logging: %v", err)
	}
	t.Logf("refused: %v", err)
	// Primary key logging covers the merge key and still is not enough: an
	// update would name only what it changed.
	e.exec(`ALTER TABLE ` + e.qt() + ` ADD SUPPLEMENTAL LOG DATA (PRIMARY KEY) COLUMNS`)
	err = run()
	if cdc.CodeOf(err) != cdc.ErrSupplementalLogging || !strings.Contains(err.Error(), "Primary key logging is on") {
		t.Fatalf("pk logging: %v", err)
	}
	e.exec(`ALTER TABLE ` + e.qt() + ` ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS`)
	ctx2, cancel2 := context.WithCancel(ctx)
	defer cancel2()
	s := e.serve(e.doc(replaceLoad("")), nil)
	e.waitEqual(30 * time.Second)
	_ = s.stop()
	_ = ctx2
}

// The prerequisites the test database does not meet cannot be toggled live
// (ARCHIVELOG needs a restart); a login without privileges and a connection to
// the wrong container can.
func TestLiveOracleMissingPrivilegesAndWrongContainerAreRefused(t *testing.T) {
	container := os.Getenv("ARTIO_CDC_ORACLE_CONTAINER")
	if container == "" {
		t.Skip("ARTIO_CDC_ORACLE_CONTAINER is not set")
	}
	e := newOraLive(t, "cdc_priv")
	e.create(5)
	sqlplus := func(script string) {
		cmd := exec.Command("docker", "exec", "-i", container, "sqlplus", "-s", "/", "as", "sysdba")
		cmd.Stdin = strings.NewReader("WHENEVER SQLERROR CONTINUE\n" + script + "\n")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("sqlplus: %v\n%s", err, out)
		}
	}
	sqlplus(`DROP USER c##artionopriv CASCADE;
CREATE USER c##artionopriv IDENTIFIED BY "Artio_Nopriv_2026" CONTAINER = ALL;
GRANT CREATE SESSION TO c##artionopriv CONTAINER = ALL;`)
	defer sqlplus(`DROP USER c##artionopriv CASCADE;`)

	dsn, _, _ := oraEnv(t)
	u, _ := url.Parse(dsn)
	u.User = url.UserPassword("c##artionopriv", "Artio_Nopriv_2026")
	conns := &contract.Connections{Connections: map[string]contract.Connection{"ora": {URL: u.String(), Driver: "oracle"}}}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	doc := e.doc(replaceLoad(""))
	_ = doc.Validate()
	err := Serve(ctx, doc, CDCOptions{Options: runner.Options{Connections: conns, Catalogs: e.cats}})
	if cdc.CodeOf(err) != cdc.ErrPrivilege || !strings.Contains(err.Error(), "GRANT LOGMINING TO C##ARTIONOPRIV") || !strings.Contains(err.Error(), "GRANT EXECUTE ON SYS.DBMS_LOGMNR") {
		t.Fatalf("no privileges: %v", err)
	}
	t.Logf("refused: %v", err)

	// The privileged user connected to the pluggable database, not CDB$ROOT.
	u, _ = url.Parse(dsn)
	u.Path = "/" + e.pdb
	conns.Connections["ora"] = contract.Connection{URL: u.String(), Driver: "oracle"}
	err = Serve(ctx, doc, CDCOptions{Options: runner.Options{Connections: conns, Catalogs: e.cats}})
	if cdc.CodeOf(err) != cdc.ErrContainer {
		t.Fatalf("pdb connection: %v", err)
	}
	t.Logf("refused: %v", err)
}

// A position before the oldest redo log is refused, whether the logs were
// purged or it never held them.
func TestLiveOracleUnavailablePositionIsRefused(t *testing.T) {
	e := newOraLive(t, "cdc_purged")
	e.create(100)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	opts := func(from string) CDCOptions {
		return CDCOptions{Options: runner.Options{Connections: e.conns, Catalogs: e.cats}, From: from}
	}
	doc := e.doc(replaceLoad(""))
	_ = doc.Validate()
	err := Serve(ctx, doc, opts("oracle:1000"))
	if cdc.CodeOf(err) != cdc.ErrPositionUnavailable {
		t.Fatalf("an SCN before every log: %v", err)
	}
	t.Logf("refused: %v", err)

	container := os.Getenv("ARTIO_CDC_ORACLE_CONTAINER")
	if container == "" {
		t.Log("ARTIO_CDC_ORACLE_CONTAINER is not set; the RMAN purge is skipped")
		return
	}
	s := e.serve(e.doc(replaceLoad("")), nil)
	e.exec(`UPDATE ` + e.qt() + ` SET amount = amount + 1`)
	e.waitEqual(60 * time.Second)
	eventually(t, 30*time.Second, "idle", func() bool { return s.report(t).CaughtUp })
	if err := s.stop(); err != nil {
		t.Fatal(err)
	}
	committed := e.committedOffset(t)
	e.exec(`UPDATE ` + e.qt() + ` SET amount = amount + 1 WHERE id < 50`) // a change the stopped stream will not see

	run := func(in string, args ...string) {
		c := exec.Command("docker", append([]string{"exec", "-i", container}, args...)...)
		c.Stdin = strings.NewReader(in)
		if out, err := c.CombinedOutput(); err != nil {
			t.Fatalf("%v: %v\n%s", args, err, out)
		}
	}
	// Cycle every online group (so the one holding the position is reused), then
	// delete the archived copies, as a retention policy outside the database
	// would (the image has no RMAN; the archived logs are files under
	// $ORACLE_HOME/dbs).
	for i := 0; i < 6; i++ {
		run("ALTER SYSTEM SWITCH LOGFILE;\nALTER SYSTEM CHECKPOINT;\n", "sqlplus", "-s", "/", "as", "sysdba")
	}
	run("", "sh", "-c", "rm -f $ORACLE_HOME/dbs/arch*.dbf")
	s2doc := e.doc(replaceLoad(""))
	_ = s2doc.Validate()
	err = Serve(ctx, s2doc, CDCOptions{Options: runner.Options{Connections: e.conns, Catalogs: e.cats}})
	if cdc.CodeOf(err) != cdc.ErrPositionUnavailable {
		t.Fatalf("after the purge (committed %s): %v", committed, err)
	}
	t.Logf("refused after the purge: %v", err)
}

// `cdc status` reads the table's offset, in the driver's own form.
func TestLiveOracleStatusAndReplay(t *testing.T) {
	e := newOraLive(t, "cdc_status")
	e.create(100)
	s := e.serve(e.doc(replaceLoad("")), nil)
	e.exec(`UPDATE ` + e.qt() + ` SET amount = amount + 1 WHERE id <= 10`)
	e.waitEqual(60 * time.Second)
	eventually(t, 30*time.Second, "idle", func() bool { return s.report(t).CaughtUp })
	if err := s.stop(); err != nil {
		t.Fatal(err)
	}
	committed := e.committedOffset(t)
	if !strings.HasPrefix(committed, "oracle:") {
		t.Fatalf("status offset = %q", committed)
	}
	t.Logf("cdc status offset: %s", committed)

	// Writes while nothing runs; the restart resumes from the table's own offset.
	e.exec(`DELETE FROM ` + e.qt() + ` WHERE id > 90`)
	s = e.serve(e.doc(replaceLoad("")), nil)
	e.waitEqual(60 * time.Second)
	if err := s.stop(); err != nil {
		t.Fatal(err)
	}

	// A replay from the committed offset re-applies and stops.
	committed = e.committedOffset(t)
	e.exec(`INSERT INTO ` + e.qt() + ` VALUES (5000, 'after', 1)`)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	doc := e.doc(replaceLoad(""))
	_ = doc.Validate()
	err := Serve(ctx, doc, CDCOptions{Options: runner.Options{Connections: e.conns, Catalogs: e.cats},
		From: strings.TrimPrefix(committed, "oracle:"), ExitWhenCaughtUp: true, Batch: cdc.BatchOptions{MaxWait: 100 * time.Millisecond}})
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	e.waitEqual(30 * time.Second)
}

func (e *oraLive) committedOffset(t *testing.T) string {
	doc := e.doc(replaceLoad(""))
	_ = doc.Validate()
	st, err := CDCStatus(context.Background(), doc, runner.Options{Catalogs: e.cats})
	if err != nil || len(st) == 0 {
		t.Fatalf("status: %v", err)
	}
	return st[0].Offset
}

func (e *oraLive) writeFiles(t *testing.T, doc *contract.Document) files {
	t.Helper()
	l, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := l.Addr().String()
	l.Close()
	f := files{doc: filepath.Join(e.dir, "doc.json"), conns: filepath.Join(e.dir, "connections.json"), cats: filepath.Join(e.dir, "catalogs.json"), addr: addr}
	raw, _ := json.Marshal(doc)
	_ = os.WriteFile(f.doc, raw, 0o644)
	raw, _ = json.Marshal(map[string]any{"connections": map[string]any{"ora": map[string]any{"url": e.url, "driver": "oracle"}}})
	_ = os.WriteFile(f.conns, raw, 0o644)
	raw, _ = json.Marshal(e.cats)
	_ = os.WriteFile(f.cats, raw, 0o644)
	return f
}

// subprocess runs `artio-etl serve` and reads its metrics.
type oraProc struct {
	t    *testing.T
	bin  string
	f    files
	cmd  *exec.Cmd
	logs *bytes
}

func (e *oraLive) proc(t *testing.T, doc *contract.Document) *oraProc {
	if err := doc.Validate(); err != nil {
		t.Fatal(err)
	}
	return &oraProc{t: t, bin: buildBinary(t, e.dir), f: e.writeFiles(t, doc)}
}

func (p *oraProc) start() {
	p.cmd = exec.Command(p.bin, "serve", p.f.doc, "--connections-file", p.f.conns, "--catalogs-file", p.f.cats, "--progress-addr", p.f.addr, "--batch-interval", "100ms") // nosemgrep: go.lang.security.audit.dangerous-exec-command.dangerous-exec-command -- test code
	p.logs = &bytes{}
	p.cmd.Stderr = p.logs
	if err := p.cmd.Start(); err != nil {
		p.t.Fatal(err)
	}
	cmd := p.cmd
	p.t.Cleanup(func() { _ = cmd.Process.Kill() })
}

func (p *oraProc) metrics() (BlockReport, bool) {
	resp, err := http.Get("http://" + p.f.addr + "/metrics")
	if err != nil {
		return BlockReport{}, false
	}
	defer resp.Body.Close()
	var r Report
	if json.NewDecoder(resp.Body).Decode(&r) != nil || len(r.Blocks) == 0 {
		return BlockReport{}, false
	}
	return r.Blocks[0], true
}

func (p *oraProc) kill9() {
	_ = p.cmd.Process.Signal(os_SIGKILL)
	_, _ = p.cmd.Process.Wait()
}

// kill -9 of the serve subprocess mid-stream with writes continuing.
func TestLiveOracleKill9ResumesFromTheCommittedOffset(t *testing.T) {
	e := newOraLive(t, "cdc_kill")
	e.create(20_000)
	p := e.proc(t, e.doc(replaceLoad("")))
	p.start()
	eventually(t, 5*time.Minute, "streaming", func() bool { r, ok := p.metrics(); return ok && r.State == "streaming" })
	stop := make(chan struct{})
	var wg sync.WaitGroup
	e.writers(1, stop, &wg)
	eventually(t, 2*time.Minute, "some batches", func() bool { r, _ := p.metrics(); return r.Batches >= 5 })
	p.kill9()
	time.Sleep(2 * time.Second)
	p.start()
	eventually(t, 3*time.Minute, "restarted", func() bool { r, ok := p.metrics(); return ok && r.State == "streaming" })
	time.Sleep(2 * time.Second)
	close(stop)
	wg.Wait()
	e.waitEqual(3 * time.Minute)
	if !strings.Contains(p.logs.String(), "resuming from the table's committed offset") {
		t.Errorf("the restart did not resume from the table's offset:\n%s", p.logs.String())
	}
	_ = p.cmd.Process.Signal(os_SIGTERM)
	_, _ = p.cmd.Process.Wait()
}

// A transaction that began before the stream did, or before it was killed, and
// commits after, arrives whole: its early statements are before the offset the
// stream committed, which is why the offset carries a floor.
func TestLiveOracleATransactionOpenAcrossASnapshotAndAKill(t *testing.T) {
	e := newOraLive(t, "cdc_open")
	e.create(1000)
	ctx := context.Background()
	long, err := e.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer long.Rollback()
	if _, err := long.ExecContext(ctx, `INSERT INTO `+e.qt()+` SELECT 800000 + LEVEL, 'long', 1 FROM DUAL CONNECT BY LEVEL <= 50`); err != nil {
		t.Fatal(err)
	}
	p := e.proc(t, e.doc(replaceLoad("")))
	p.start()
	eventually(t, 5*time.Minute, "streaming", func() bool { r, ok := p.metrics(); return ok && r.State == "streaming" })

	// Other transactions commit while the long one is open; the stream commits
	// past the long one's first statement.
	for i := 0; i < 5; i++ {
		e.exec(fmt.Sprintf(`UPDATE %s SET amount = amount + 1 WHERE id = %d`, e.qt(), i+1))
		time.Sleep(300 * time.Millisecond)
	}
	eventually(t, time.Minute, "the commits to land", func() bool { r, _ := p.metrics(); return r.Changes >= 5 })
	// The offset the stream has committed carries the floor: the oldest
	// transaction on the table is still open.
	r, _ := p.metrics()
	if !strings.Contains(r.Offset, "@") {
		t.Errorf("the offset %q carries no floor while a transaction is open", r.Offset)
	}
	t.Logf("offset while the long transaction is open: %s", r.Offset)
	p.kill9()
	// The long transaction commits while the stream is down, with a statement
	// after the crash too.
	if _, err := long.ExecContext(ctx, `UPDATE `+e.qt()+` SET amount = 2 WHERE id > 800000`); err != nil {
		t.Fatal(err)
	}
	if err := long.Commit(); err != nil {
		t.Fatal(err)
	}
	e.exec(`INSERT INTO ` + e.qt() + ` VALUES (900001, 'after', 1)`)
	p.start()
	e.waitEqual(3 * time.Minute)
	l, _ := e.lake()
	if len(l) != 1000+50+1 {
		t.Errorf("target holds %d rows", len(l))
	}
	t.Logf("offset after the restart: %s", e.committedOffset(t))
	_ = p.cmd.Process.Signal(os_SIGTERM)
	_, _ = p.cmd.Process.Wait()
}

// A transaction open when the snapshot is taken and committed after it.
func TestLiveOracleATransactionOpenAtTheSnapshot(t *testing.T) {
	e := newOraLive(t, "cdc_open2")
	e.create(100)
	ctx := context.Background()
	long, err := e.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer long.Rollback()
	if _, err := long.ExecContext(ctx, `INSERT INTO `+e.qt()+` VALUES (700001, 'early', 1)`); err != nil {
		t.Fatal(err)
	}
	if _, err := long.ExecContext(ctx, `UPDATE `+e.qt()+` SET amount = 5 WHERE id = 3`); err != nil {
		t.Fatal(err)
	}
	s := e.serve(e.doc(replaceLoad("")), nil)
	e.exec(`UPDATE ` + e.qt() + ` SET amount = 6 WHERE id = 4`)
	time.Sleep(time.Second)
	if err := long.Commit(); err != nil {
		t.Fatal(err)
	}
	e.waitEqual(60 * time.Second)
	l, _ := e.lake()
	if l[700001] != "EARLY|1" || l[3] != "CUST3|5" {
		t.Errorf("the long transaction's rows: %v %v", l[700001], l[3])
	}
	_ = s.stop()
}

// Every type the connector reads, in the snapshot and in the stream: the same
// values inserted before the snapshot and after it come out identical.
func TestLiveOracleTypesReadTheSameInTheSnapshotAndTheStream(t *testing.T) {
	e := newOraLive(t, "cdc_types")
	e.exec(`CREATE TABLE ` + e.qt() + ` (id NUMBER(10) PRIMARY KEY, n_int NUMBER(18), n_dec NUMBER(12,4), n_big NUMBER(30), n_any NUMBER,
		bd BINARY_DOUBLE, bf BINARY_FLOAT, v VARCHAR2(100 CHAR), c CHAR(5), nv NVARCHAR2(50), d DATE, ts TIMESTAMP(6),
		tz TIMESTAMP(6) WITH TIME ZONE, ltz TIMESTAMP(6) WITH LOCAL TIME ZONE, r RAW(16), lobc CLOB)`)
	e.exec(`ALTER TABLE ` + e.qt() + ` ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS`)
	cols := `(id, n_int, n_dec, n_big, n_any, bd, bf, v, c, nv, d, ts, tz, ltz, r)`
	rows := map[string]string{
		"full": `-9007199254740993, -12.34, 123456789012345678901234567890, 0.000001234, 3.5, -0.125,
			'it''s "q"' || CHR(10) || 'line2 é 😀', 'ab', N'日本語 \ back', TO_DATE('2020-02-03 04:05:06', 'YYYY-MM-DD HH24:MI:SS'),
			TIMESTAMP '2020-02-03 04:05:06.123456', TIMESTAMP '2020-02-03 04:05:06.123456 +05:30', TIMESTAMP '2020-02-03 04:05:06.5',
			HEXTORAW('00ff10')`,
		"nulls": `NULL, NULL, NULL, NULL, NULL, NULL, '', NULL, NULL, NULL, NULL, NULL, NULL, NULL`,
		"edges": `0, 0.0001, 100000000000000000000, 1.5E-10, -0.25, 0.5, 'x', 'abcde', N'é', TO_DATE('0001-01-01', 'YYYY-MM-DD'),
			TIMESTAMP '9999-12-31 23:59:59.999999', TIMESTAMP '1999-12-31 23:59:59 -08:00', TIMESTAMP '2000-01-01 00:00:00', HEXTORAW('')`,
	}
	ins := func(id int, kind string) {
		e.exec(fmt.Sprintf(`INSERT INTO %s %s VALUES (%d, %s)`, e.qt(), cols, id, rows[kind]))
	}
	ins(1, "full")
	ins(3, "nulls")
	ins(5, "edges")
	doc := e.doc(replaceLoad(""))
	doc.Pipeline.Blocks[0].Columns = []contract.Column{
		{Name: "id", Type: "bigint", Keep: true},
		{Name: "n_int", Keep: true}, {Name: "n_dec", Type: "decimal(12,4)", Keep: true}, {Name: "n_big", Keep: true}, {Name: "n_any", Keep: true},
		{Name: "bd", Keep: true}, {Name: "bf", Keep: true}, {Name: "v", Keep: true}, {Name: "c", Keep: true}, {Name: "nv", Keep: true},
		{Name: "d", Keep: true}, {Name: "ts", Keep: true}, {Name: "tz", Keep: true}, {Name: "ltz", Keep: true}, {Name: "r", Type: "string", Keep: true},
	}
	s := e.serve(doc, nil)
	ins(2, "full")
	ins(4, "nulls")
	ins(6, "edges")
	// A one-column update of a full row: the new row is the old with the set
	// list laid over it.
	e.exec(`UPDATE ` + e.qt() + ` SET v = 'changed' WHERE id = 2`)
	e.exec(`UPDATE ` + e.qt() + ` SET tz = NULL, n_dec = 99.9999 WHERE id = 6`)
	ins(7, "full")
	e.exec(`DELETE FROM ` + e.qt() + ` WHERE id = 7`)

	read := func() (map[int64]string, error) {
		f, _, err := sources.Read(contract.Source{Kind: "iceberg", Catalog: "lake", Table: e.lakeTable()}, []contract.Column{
			{Name: "id", Type: "bigint"}, {Name: "n_int", Type: "bigint"}, {Name: "n_dec", Type: "decimal(12,4)"}, {Name: "n_big", Type: "string"},
			{Name: "n_any", Type: "string"}, {Name: "bd", Type: "double"}, {Name: "bf", Type: "double"}, {Name: "v", Type: "string"},
			{Name: "c", Type: "string"}, {Name: "nv", Type: "string"}, {Name: "d", Type: "timestamp"}, {Name: "ts", Type: "timestamp"},
			{Name: "tz", Type: "timestamp"}, {Name: "ltz", Type: "timestamp"}, {Name: "r", Type: "string"}}, nil, e.cats)
		if err != nil {
			return nil, err
		}
		out := map[int64]string{}
		for r := 0; r < f.NumRows(); r++ {
			var parts []string
			for c := 1; c < len(f.Fields); c++ {
				v := f.At(r, c)
				switch {
				case v.Null:
					parts = append(parts, f.Fields[c].Name+"=<null>")
				default:
					parts = append(parts, fmt.Sprintf("%s=%s", f.Fields[c].Name, v.String()))
				}
			}
			out[f.At(r, 0).I] = strings.Join(parts, "|")
		}
		return out, nil
	}
	var got map[int64]string
	eventually(t, 90*time.Second, "six rows in the target", func() bool {
		var err error
		got, err = read()
		return err == nil && len(got) == 6 && strings.Contains(got[2], "changed") && strings.Contains(got[6], "tz=<null>")
	})
	// Rows 2, 4 and 6 went through redo, 1, 3 and 5 through the snapshot; the
	// same data must read the same, row for row.
	same := func(a, b int64, fix func(string) string) {
		t.Helper()
		ra, rb := got[a], got[b]
		if fix != nil {
			rb = fix(rb)
		}
		if ra != rb {
			t.Errorf("row %d (snapshot) and row %d (stream) differ:\n  %s\n  %s", a, b, ra, rb)
		}
	}
	same(1, 2, func(s string) string {
		v := got[1][strings.Index(got[1], "v=")+2 : strings.Index(got[1], "|c=")]
		return strings.Replace(s, "v=changed", "v="+v, 1)
	})
	same(3, 4, nil)
	same(5, 6, func(s string) string {
		return strings.Replace(strings.Replace(s, "tz=<null>", "tz=2000-01-01T07:59:59Z", 1), "n_dec=99.9999", "n_dec=0.0001", 1)
	})
	t.Logf("full row through redo:   %s", got[2])
	t.Logf("edges row through redo:  %s", got[6])
	t.Logf("nulls row through redo:  %s", got[4])
	for _, want := range []string{"n_int=-9007199254740993", "n_big=123456789012345678901234567890", "n_any=0.000001234", "bd=3.5", "bf=-0.125",
		"nv=日本語 \\ back", "c=ab   ", "r=AP8Q"} {
		if !strings.Contains(got[2], want) {
			t.Errorf("row 2 lacks %q:\n%s", want, got[2])
		}
	}
	if !strings.Contains(got[1], "line2 é 😀") || !strings.Contains(got[1], "it's \"q\"\nline2") {
		t.Errorf("row 1 lacks the text value:\n%s", got[1])
	}
	if err := s.stop(); err != nil {
		t.Fatal(err)
	}
}

// A burst of small transactions from several sessions at once loses none: the
// mining cycles overlap commits, open transactions and log switches.
func TestLiveOracleABurstOfSmallTransactionsLosesNone(t *testing.T) {
	e := newOraLive(t, "cdc_burst")
	e.create(5000)
	s := e.serve(e.doc(replaceLoad("merge-on-read")), nil)
	const writers, perWriter = 4, 400
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			ctx := context.Background()
			for i := 0; i < perWriter; i++ {
				tx, err := e.db.BeginTx(ctx, nil)
				if err != nil {
					t.Error(err)
					return
				}
				base := 1_000_000 + (w*perWriter+i)*20
				for _, q := range []string{
					fmt.Sprintf(`INSERT INTO %s SELECT %d + LEVEL, 'n' || LEVEL, LEVEL FROM DUAL CONNECT BY LEVEL <= 20`, e.qt(), base),
					fmt.Sprintf(`UPDATE %s SET amount = amount + 1 WHERE id BETWEEN %d AND %d`, e.qt(), 1+(w*perWriter+i)%4900, 20+(w*perWriter+i)%4900),
					fmt.Sprintf(`DELETE FROM %s WHERE id BETWEEN %d AND %d`, e.qt(), base-20*50+1, base-20*50+10),
				} {
					if _, err := tx.ExecContext(ctx, q); err != nil {
						t.Error(err)
						return
					}
				}
				if err := tx.Commit(); err != nil {
					t.Error(err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	e.waitEqual(3 * time.Minute)
	r := s.report(t)
	t.Logf("%d transactions, %d changes in %d batches", r.Transactions, r.Changes, r.Batches)
	if err := s.stop(); err != nil {
		t.Fatal(err)
	}
}

// The batch reader's Oracle dialect (the minimal one the engine's JDBC layer
// has: the URL, FETCH FIRST, the document's column spelling) reads a table
// the cdc connector also follows.
func TestLiveOracleJDBCDialectReadsATable(t *testing.T) {
	e := newOraLive(t, "cdc_jdbc")
	e.exec(`CREATE TABLE ` + e.qt() + ` (id NUMBER(18) PRIMARY KEY, customer VARCHAR2(50), amount NUMBER(12,2), created DATE)`)
	e.exec(`INSERT INTO ` + e.qt() + ` SELECT LEVEL, 'cust' || LEVEL, LEVEL + 0.25, DATE '2020-02-03' + LEVEL FROM DUAL CONNECT BY LEVEL <= 20`)
	_, pdbDSN, _ := oraEnv(t)
	conns := &contract.Connections{Connections: map[string]contract.Connection{"ora": {URL: pdbDSN, Driver: "oracle"}}}
	src := contract.Source{Kind: "jdbc", Connection: "ora", Table: `"` + oraOwner + `".` + e.table} // C##... is no plain identifier
	cols := []contract.Column{{Name: "id", Type: "bigint"}, {Name: "customer", Type: "string"}, {Name: "amount", Type: "decimal(12,2)"}, {Name: "created", Type: "timestamp"}}
	f, _, err := sources.Read(src, cols, conns, nil)
	if err != nil {
		t.Fatal(err)
	}
	if f.NumRows() != 20 || f.Index("id") != 0 || f.Index("customer") != 1 {
		t.Fatalf("rows %d, columns %v", f.NumRows(), f.Fields)
	}
	if got := f.At(2, f.Index("customer")).S; got != "cust3" {
		t.Errorf("customer = %q", got)
	}
	if got := f.At(2, f.Index("amount")); got.String() != "3.25" {
		t.Errorf("amount = %v", got)
	}
	if got := f.At(2, f.Index("created")).T; got.Format("2006-01-02") != "2020-02-06" {
		t.Errorf("created = %v", got)
	}
	s, err := sources.Open(src, cols, conns, nil, sources.ReadOptions{Limit: 3})
	if err != nil {
		t.Fatal(err)
	}
	rows := 0
	for b, err := range s.Batches {
		if err != nil {
			t.Fatal(err)
		}
		rows += b.NumRows()
	}
	if rows != 3 {
		t.Errorf("limit 3 gave %d rows", rows)
	}
	s, err = sources.Open(src, cols, conns, nil, sources.ReadOptions{Filters: []string{"id > 17"}})
	if err != nil {
		t.Fatal(err)
	}
	rows = 0
	for b, err := range s.Batches {
		if err != nil {
			t.Fatal(err)
		}
		rows += b.NumRows()
	}
	if rows != 3 {
		t.Errorf("filter id > 17 gave %d rows", rows)
	}
}

// The least-privileged login docs/CDC.md names (no SELECT_CATALOG_ROLE, no
// SELECT ANY anything) streams a table.
func TestLiveOracleTheDocumentedLeastPrivilegeUserStreams(t *testing.T) {
	container := os.Getenv("ARTIO_CDC_ORACLE_CONTAINER")
	if container == "" {
		t.Skip("ARTIO_CDC_ORACLE_CONTAINER is not set")
	}
	e := newOraLive(t, "cdc_least")
	e.create(50)
	sqlplus := func(script string) string {
		cmd := exec.Command("docker", "exec", "-i", container, "sqlplus", "-s", "/", "as", "sysdba")
		cmd.Stdin = strings.NewReader("WHENEVER SQLERROR CONTINUE\nSET PAGESIZE 0 FEEDBACK OFF\n" + script + "\n")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("sqlplus: %v\n%s", err, out)
		}
		return string(out)
	}
	sqlplus(`DROP USER c##artiomin CASCADE;`)
	out := sqlplus(`CREATE USER c##artiomin IDENTIFIED BY "Artio_Min_2026" CONTAINER = ALL;
GRANT CREATE SESSION, SET CONTAINER, LOGMINING TO c##artiomin CONTAINER = ALL;
GRANT EXECUTE ON SYS.DBMS_LOGMNR TO c##artiomin CONTAINER = ALL;
GRANT SELECT ON SYS.V_$DATABASE TO c##artiomin CONTAINER = ALL;
GRANT SELECT ON SYS.V_$LOG TO c##artiomin CONTAINER = ALL;
GRANT SELECT ON SYS.V_$LOGFILE TO c##artiomin CONTAINER = ALL;
GRANT SELECT ON SYS.V_$ARCHIVED_LOG TO c##artiomin CONTAINER = ALL;
GRANT SELECT ON SYS.V_$TRANSACTION TO c##artiomin CONTAINER = ALL;
GRANT SELECT ON SYS.V_$LOCKED_OBJECT TO c##artiomin CONTAINER = ALL;
GRANT SELECT ON SYS.V_$LOGMNR_CONTENTS TO c##artiomin CONTAINER = ALL;
GRANT SELECT ON SYS.V_$PDBS TO c##artiomin CONTAINER = ALL;
GRANT SELECT ON SYS.V_$THREAD TO c##artiomin CONTAINER = ALL;
ALTER USER c##artiomin SET CONTAINER_DATA = ALL CONTAINER = CURRENT;
ALTER SESSION SET CONTAINER = ` + e.pdb + `;
GRANT SELECT, FLASHBACK ON "` + oraOwner + `"."` + e.table + `" TO c##artiomin;`)
	t.Logf("grants: %s", strings.TrimSpace(out))
	defer sqlplus(`DROP USER c##artiomin CASCADE;`)

	dsn, _, _ := oraEnv(t)
	u, _ := url.Parse(dsn)
	u.User = url.UserPassword("c##artiomin", "Artio_Min_2026")
	e.conns = &contract.Connections{Connections: map[string]contract.Connection{"ora": {URL: u.String(), Driver: "oracle"}}}
	s := e.serve(e.doc(replaceLoad("")), nil)
	e.exec(`UPDATE ` + e.qt() + ` SET amount = amount + 1 WHERE id <= 10`)
	e.exec(`DELETE FROM ` + e.qt() + ` WHERE id > 45`)
	e.waitEqual(60 * time.Second)
	_ = s.stop()
}

// TRUNCATE empties the target; DROP TABLE and a rename stop the stream with
// their own codes after what preceded them is committed.
func TestLiveOracleTruncateDropAndRename(t *testing.T) {
	e := newOraLive(t, "cdc_trunc")
	e.create(30)
	s := e.serve(e.doc(replaceLoad("")), nil)
	e.waitEqual(30 * time.Second)
	e.exec(`TRUNCATE TABLE ` + e.qt())
	e.exec(`INSERT INTO ` + e.qt() + ` VALUES (100, 'after the truncate', 1)`)
	e.waitEqual(60 * time.Second)
	if l, _ := e.lake(); len(l) != 1 {
		t.Fatalf("target holds %d rows after a truncate", len(l))
	}

	e.exec(`INSERT INTO ` + e.qt() + ` VALUES (101, 'last before the rename', 1)`)
	e.exec(`ALTER TABLE ` + e.qt() + ` RENAME TO "` + e.table + `_R"`)
	select {
	case err := <-s.done:
		if cdc.CodeOf(err) != cdc.ErrTableRenamed {
			t.Fatalf("stopped with %v", err)
		}
		t.Logf("stopped: %v", err)
	case <-time.After(60 * time.Second):
		t.Fatal("a rename did not stop the stream")
	}
	if l, _ := e.lake(); l[101] == "" {
		t.Error("a row committed before the rename did not reach the target")
	}
	_, _ = e.db.Exec(`DROP TABLE "` + oraOwner + `"."` + e.table + `_R" PURGE`) // nosemgrep: go.lang.security.audit.database.string-formatted-query.string-formatted-query -- test code

	e2 := newOraLive(t, "cdc_drop2")
	e2.create(10)
	s2 := e2.serve(e2.doc(replaceLoad("")), nil)
	e2.exec(`INSERT INTO ` + e2.qt() + ` VALUES (500, 'streamed', 1)`)
	e2.waitEqual(30 * time.Second)
	e2.exec(`DROP TABLE ` + e2.qt() + ` PURGE`)
	select {
	case err := <-s2.done:
		if cdc.CodeOf(err) != cdc.ErrTableDropped {
			t.Fatalf("stopped with %v", err)
		}
	case <-time.After(60 * time.Second):
		t.Fatal("a dropped table did not stop the stream")
	}
}

// An idle stream still advances the committed offset (the heartbeat), so the
// archived redo behind it can be deleted without stranding the stream; an open
// transaction on the table keeps its floor in the offset, and its rows arrive
// when it commits.
func TestLiveOracleIdleStreamAdvancesItsOffset(t *testing.T) {
	e := newOraLive(t, "cdc_idle")
	e.create(50)
	doc := e.doc(replaceLoad(""))
	doc.Pipeline.Blocks[0].Source.HeartbeatInterval = "2s"
	s := e.serve(doc, nil)
	e.waitEqual(60 * time.Second)
	eventually(t, 30*time.Second, "idle", func() bool { return s.report(t).CaughtUp })

	scn := func() oracle.SCN {
		o, err := oracle.ParseSCN(strings.TrimPrefix(e.committedOffset(t), "oracle:"))
		if err != nil {
			t.Fatal(err)
		}
		return o
	}
	first := scn()
	// Nothing is written to the table; the database's SCN moves on its own.
	eventually(t, 60*time.Second, "the idle offset to advance", func() bool { return scn().Commit > first.Commit })
	second := scn()
	t.Logf("idle offset advanced %d -> %d", first.Commit, second.Commit)

	// A transaction opened now and not committed: the offset may advance, but
	// carries a floor at or below the transaction's start.
	tx, err := e.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`INSERT INTO ` + e.qt() + ` VALUES (9001, 'open', 7)`); err != nil {
		t.Fatal(err)
	}
	var start uint64
	// This session's own transaction, not the database's oldest: Oracle's
	// background jobs hold transactions too.
	if err := tx.QueryRow(`SELECT t.START_SCN FROM V$TRANSACTION t JOIN V$SESSION s ON s.TADDR = t.ADDR WHERE s.SID = SYS_CONTEXT('USERENV', 'SID')`).Scan(&start); err != nil {
		t.Fatal(err)
	}
	eventually(t, 60*time.Second, "the offset to carry the open transaction's floor", func() bool {
		o := scn()
		return o.Commit > second.Commit && o.Floor != 0 && o.Floor < start
	})
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	e.waitEqual(60 * time.Second)
	if err := s.stop(); err != nil {
		t.Fatal(err)
	}
}
