package cdcserve

// Live Databricks (Delta change data feed) change-data-capture tests.
//
// THIS SUITE HAS NEVER RUN. It needs a Databricks workspace and a SQL
// warehouse, and the only ones the project has sit behind the platform demo's
// vault, which the session that wrote the driver could not reach. The tests
// compile (go vet ./... builds them) and skip without the environment below. Treat
// the databricks driver as unverified until this suite has passed once; the
// error-class strings it classifies (DELTA_MISSING_CHANGE_DATA, ...) and the
// shape of DESCRIBE HISTORY / SHOW TBLPROPERTIES output are from the Databricks
// documentation, not from a server.
//
// To run it:
//
//	ARTIO_CDC_DATABRICKS_DSN='databricks://token:<access token>@<workspace host>:443?httpPath=/sql/1.0/warehouses/<warehouse id>' \
//	ARTIO_CDC_DATABRICKS_SCHEMA='<catalog>.<schema>' \
//	    go test ./internal/cdcserve -run LiveDatabricks -v -timeout 60m
//
// ARTIO_CDC_DATABRICKS_DSN is the connection URL the engine's databricks
// connection takes (a personal access token, or an Entra access token for the
// Azure Databricks resource, 2ff814a6-3304-4ab8-85cb-cd0e6f879c1d, as the
// password); ARTIO_CDC_DATABRICKS_SCHEMA is a Unity Catalog catalog.schema the
// principal can CREATE TABLE in. The platform demo's Azure workspace and its
// Entra token flow are in the artio repository's deploy/platform-demo/vault/env.sh
// (DATABRICKS_HOST, and a token minted from the service principal in the azure
// secret); source it, mint the token the way that script does, and build the
// URL above from DATABRICKS_HOST and a warehouse in that workspace.
//
// Each test makes its own Delta table (cdc_dbx_<name>) with the change data
// feed on and drops it. Every statement is a round trip to a warehouse (a few
// hundred milliseconds when running, a minute or more when it has to start), so
// the tables are small and the waits long. pollInterval is 1s, the driver's
// minimum, to keep the waits short.
//
//	ARTIO_CDC_DATABRICKS_VACUUM=1  adds the test that VACUUMs the change files
//	                               away (needs a warehouse that lets the session
//	                               turn the retention check off).

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/runner"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/sources"
)

type dbxLive struct {
	t      *testing.T
	url    string
	prefix string // catalog.schema
	db     *sql.DB
	dir    string
	cats   sources.Catalogs
	conns  *contract.Connections
	name   string
}

func newDBXLive(t *testing.T, name string) *dbxLive {
	t.Helper()
	u := os.Getenv("ARTIO_CDC_DATABRICKS_DSN")
	if u == "" {
		t.Skip("ARTIO_CDC_DATABRICKS_DSN is not set (no Databricks workspace: this suite has never run; see the header)")
	}
	prefix := os.Getenv("ARTIO_CDC_DATABRICKS_SCHEMA")
	if strings.Count(prefix, ".") != 1 {
		t.Skip("ARTIO_CDC_DATABRICKS_SCHEMA is not set to catalog.schema")
	}
	dsn, err := sources.DatabricksDSN(contract.Connection{URL: u})
	if err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("databricks", dsn)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(4)
	dir := t.TempDir()
	_ = os.MkdirAll(filepath.Join(dir, "lake"), 0o755)
	e := &dbxLive{t: t, url: u, prefix: prefix, db: db, dir: dir, name: name,
		cats:  sources.Catalogs{"lake": {Kind: "hadoop", Warehouse: filepath.Join(dir, "lake"), Access: "readwrite"}},
		conns: &contract.Connections{Connections: map[string]contract.Connection{"dbx": {URL: u}}}}
	e.cleanup()
	t.Cleanup(func() { e.cleanup(); db.Close() })
	return e
}

func (e *dbxLive) table() string { return "cdc_dbx_" + e.name }

// full is the three-part name the document uses.
func (e *dbxLive) full() string { return e.prefix + "." + e.table() }

func (e *dbxLive) cleanup() {
	_, _ = e.db.Exec("DROP TABLE IF EXISTS " + e.full()) // nosemgrep: go.lang.security.audit.database.string-formatted-query.string-formatted-query -- test code
}

func (e *dbxLive) exec(q string, args ...any) {
	e.t.Helper()
	if _, err := e.db.Exec(q, args...); err != nil {
		e.t.Fatalf("%s: %v", q, err)
	}
}

// create makes the standard table with the change data feed on and fills it.
func (e *dbxLive) create(rows int) {
	e.exec(fmt.Sprintf(`CREATE TABLE %s (id BIGINT, customer STRING, amount BIGINT) TBLPROPERTIES (delta.enableChangeDataFeed = true)`, e.full()))
	if rows > 0 {
		e.exec(fmt.Sprintf(`INSERT INTO %s SELECT id, concat('cust', id), id * 10 FROM range(1, %d)`, e.full(), rows+1))
	}
}

func (e *dbxLive) doc(load contract.Load) *contract.Document {
	return &contract.Document{Version: "1.9", Pipeline: contract.Pipeline{
		Name: "dbxlive_" + e.name,
		Blocks: []contract.Block{{
			Name:   "src",
			Source: contract.Source{Kind: "cdc", Connection: "dbx", Driver: "databricks", Table: e.full(), PollInterval: "1s"},
			Columns: []contract.Column{
				{Name: "id", Type: "bigint", Keep: true},
				{Name: "customer", Type: "string", Keep: true, Transform: &contract.Transform{Fn: "upper"}},
				{Name: "amount", Type: "bigint", Keep: true},
			}}},
		Targets: []contract.Target{{Block: "src", Format: "iceberg", Catalog: "lake", Table: "cdc." + e.table(), Load: load}},
	}}
}

func (e *dbxLive) serve(doc *contract.Document, tune func(*CDCOptions)) *served {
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
		Batch:   cdc.BatchOptions{MaxRows: 10_000, MaxWait: 500 * time.Millisecond},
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

func (e *dbxLive) src() map[int64]string {
	rows, err := e.db.Query(fmt.Sprintf(`SELECT id, upper(customer), amount FROM %s`, e.full())) // nosemgrep: go.lang.security.audit.database.string-formatted-query.string-formatted-query -- test code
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

func (e *dbxLive) lake() (map[int64]string, error) {
	f, _, err := sources.Read(contract.Source{Kind: "iceberg", Catalog: "lake", Table: "cdc." + e.table()},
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

func (e *dbxLive) waitEqual(timeout time.Duration) {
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
		time.Sleep(2 * time.Second)
	}
}

// writers runs sequential inserts, updates and deletes until stopped; each
// statement is a commit and a round trip, so there is one writer.
func (e *dbxLive) writer(stop <-chan struct{}, wg *sync.WaitGroup) {
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := int64(0); ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			for _, q := range []string{
				fmt.Sprintf(`INSERT INTO %s VALUES (%d, 'new%d', %d)`, e.full(), 1_000_000+i, i, i),
				fmt.Sprintf(`UPDATE %s SET amount = amount + 1, customer = concat('upd', id) WHERE id BETWEEN %d AND %d`, e.full(), 1+i*7%900, 1+i*7%900+20),
				fmt.Sprintf(`DELETE FROM %s WHERE id = %d`, e.full(), 1500+i),
			} {
				if _, err := e.db.Exec(q); err != nil {
					return
				}
			}
		}
	}()
}

// A table is snapshotted while it is written to; the target equals the source
// exactly afterwards.
func TestLiveDatabricksSnapshotThenStreamHasNoGapAndNoDuplicate(t *testing.T) {
	e := newDBXLive(t, "snap")
	e.create(2000)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	e.writer(stop, &wg)
	time.Sleep(2 * time.Second)
	s := e.serve(e.doc(replaceLoad("merge-on-read")), nil)
	time.Sleep(15 * time.Second)
	close(stop)
	wg.Wait()
	e.exec(fmt.Sprintf(`INSERT INTO %s VALUES (2000000, 'last', 1)`, e.full()))
	e.waitEqual(10 * time.Minute)
	eventually(t, 5*time.Minute, "caught up", func() bool { r := s.report(t); return r.CaughtUp && r.State == "streaming" })
	r := s.report(t)
	t.Logf("snapshot rows %d, %d changes in %d batches, p50 %dms p99 %dms, lag %d %s", r.SnapshotRows, r.Changes, r.Batches, r.LatencyP50Ms, r.LatencyP99Ms, r.Lag, r.LagUnit)
	if r.SnapshotRows < 2000 {
		t.Errorf("snapshot rows = %d", r.SnapshotRows)
	}
	if r.LagUnit != "versions" {
		t.Errorf("lag unit = %q", r.LagUnit)
	}
	if err := s.stop(); err != nil {
		t.Fatal(err)
	}
}

// One Delta commit lands in one batch and one table commit, whether it is a
// bulk insert or a MERGE that updates, deletes and inserts.
func TestLiveDatabricksACommitLandsInOneBatch(t *testing.T) {
	e := newDBXLive(t, "tx")
	e.create(100)
	s := e.serve(e.doc(replaceLoad("")), func(o *CDCOptions) { o.Batch = cdc.BatchOptions{MaxRows: 1, MaxWait: 50 * time.Millisecond} })
	e.waitEqual(5 * time.Minute)
	time.Sleep(5 * time.Second)
	before := s.report(t)
	e.exec(fmt.Sprintf(`INSERT INTO %s SELECT id, 'tx', 1 FROM range(1000, 2000)`, e.full()))
	e.waitEqual(5 * time.Minute)
	mid := s.report(t)
	if mid.Batches-before.Batches != 1 || mid.Transactions-before.Transactions != 1 || mid.Changes-before.Changes != 1000 {
		t.Errorf("bulk insert: batches %d, transactions %d, changes %d; want 1, 1, 1000",
			mid.Batches-before.Batches, mid.Transactions-before.Transactions, mid.Changes-before.Changes)
	}
	e.exec(fmt.Sprintf(`MERGE INTO %s AS t USING (VALUES (1, 'merged', 111, 'u'), (2, 'x', 0, 'd'), (5001, 'fresh', 5, 'i')) AS s(id, customer, amount, op)
		ON t.id = s.id
		WHEN MATCHED AND s.op = 'u' THEN UPDATE SET customer = s.customer, amount = s.amount
		WHEN MATCHED AND s.op = 'd' THEN DELETE
		WHEN NOT MATCHED THEN INSERT (id, customer, amount) VALUES (s.id, s.customer, s.amount)`, e.full()))
	e.waitEqual(5 * time.Minute)
	after := s.report(t)
	if after.Batches-mid.Batches != 1 || after.Transactions-mid.Transactions != 1 || after.Changes-mid.Changes != 3 {
		t.Errorf("merge: batches %d, transactions %d, changes %d; want 1, 1, 3",
			after.Batches-mid.Batches, after.Transactions-mid.Transactions, after.Changes-mid.Changes)
	}
}

// Updates that move a row to another key, one at a time and several at once,
// and deletes: the pairing of pre and post images against what Delta really
// writes.
func TestLiveDatabricksKeyChangesAndDeletes(t *testing.T) {
	e := newDBXLive(t, "keys")
	e.create(50)
	s := e.serve(e.doc(replaceLoad("")), nil)
	e.waitEqual(5 * time.Minute)
	e.exec(fmt.Sprintf(`UPDATE %s SET id = 900001 WHERE id = 10`, e.full()))                                     // one row, new key
	e.exec(fmt.Sprintf(`UPDATE %s SET id = id + 800000 WHERE id BETWEEN 1 AND 3`, e.full()))                     // several at once
	e.exec(fmt.Sprintf(`UPDATE %s SET id = CASE id WHEN 20 THEN 21 ELSE 20 END WHERE id IN (20, 21)`, e.full())) // a swap
	e.exec(fmt.Sprintf(`DELETE FROM %s WHERE id BETWEEN 30 AND 35`, e.full()))
	e.exec(fmt.Sprintf(`INSERT INTO %s VALUES (30, 'again', 1)`, e.full())) // deleted, then inserted again
	e.waitEqual(5 * time.Minute)
	if err := s.stop(); err != nil {
		t.Fatal(err)
	}
}

// A column added mid-stream flows; a dropped one stops the stream with a typed
// error.
func TestLiveDatabricksSchemaChanges(t *testing.T) {
	e := newDBXLive(t, "ddl")
	e.create(50)
	s := e.serve(e.doc(replaceLoad("")), nil)
	e.waitEqual(5 * time.Minute)
	e.exec(fmt.Sprintf(`ALTER TABLE %s ADD COLUMNS (note STRING)`, e.full()))
	e.exec(fmt.Sprintf(`INSERT INTO %s VALUES (1000, 'new', 7, 'hi')`, e.full()))
	e.waitEqual(5 * time.Minute)
	f, _, err := sources.Read(contract.Source{Kind: "iceberg", Catalog: "lake", Table: "cdc." + e.table()},
		[]contract.Column{{Name: "id", Type: "bigint"}, {Name: "note", Type: "string"}}, nil, e.cats)
	if err != nil {
		t.Fatalf("the target has no note column: %v", err)
	}
	found := false
	for r := 0; r < f.NumRows(); r++ {
		if f.At(r, f.Index("id")).I == 1000 && f.At(r, f.Index("note")).S == "hi" {
			found = true
		}
	}
	if !found {
		t.Error("the new column's value did not reach the target")
	}

	// Dropping a column needs column mapping; the stream stops rather than write
	// nulls into a column the document says it carries.
	e.exec(fmt.Sprintf(`ALTER TABLE %s SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name', 'delta.minReaderVersion' = '2', 'delta.minWriterVersion' = '5')`, e.full()))
	e.exec(fmt.Sprintf(`ALTER TABLE %s DROP COLUMN customer`, e.full()))
	e.exec(fmt.Sprintf(`INSERT INTO %s (id, amount) VALUES (1001, 8)`, e.full()))
	select {
	case err := <-s.done:
		if c := cdc.CodeOf(err); c != cdc.ErrColumnDropped && c != cdc.ErrDDLUnsupported {
			t.Fatalf("stopped with %v, want a typed column error", err)
		}
		t.Logf("stopped: %v", err)
	case <-time.After(5 * time.Minute):
		t.Fatal("a dropped column did not stop the stream")
	}
}

// Startup refusals, each with its fix, before anything is copied.
func TestLiveDatabricksStartupRefusals(t *testing.T) {
	e := newDBXLive(t, "refuse")
	e.create(5)
	e.exec(fmt.Sprintf(`ALTER TABLE %s SET TBLPROPERTIES (delta.enableChangeDataFeed = false)`, e.full()))
	doc := e.doc(replaceLoad(""))
	if err := doc.Validate(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	err := Serve(ctx, doc, CDCOptions{Options: runner.Options{Connections: e.conns, Catalogs: e.cats}})
	if cdc.CodeOf(err) != cdc.ErrCDFDisabled || !strings.Contains(err.Error(), "ALTER TABLE") {
		t.Fatalf("feed off: %v", err)
	}

	// no warehouse in the connection
	noWH := *e.conns
	noWH.Connections = map[string]contract.Connection{"dbx": {URL: strings.SplitN(e.url, "?", 2)[0]}}
	err = Serve(ctx, doc, CDCOptions{Options: runner.Options{Connections: &noWH, Catalogs: e.cats}})
	if cdc.CodeOf(err) != cdc.ErrNoWarehouse {
		t.Fatalf("no warehouse: %v", err)
	}

	// a two-part name is refused by the document, before any connection
	two := e.doc(replaceLoad(""))
	two.Pipeline.Blocks[0].Source.Table = e.prefix[strings.Index(e.prefix, ".")+1:] + "." + e.table()
	if err := two.Validate(); err == nil {
		t.Fatal("a two-part name was accepted")
	}
}

// The table is dropped and made again while the stream is stopped: the committed
// offset is ahead of the new table's versions and is refused, not skipped.
func TestLiveDatabricksARecreatedTableIsRefused(t *testing.T) {
	e := newDBXLive(t, "gone")
	e.create(20)
	s := e.serve(e.doc(replaceLoad("")), nil)
	e.waitEqual(5 * time.Minute)
	for i := 0; i < 5; i++ {
		e.exec(fmt.Sprintf(`UPDATE %s SET amount = amount + 1`, e.full()))
	}
	e.waitEqual(5 * time.Minute)
	if err := s.stop(); err != nil {
		t.Fatal(err)
	}
	e.exec("DROP TABLE " + e.full())
	e.create(3)
	doc := e.doc(replaceLoad(""))
	if err := doc.Validate(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	err := Serve(ctx, doc, CDCOptions{Options: runner.Options{Connections: e.conns, Catalogs: e.cats}})
	if cdc.CodeOf(err) != cdc.ErrPositionUnavailable {
		t.Fatalf("%v", err)
	}
	t.Logf("refused: %v", err)
}

// The change files are VACUUMed away while the stream is stopped. Needs a
// warehouse that lets the session turn off the retention check, so it runs only
// with ARTIO_CDC_DATABRICKS_VACUUM=1.
func TestLiveDatabricksVacuumedChangesAreRefused(t *testing.T) {
	if os.Getenv("ARTIO_CDC_DATABRICKS_VACUUM") == "" {
		t.Skip("ARTIO_CDC_DATABRICKS_VACUUM is not set")
	}
	e := newDBXLive(t, "vac")
	e.db.SetMaxOpenConns(1) // one session, so the SET reaches the VACUUM
	e.create(20)
	s := e.serve(e.doc(replaceLoad("")), nil)
	e.waitEqual(5 * time.Minute)
	if err := s.stop(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		e.exec(fmt.Sprintf(`UPDATE %s SET amount = amount + 1`, e.full()))
	}
	e.exec(`SET spark.databricks.delta.retentionDurationCheck.enabled = false`)
	e.exec(fmt.Sprintf(`VACUUM %s RETAIN 0 HOURS`, e.full()))
	doc := e.doc(replaceLoad(""))
	if err := doc.Validate(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	err := Serve(ctx, doc, CDCOptions{Options: runner.Options{Connections: e.conns, Catalogs: e.cats}})
	if cdc.CodeOf(err) != cdc.ErrPositionUnavailable || !strings.Contains(err.Error(), "VACUUM") {
		t.Fatalf("%v", err)
	}
}

// kill -9 of the serve subprocess mid-stream with writes continuing.
func TestLiveDatabricksKill9ResumesFromTheCommittedOffset(t *testing.T) {
	e := newDBXLive(t, "kill")
	e.create(2000)
	bin := buildBinary(t, e.dir)
	doc := e.doc(replaceLoad(""))
	if err := doc.Validate(); err != nil {
		t.Fatal(err)
	}
	f := e.writeFiles(t, doc)
	start := func() (*exec.Cmd, *bytes) {
		cmd := exec.Command(bin, "serve", f.doc, "--connections-file", f.conns, "--catalogs-file", f.cats, "--progress-addr", f.addr, "--batch-interval", "500ms") // nosemgrep: go.lang.security.audit.dangerous-exec-command.dangerous-exec-command -- test code
		out := &bytes{}
		cmd.Stderr = out
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		return cmd, out
	}
	metrics := func() (BlockReport, bool) {
		r, err := fetchReport(f.addr)
		if err != nil || len(r.Blocks) == 0 {
			return BlockReport{}, false
		}
		return r.Blocks[0], true
	}
	cmd, _ := start()
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	eventually(t, 10*time.Minute, "streaming", func() bool { r, ok := metrics(); return ok && r.State == "streaming" })
	stop := make(chan struct{})
	var wg sync.WaitGroup
	e.writer(stop, &wg)
	eventually(t, 5*time.Minute, "some batches", func() bool { r, _ := metrics(); return r.Batches >= 3 })
	_ = cmd.Process.Signal(os_SIGKILL)
	_, _ = cmd.Process.Wait()
	time.Sleep(3 * time.Second)
	cmd, logs := start()
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	eventually(t, 10*time.Minute, "restarted", func() bool { r, ok := metrics(); return ok && r.State == "streaming" })
	time.Sleep(5 * time.Second)
	close(stop)
	wg.Wait()
	e.waitEqual(10 * time.Minute)
	if !strings.Contains(logs.String(), "resuming from the table's committed offset") {
		t.Errorf("the restart did not resume from the table's offset:\n%s", logs.String())
	}
	_ = cmd.Process.Signal(os_SIGTERM)
	_, _ = cmd.Process.Wait()
}

func fetchReport(addr string) (Report, error) {
	var r Report
	resp, err := http.Get("http://" + addr + "/metrics")
	if err != nil {
		return r, err
	}
	defer resp.Body.Close()
	return r, json.NewDecoder(resp.Body).Decode(&r)
}

func (e *dbxLive) writeFiles(t *testing.T, doc *contract.Document) files {
	t.Helper()
	l, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := l.Addr().String()
	l.Close()
	f := files{doc: filepath.Join(e.dir, "doc.json"), conns: filepath.Join(e.dir, "connections.json"), cats: filepath.Join(e.dir, "catalogs.json"), addr: addr}
	raw, _ := json.Marshal(doc)
	_ = os.WriteFile(f.doc, raw, 0o644)
	raw, _ = json.Marshal(map[string]any{"connections": map[string]any{"dbx": map[string]any{"url": e.url}}})
	_ = os.WriteFile(f.conns, raw, 0o644)
	raw, _ = json.Marshal(e.cats)
	_ = os.WriteFile(f.cats, raw, 0o644)
	return f
}

// Snapshot and stream agree on every type: one row read by the snapshot and
// the same values written after it, read from the change feed, are the same
// row in the target.
func TestLiveDatabricksSnapshotAndStreamAgreeOnEveryType(t *testing.T) {
	e := newDBXLive(t, "types")
	e.exec(fmt.Sprintf(`CREATE TABLE %s (id BIGINT, i INT, si SMALLINT, ti TINYINT, f FLOAT, d DOUBLE, dec DECIMAL(10,2), big DECIMAL(25,3),
		ts TIMESTAMP, ntz TIMESTAMP_NTZ, dt DATE, flag BOOLEAN, s STRING, bin BINARY, arr ARRAY<INT>, mp MAP<STRING,INT>, st STRUCT<a: INT, b: STRING>)
		TBLPROPERTIES (delta.enableChangeDataFeed = true)`, e.full()))
	insert := func(id int) {
		e.exec(fmt.Sprintf(`INSERT INTO %s VALUES (%d, 2147483647, 32767, 127, CAST(1.5 AS FLOAT), 3.141592653589793, 12345678.90,
			12345678901234567890.123, TIMESTAMP '2026-11-03 12:30:05.123456', TIMESTAMP_NTZ '2026-11-03 12:30:05.123456', DATE '2026-11-03', true,
			'héllo "quoted"', X'DEADBEEF', ARRAY(1, 2, 3), MAP('k', 1), NAMED_STRUCT('a', 7, 'b', 'x'))`, e.full(), id))
	}
	insert(1)
	cols := []contract.Column{
		{Name: "id", Type: "bigint", Keep: true}, {Name: "i", Type: "int", Keep: true}, {Name: "si", Type: "int", Keep: true}, {Name: "ti", Type: "int", Keep: true},
		{Name: "d", Type: "double", Keep: true}, {Name: "dec", Type: "decimal(10,2)", Keep: true}, {Name: "big", Type: "string", Keep: true},
		{Name: "ts", Type: "timestamp", Keep: true}, {Name: "ntz", Type: "timestamp", Keep: true}, {Name: "dt", Type: "date", Keep: true},
		{Name: "flag", Type: "boolean", Keep: true}, {Name: "s", Type: "string", Keep: true}, {Name: "bin", Type: "string", Keep: true},
		{Name: "arr", Type: "string", Keep: true}, {Name: "mp", Type: "string", Keep: true}, {Name: "st", Type: "string", Keep: true},
	}
	doc := e.doc(replaceLoad(""))
	doc.Pipeline.Blocks[0].Columns = cols
	s := e.serve(doc, nil)
	eventually(t, 10*time.Minute, "streaming", func() bool { r := s.report(t); return r.State == "streaming" })
	insert(2)
	var rows map[int64][]string
	eventually(t, 10*time.Minute, "both rows in the target", func() bool {
		f, _, err := sources.Read(contract.Source{Kind: "iceberg", Catalog: "lake", Table: "cdc." + e.table()}, cols, nil, e.cats)
		if err != nil || f.NumRows() != 2 {
			return false
		}
		rows = map[int64][]string{}
		for r := 0; r < f.NumRows(); r++ {
			var cells []string
			for c := 0; c < len(cols); c++ {
				cells = append(cells, fmt.Sprintf("%+v", valueText(f.At(r, c))))
			}
			rows[f.At(r, 0).I] = cells
		}
		return true
	})
	for c := 1; c < len(cols); c++ {
		if rows[1][c] != rows[2][c] {
			t.Errorf("column %s: the snapshot read %s and the stream read %s", cols[c].Name, rows[1][c], rows[2][c])
		}
	}
	t.Logf("snapshot row: %v", rows[1])
}

func valueText(v frame.Value) string {
	if v.Null {
		return "<null>"
	}
	return fmt.Sprintf("%v|%d|%v|%q|%v|%v", v.Kind, v.I, v.F, v.S, v.B, v.T.UTC().Format(time.RFC3339Nano))
}
