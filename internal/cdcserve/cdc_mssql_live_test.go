package cdcserve

// Live SQL Server change-data-capture tests. They skip unless
// ARTIO_CDC_MSSQL_URL names a database on a SQL Server with the Agent running:
//
//	docker run -d -p 51433:1433 -e ACCEPT_EULA=Y -e 'MSSQL_SA_PASSWORD=Artio_Cdc#2026' \
//	    -e MSSQL_AGENT_ENABLED=true mcr.microsoft.com/mssql/server:2022-latest
//	ARTIO_CDC_MSSQL_URL='sqlserver://sa:Artio_Cdc%232026@127.0.0.1:51433?database=cdcdb&encrypt=disable' \
//	    go test ./internal/cdcserve -run LiveMSSQL -v
//
// The database must exist (CREATE DATABASE cdcdb); the tests enable CDC and
// snapshot isolation on it. Each test makes its own table and capture
// instance and drops them. ARTIO_CDC_MSSQL_BENCH=1 adds the throughput run.
// The Iceberg catalog is written under t.TempDir().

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

	_ "github.com/microsoft/go-mssqldb"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/sources"
)

type msLive struct {
	t     *testing.T
	url   string
	db    *sql.DB
	dir   string
	cats  sources.Catalogs
	conns *contract.Connections
	table string
}

func newMSLive(t *testing.T, table string) *msLive {
	t.Helper()
	u := os.Getenv("ARTIO_CDC_MSSQL_URL")
	if u == "" {
		t.Skip("ARTIO_CDC_MSSQL_URL is not set")
	}
	db, err := sql.Open("sqlserver", u)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(8)
	dir := t.TempDir()
	_ = os.MkdirAll(filepath.Join(dir, "lake"), 0o755)
	e := &msLive{t: t, url: u, db: db, dir: dir, table: table,
		cats:  sources.Catalogs{"lake": {Kind: "hadoop", Warehouse: filepath.Join(dir, "lake"), Access: "readwrite"}},
		conns: &contract.Connections{Connections: map[string]contract.Connection{"ms": {URL: u, Driver: "sqlserver"}}}}
	e.exec(`IF (SELECT is_cdc_enabled FROM sys.databases WHERE name = DB_NAME()) = 0 EXEC sys.sp_cdc_enable_db`)
	e.exec(`DECLARE @s nvarchar(400) = N'ALTER DATABASE ' + QUOTENAME(DB_NAME()) + N' SET ALLOW_SNAPSHOT_ISOLATION ON'; EXEC (@s)`)
	e.cleanup()
	t.Cleanup(func() { e.cleanup(); db.Close() })
	return e
}

func (e *msLive) cleanup() {
	rows, err := e.db.Query(`SELECT capture_instance FROM cdc.change_tables WHERE source_object_id = OBJECT_ID(N'dbo.' + @p1)`, e.table)
	if err == nil {
		var names []string
		for rows.Next() {
			var n string
			_ = rows.Scan(&n)
			names = append(names, n)
		}
		rows.Close()
		for _, n := range names {
			_, _ = e.db.Exec(`EXEC sys.sp_cdc_disable_table @source_schema = N'dbo', @source_name = @p1, @capture_instance = @p2`, e.table, n)
		}
	}
	_, _ = e.db.Exec(fmt.Sprintf(`DROP TABLE IF EXISTS dbo.%s`, e.table)) // nosemgrep: go.lang.security.audit.database.string-formatted-query.string-formatted-query -- test code
}

func (e *msLive) exec(q string, args ...any) {
	e.t.Helper()
	if _, err := e.db.Exec(q, args...); err != nil {
		e.t.Fatalf("%s: %v", q, err)
	}
}

// create makes the standard table, fills it with rows and enables CDC on it.
func (e *msLive) create(rows int) {
	e.exec(fmt.Sprintf(`CREATE TABLE dbo.%s (id bigint PRIMARY KEY, customer nvarchar(50), amount bigint)`, e.table))
	if rows > 0 {
		e.exec(fmt.Sprintf(`INSERT dbo.%s SELECT TOP (%d) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), N'cust' + CAST(ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS nvarchar(20)),
			ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) * 10 FROM sys.all_objects a CROSS JOIN sys.all_objects b CROSS JOIN sys.all_objects c`, e.table, rows))
	}
	e.enableCDC("")
}

func (e *msLive) enableCDC(instance string) {
	q := `EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = @p1, @role_name = NULL, @supports_net_changes = 0`
	if instance != "" {
		q += `, @capture_instance = @p2`
		e.exec(q, e.table, instance)
		return
	}
	e.exec(q, e.table)
}

func (e *msLive) doc(load contract.Load) *contract.Document {
	return &contract.Document{Version: "1.9", Pipeline: contract.Pipeline{
		Name: "mslive_" + e.table,
		Blocks: []contract.Block{{
			Name:   "src",
			Source: contract.Source{Kind: "cdc", Connection: "ms", Driver: "sqlserver", Table: "dbo." + e.table, PollInterval: "100ms"},
			Columns: []contract.Column{
				{Name: "id", Type: "bigint", Keep: true},
				{Name: "customer", Type: "string", Keep: true, Transform: &contract.Transform{Fn: "upper"}},
				{Name: "amount", Type: "bigint", Keep: true},
			}}},
		Targets: []contract.Target{{Block: "src", Format: "iceberg", Catalog: "lake", Table: "cdc." + e.table, Load: load}},
	}}
}

func (e *msLive) serve(doc *contract.Document, tune func(*CDCOptions)) *served {
	e.t.Helper()
	if err := doc.Validate(); err != nil { // applies the sqlserver normalisation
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
	case <-time.After(5 * time.Minute):
		e.t.Fatal("serve not ready")
	}
	e.t.Cleanup(cancel)
	return s
}

func (e *msLive) src() map[int64]string {
	rows, err := e.db.Query(fmt.Sprintf(`SELECT id, UPPER(customer), amount FROM dbo.%s`, e.table)) // nosemgrep: go.lang.security.audit.database.string-formatted-query.string-formatted-query -- test code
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

func (e *msLive) lake() (map[int64]string, error) {
	f, _, err := sources.Read(contract.Source{Kind: "iceberg", Catalog: "lake", Table: "cdc." + e.table},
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

func (e *msLive) waitEqual(timeout time.Duration) {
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
func (e *msLive) writers(n int, stop <-chan struct{}, wg *sync.WaitGroup) {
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
					fmt.Sprintf(`INSERT dbo.%s VALUES (%d, N'new%d', %d)`, e.table, 1_000_000+k, k, k),
					fmt.Sprintf(`UPDATE dbo.%s SET amount = amount + 1, customer = N'upd' + CAST(id AS nvarchar(20)) WHERE id BETWEEN %d AND %d`, e.table, lo, lo+20),
					fmt.Sprintf(`DELETE dbo.%s WHERE id = %d`, e.table, 100_000+k),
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
func TestLiveMSSQLSnapshotThenStreamHasNoGapAndNoDuplicate(t *testing.T) {
	e := newMSLive(t, "cdc_snap")
	e.create(200_000)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	e.writers(2, stop, &wg)
	time.Sleep(300 * time.Millisecond)
	s := e.serve(e.doc(replaceLoad("merge-on-read")), nil)
	time.Sleep(3 * time.Second)
	close(stop)
	wg.Wait()
	e.exec(fmt.Sprintf(`INSERT dbo.%s VALUES (2000000, N'last', 1)`, e.table))
	e.waitEqual(3 * time.Minute)
	eventually(t, 60*time.Second, "caught up", func() bool { r := s.report(t); return r.CaughtUp && r.State == "streaming" })
	r := s.report(t)
	t.Logf("snapshot rows %d, %d changes in %d batches, p50 %dms p99 %dms", r.SnapshotRows, r.Changes, r.Batches, r.LatencyP50Ms, r.LatencyP99Ms)
	if r.SnapshotRows < 200_000 {
		t.Errorf("snapshot rows = %d", r.SnapshotRows)
	}
	if err := s.stop(); err != nil {
		t.Fatal(err)
	}
}

// A multi-statement transaction lands in one batch and one commit.
func TestLiveMSSQLATransactionLandsInOneBatch(t *testing.T) {
	e := newMSLive(t, "cdc_tx")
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
		if _, err := tx.Exec(fmt.Sprintf(`INSERT dbo.%s SELECT TOP (200) %d + ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), N'tx', 1 FROM sys.all_objects`, e.table, 1000+i*200)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := tx.Exec(fmt.Sprintf(`UPDATE dbo.%s SET amount = 2 WHERE id >= 1000`, e.table)); err != nil {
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

// A new column is CDC_CAPTURE_STALE; a second capture instance lets the stream
// switch over; a type change is CDC_TYPE_CHANGED.
func TestLiveMSSQLSchemaChanges(t *testing.T) {
	e := newMSLive(t, "cdc_ddl")
	e.create(50)
	s := e.serve(e.doc(replaceLoad("")), nil)
	e.waitEqual(60 * time.Second)
	e.exec(fmt.Sprintf(`ALTER TABLE dbo.%s ADD note nvarchar(50) NULL`, e.table))
	e.exec(fmt.Sprintf(`INSERT dbo.%s (id, customer, amount) VALUES (1000, N'new', 7)`, e.table))
	select {
	case err := <-s.done:
		if cdc.CodeOf(err) != cdc.ErrCaptureStale {
			t.Fatalf("stopped with %v, want the typed code", err)
		}
		t.Logf("stopped: %v", err)
	case <-time.After(3 * time.Minute):
		t.Fatal("an added column did not stop the stream")
	}
	// Restarting before the second instance exists refuses again; after it, the
	// stream resumes through both instances.
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	doc := e.doc(replaceLoad(""))
	_ = doc.Validate()
	if err := Serve(ctx, doc, CDCOptions{Options: runner.Options{Connections: e.conns, Catalogs: e.cats}}); cdc.CodeOf(err) != cdc.ErrCaptureStale {
		t.Fatalf("restart without the new instance: %v", err)
	}
	e.enableCDC(fmt.Sprintf("dbo_%s_v2", e.table))
	e.exec(fmt.Sprintf(`INSERT dbo.%s (id, customer, amount, note) VALUES (1001, N'after', 8, N'hi')`, e.table))
	s = e.serve(e.doc(replaceLoad("")), nil)
	e.waitEqual(60 * time.Second)
	_ = s.stop()

	// A type change is refused: the catalog check at startup sees it before
	// the stream is ready, so Serve returns the code without becoming ready.
	e.exec(fmt.Sprintf(`ALTER TABLE dbo.%s ALTER COLUMN amount nvarchar(30)`, e.table))
	doc = e.doc(replaceLoad(""))
	_ = doc.Validate()
	ctx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel2()
	err := Serve(ctx2, doc, CDCOptions{Options: runner.Options{Connections: e.conns, Catalogs: e.cats}})
	if cdc.CodeOf(err) != cdc.ErrTypeChanged {
		t.Fatalf("a type change: %v, want the typed code", err)
	}
	t.Logf("refused: %v", err)
}

// kill -9 of the serve subprocess mid-stream with writes continuing.
func TestLiveMSSQLKill9ResumesFromTheCommittedOffset(t *testing.T) {
	e := newMSLive(t, "cdc_kill")
	e.create(20_000)
	bin := buildBinary(t, e.dir)
	doc := e.doc(replaceLoad(""))
	if err := doc.Validate(); err != nil {
		t.Fatal(err)
	}
	f := e.writeFiles(t, doc)
	start := func() (*exec.Cmd, *bytes) {
		cmd := exec.Command(bin, "serve", f.doc, "--connections-file", f.conns, "--catalogs-file", f.cats, "--progress-addr", f.addr, "--batch-interval", "100ms") // nosemgrep: go.lang.security.audit.dangerous-exec-command.dangerous-exec-command -- test code
		out := &bytes{}
		cmd.Stderr = out
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		return cmd, out
	}
	metrics := func() (BlockReport, bool) {
		resp, err := http.Get("http://" + f.addr + "/metrics")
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
	cmd, _ := start()
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	eventually(t, 5*time.Minute, "streaming", func() bool { r, ok := metrics(); return ok && r.State == "streaming" })
	stop := make(chan struct{})
	var wg sync.WaitGroup
	e.writers(1, stop, &wg)
	eventually(t, 2*time.Minute, "some batches", func() bool { r, _ := metrics(); return r.Batches >= 5 })
	_ = cmd.Process.Signal(os_SIGKILL)
	_, _ = cmd.Process.Wait()
	time.Sleep(2 * time.Second)
	cmd, logs := start()
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	eventually(t, 3*time.Minute, "restarted", func() bool { r, ok := metrics(); return ok && r.State == "streaming" })
	time.Sleep(2 * time.Second)
	close(stop)
	wg.Wait()
	e.waitEqual(3 * time.Minute)
	if !strings.Contains(logs.String(), "resuming from the table's committed offset") {
		t.Errorf("the restart did not resume from the table's offset:\n%s", logs.String())
	}
	_ = cmd.Process.Signal(os_SIGTERM)
	_, _ = cmd.Process.Wait()
}

func (e *msLive) writeFiles(t *testing.T, doc *contract.Document) files {
	t.Helper()
	l, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := l.Addr().String()
	l.Close()
	f := files{doc: filepath.Join(e.dir, "doc.json"), conns: filepath.Join(e.dir, "connections.json"), cats: filepath.Join(e.dir, "catalogs.json"), addr: addr}
	raw, _ := json.Marshal(doc)
	_ = os.WriteFile(f.doc, raw, 0o644)
	raw, _ = json.Marshal(map[string]any{"connections": map[string]any{"ms": map[string]any{"url": e.url, "driver": "sqlserver"}}})
	_ = os.WriteFile(f.conns, raw, 0o644)
	raw, _ = json.Marshal(e.cats)
	_ = os.WriteFile(f.cats, raw, 0o644)
	return f
}

// An offset the cleanup job has deleted is refused, not skipped.
func TestLiveMSSQLRetentionExpiredOffsetIsRefused(t *testing.T) {
	e := newMSLive(t, "cdc_ret")
	e.create(100)
	s := e.serve(e.doc(replaceLoad("")), nil)
	e.waitEqual(60 * time.Second)
	e.exec(fmt.Sprintf(`UPDATE dbo.%s SET amount = amount + 1`, e.table))
	e.waitEqual(60 * time.Second)
	if err := s.stop(); err != nil {
		t.Fatal(err)
	}
	// Writes the stopped stream will never see, then a cleanup past them. The
	// cleanup is run by hand with an explicit low-water mark: the cleanup job
	// that @retention governs runs once a day, and sp_cdc_cleanup_change_table
	// with @low_water_mark = NULL keeps the instance's current low-water mark
	// (it deletes nothing new), as SQL Server documents it.
	var before []byte
	if err := e.db.QueryRow(`SELECT sys.fn_cdc_get_max_lsn()`).Scan(&before); err != nil {
		t.Fatal(err)
	}
	e.exec(fmt.Sprintf(`UPDATE dbo.%s SET amount = amount + 1`, e.table))
	var mark []byte
	eventually(t, 60*time.Second, "the capture job to pass the update", func() bool {
		_ = e.db.QueryRow(`SELECT sys.fn_cdc_get_max_lsn()`).Scan(&mark)
		return string(mark) > string(before)
	})
	e.exec(`EXEC sys.sp_cdc_cleanup_change_table @capture_instance = @p1, @low_water_mark = @p2, @threshold = 5000`, "dbo_"+e.table, mark)
	doc := e.doc(replaceLoad(""))
	_ = doc.Validate()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	err := Serve(ctx, doc, CDCOptions{Options: runner.Options{Connections: e.conns, Catalogs: e.cats}})
	if cdc.CodeOf(err) != cdc.ErrPositionUnavailable {
		t.Fatalf("%v", err)
	}
	t.Logf("refused: %v", err)
}

// A historized target keeps closed and open versions. Each step waits for its
// change to be counted, so every version lands in a batch of its own whatever
// the capture job's polling interval.
func TestLiveMSSQLHistorizedKeepsClosedAndOpenVersions(t *testing.T) {
	e := newMSLive(t, "cdc_hist")
	e.exec(fmt.Sprintf(`CREATE TABLE dbo.%s (id bigint PRIMARY KEY, customer nvarchar(50), amount bigint)`, e.table))
	e.exec(fmt.Sprintf(`INSERT dbo.%s VALUES (1, N'ann', 10), (2, N'bob', 20), (3, N'cy', 30)`, e.table))
	e.enableCDC("")
	doc := e.doc(contract.Load{Mode: "scd2", Keys: []string{"id"}, TrackedColumns: []string{"customer", "amount"},
		EffectiveFrom: "_cdc_ts", DeletedFlag: "is_deleted",
		Deletes: &contract.Deletes{DetectedBy: "operation", OperationColumn: "_cdc_op", Codes: []string{"D"}}})
	s := e.serve(doc, nil)
	step := func(q string) {
		before := s.report(t).Changes
		e.exec(fmt.Sprintf(q, e.table))
		eventually(t, 60*time.Second, "the change", func() bool { return s.report(t).Changes > before })
	}
	step(`UPDATE dbo.%s SET amount = 11 WHERE id = 1`)
	step(`UPDATE dbo.%s SET customer = N'robert' WHERE id = 2`)
	step(`DELETE dbo.%s WHERE id = 3`)
	step(`UPDATE dbo.%s SET amount = 12 WHERE id = 1`)
	var got []string
	eventually(t, 60*time.Second, "six versions", func() bool {
		f, _, err := sources.Read(contract.Source{Kind: "iceberg", Catalog: "lake", Table: "cdc." + e.table},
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
	have := map[string]bool{}
	for _, g := range got {
		have[g] = true
	}
	for _, w := range []string{
		"1/ANN/10/current=false/closed/deleted=false", "1/ANN/11/current=false/closed/deleted=false", "1/ANN/12/current=true/open/deleted=false",
		"2/BOB/20/current=false/closed/deleted=false", "2/ROBERT/20/current=true/open/deleted=false",
		"3/CY/30/current=false/closed/deleted=true",
	} {
		if !have[w] {
			t.Errorf("missing version %s\nhave %v", w, got)
		}
	}
	_ = s.stop()
}

// cdc status reads the committed LSN and its unit from the target, and a
// restart resumes from it with only what was written while it was stopped.
func TestLiveMSSQLStatusAndResume(t *testing.T) {
	e := newMSLive(t, "cdc_stat")
	e.create(30)
	s := e.serve(e.doc(replaceLoad("")), nil)
	e.exec(fmt.Sprintf(`UPDATE dbo.%s SET amount = amount + 1`, e.table))
	e.waitEqual(60 * time.Second)
	eventually(t, 30*time.Second, "caught up", func() bool { return s.report(t).CaughtUp })
	if err := s.stop(); err != nil {
		t.Fatal(err)
	}
	st, err := CDCStatus(context.Background(), e.doc(replaceLoad("")), runner.Options{Catalogs: e.cats})
	if err != nil || len(st) != 1 {
		t.Fatalf("status: %v %v", st, err)
	}
	if !strings.HasPrefix(st[0].Offset, "sqlserver:0x") || st[0].LagUnit != "lsn" || st[0].Driver != "sqlserver" {
		t.Errorf("status = %+v", st[0])
	}
	t.Logf("status: offset %s, unit %s, rows %s", st[0].Offset, st[0].LagUnit, st[0].Rows)

	e.exec(fmt.Sprintf(`DELETE dbo.%s WHERE id <= 5`, e.table))
	e.exec(fmt.Sprintf(`INSERT dbo.%s VALUES (100, N'while stopped', 1)`, e.table))
	s = e.serve(e.doc(replaceLoad("")), nil)
	e.waitEqual(60 * time.Second)
	r := s.report(t)
	if r.SnapshotRows != 0 || r.Changes != 6 {
		t.Errorf("after the restart: snapshot rows %d, changes %d; want 0 and 6", r.SnapshotRows, r.Changes)
	}
	_ = s.stop()
}
