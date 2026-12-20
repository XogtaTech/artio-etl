package cdcserve

// Live Snowflake change-data-capture tests.
//
// THESE HAVE NEVER BEEN RUN. They were written without a Snowflake account to
// run them against, and they compile and skip. The driver's unit tests
// (internal/cdc/snowflake) run over a fake database/sql driver and prove the
// pairing, the offsets, the refusals and the SQL text; nothing proves that
// Snowflake accepts that text or answers as the fake does until this suite has
// passed once. Treat the first run as a test of the driver, not only of a
// change.
//
// They skip unless ARTIO_CDC_SNOWFLAKE_DSN is set to the engine's own
// Snowflake connection URL (the form a connections file holds):
//
//	snowflake://USER:PASSWORD@ACCOUNT.snowflakecomputing.com/DATABASE/SCHEMA?warehouse=WH&role=ROLE
//
// ACCOUNT is the account locator or orgname-account identifier. A free trial
// account works. What the login needs: USAGE on the warehouse, DATABASE and
// SCHEMA, and CREATE TABLE on the schema (each test creates its own table,
// turns CHANGE_TRACKING on, and drops it). The warehouse should be small
// (X-Small) with a short AUTO_SUSPEND: every poll is a billed query, the tests
// poll every 2 seconds, and a full run keeps it busy for roughly 15 to 25
// minutes. Expect a few credits at most; a trial account's credit covers
// hundreds of runs.
//
//	ARTIO_CDC_SNOWFLAKE_DSN='snowflake://...' go test ./internal/cdcserve -run LiveSnowflake -v -timeout 40m
//
// The tests that use a separate process (kill -9) build the artio-etl binary.
// The Iceberg catalog is written under t.TempDir().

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

	_ "github.com/snowflakedb/gosnowflake/v2"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/sources"
)

type sfLive struct {
	t      *testing.T
	url    string
	db     *sql.DB
	dir    string
	cats   sources.Catalogs
	conns  *contract.Connections
	schema string
	table  string
}

func newSFLive(t *testing.T, table string) *sfLive {
	t.Helper()
	u := os.Getenv("ARTIO_CDC_SNOWFLAKE_DSN")
	if u == "" {
		t.Skip("ARTIO_CDC_SNOWFLAKE_DSN is not set (no Snowflake account: this suite has not been run)")
	}
	native, err := sources.SnowflakeDSN(contract.Connection{URL: u})
	if err != nil {
		t.Fatal(err)
	}
	pu, err := url.Parse(u)
	if err != nil {
		t.Fatal("ARTIO_CDC_SNOWFLAKE_DSN is not a URL")
	}
	parts := strings.Split(strings.Trim(pu.Path, "/"), "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		t.Fatal("ARTIO_CDC_SNOWFLAKE_DSN needs /DATABASE/SCHEMA in its path")
	}
	db, err := sql.Open("snowflake", native)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(8)
	dir := t.TempDir()
	_ = os.MkdirAll(filepath.Join(dir, "lake"), 0o755)
	e := &sfLive{t: t, url: u, db: db, dir: dir, schema: parts[1], table: strings.ToUpper(table),
		cats:  sources.Catalogs{"lake": {Kind: "hadoop", Warehouse: filepath.Join(dir, "lake"), Access: "readwrite"}},
		conns: &contract.Connections{Connections: map[string]contract.Connection{"sf": {URL: u, Driver: "snowflake"}}}}
	e.cleanup()
	t.Cleanup(func() { e.cleanup(); db.Close() })
	return e
}

func (e *sfLive) qt() string { return e.schema + "." + e.table }

func (e *sfLive) cleanup() {
	_, _ = e.db.Exec(fmt.Sprintf(`DROP TABLE IF EXISTS %s`, e.qt())) // nosemgrep: go.lang.security.audit.database.string-formatted-query.string-formatted-query -- test code
}

func (e *sfLive) exec(q string, args ...any) {
	e.t.Helper()
	if _, err := e.db.Exec(q, args...); err != nil {
		e.t.Fatalf("%s: %v", q, err)
	}
}

// create makes the standard table with change tracking and a day of time
// travel, and fills it with rows.
func (e *sfLive) create(rows int) {
	e.exec(fmt.Sprintf(`CREATE TABLE %s (id NUMBER(18,0) PRIMARY KEY, customer VARCHAR(50), amount NUMBER(18,0)) CHANGE_TRACKING = TRUE DATA_RETENTION_TIME_IN_DAYS = 1`, e.qt()))
	if rows > 0 {
		e.exec(fmt.Sprintf(`INSERT INTO %s SELECT SEQ8() + 1, 'cust' || (SEQ8() + 1), (SEQ8() + 1) * 10 FROM TABLE(GENERATOR(ROWCOUNT => %d))`, e.qt(), rows))
	}
}

func (e *sfLive) doc(load contract.Load) *contract.Document {
	return &contract.Document{Version: "1.9", Pipeline: contract.Pipeline{
		Name: "sflive_" + strings.ToLower(e.table),
		Blocks: []contract.Block{{
			Name:   "src",
			Source: contract.Source{Kind: "cdc", Connection: "sf", Driver: "snowflake", Table: strings.ToLower(e.schema + "." + e.table), PollInterval: "2s"},
			Columns: []contract.Column{
				{Name: "id", Type: "bigint", Keep: true},
				{Name: "customer", Type: "string", Keep: true, Transform: &contract.Transform{Fn: "upper"}},
				{Name: "amount", Type: "bigint", Keep: true},
			}}},
		Targets: []contract.Target{{Block: "src", Format: "iceberg", Catalog: "lake", Table: "cdc." + strings.ToLower(e.table), Load: load}},
	}}
}

func (e *sfLive) serve(doc *contract.Document, tune func(*CDCOptions)) *served {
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

func (e *sfLive) src() map[int64]string {
	rows, err := e.db.Query(fmt.Sprintf(`SELECT id, UPPER(customer), amount FROM %s`, e.qt())) // nosemgrep: go.lang.security.audit.database.string-formatted-query.string-formatted-query -- test code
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

func (e *sfLive) lakeTable() string { return "cdc." + strings.ToLower(e.table) }

func (e *sfLive) lake() (map[int64]string, error) {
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

func (e *sfLive) waitEqual(timeout time.Duration) {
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

// writers runs inserts, updates, key changes and deletes until stopped. Each
// Snowflake statement takes a few hundred milliseconds, so this is a slow
// trickle, not a flood.
func (e *sfLive) writers(n int, stop <-chan struct{}, wg *sync.WaitGroup) {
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
				lo := 1 + k*7%9_000
				for _, q := range []string{
					fmt.Sprintf(`INSERT INTO %s VALUES (%d, 'new%d', %d)`, e.qt(), 1_000_000+k, k, k),
					fmt.Sprintf(`UPDATE %s SET amount = amount + 1, customer = 'upd' || id WHERE id BETWEEN %d AND %d`, e.qt(), lo, lo+5),
					fmt.Sprintf(`UPDATE %s SET id = id + 5000000 WHERE id = %d`, e.qt(), 1_000_000+k-2), // a key change
					fmt.Sprintf(`DELETE FROM %s WHERE id = %d`, e.qt(), 10_000+k),
				} {
					if _, err := e.db.Exec(q); err != nil {
						return
					}
				}
			}
		}(w)
	}
}

// A table is snapshotted while it is written to, including key changes and
// deletes; the target equals the source exactly afterwards.
func TestLiveSnowflakeSnapshotThenStreamHasNoGapAndNoDuplicate(t *testing.T) {
	e := newSFLive(t, "cdc_snap")
	e.create(20_000)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	e.writers(2, stop, &wg)
	time.Sleep(2 * time.Second)
	s := e.serve(e.doc(replaceLoad("merge-on-read")), nil)
	time.Sleep(20 * time.Second)
	close(stop)
	wg.Wait()
	e.exec(fmt.Sprintf(`INSERT INTO %s VALUES (2000000, 'last', 1)`, e.qt()))
	e.waitEqual(10 * time.Minute)
	eventually(t, 2*time.Minute, "caught up", func() bool { r := s.report(t); return r.CaughtUp && r.State == "streaming" })
	r := s.report(t)
	t.Logf("snapshot rows %d, %d changes in %d batches, p50 %dms p99 %dms", r.SnapshotRows, r.Changes, r.Batches, r.LatencyP50Ms, r.LatencyP99Ms)
	if r.SnapshotRows < 20_000 {
		t.Errorf("snapshot rows = %d", r.SnapshotRows)
	}
	if err := s.stop(); err != nil {
		t.Fatal(err)
	}
}

// kill -9 of the serve subprocess mid-stream with writes continuing: the
// restart resumes from the offset in the Iceberg table and the target equals
// the source.
func TestLiveSnowflakeKill9ResumesFromTheCommittedOffset(t *testing.T) {
	e := newSFLive(t, "cdc_kill")
	e.create(5_000)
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
	eventually(t, 10*time.Minute, "streaming", func() bool { r, ok := metrics(); return ok && r.State == "streaming" })
	stop := make(chan struct{})
	var wg sync.WaitGroup
	e.writers(1, stop, &wg)
	eventually(t, 5*time.Minute, "some batches", func() bool { r, _ := metrics(); return r.Batches >= 3 })
	_ = cmd.Process.Signal(os_SIGKILL)
	_, _ = cmd.Process.Wait()
	time.Sleep(5 * time.Second)
	cmd, logs := start()
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	eventually(t, 10*time.Minute, "restarted", func() bool { r, ok := metrics(); return ok && r.State == "streaming" })
	time.Sleep(10 * time.Second)
	close(stop)
	wg.Wait()
	e.waitEqual(10 * time.Minute)
	if !strings.Contains(logs.String(), "resuming from the table's committed offset") {
		t.Errorf("the restart did not resume from the table's offset:\n%s", logs.String())
	}
	_ = cmd.Process.Signal(os_SIGTERM)
	_, _ = cmd.Process.Wait()
}

func (e *sfLive) writeFiles(t *testing.T, doc *contract.Document) files {
	t.Helper()
	l, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := l.Addr().String()
	l.Close()
	f := files{doc: filepath.Join(e.dir, "doc.json"), conns: filepath.Join(e.dir, "connections.json"), cats: filepath.Join(e.dir, "catalogs.json"), addr: addr}
	raw, _ := json.Marshal(doc)
	_ = os.WriteFile(f.doc, raw, 0o644)
	raw, _ = json.Marshal(map[string]any{"connections": map[string]any{"sf": map[string]any{"url": e.url, "driver": "snowflake"}}})
	_ = os.WriteFile(f.conns, raw, 0o644)
	raw, _ = json.Marshal(e.cats)
	_ = os.WriteFile(f.cats, raw, 0o644)
	return f
}

// An added column reaches the target (onNewColumn add, the default); a type
// change stops the stream with CDC_TYPE_CHANGED and the target keeps what it had.
func TestLiveSnowflakeSchemaChanges(t *testing.T) {
	e := newSFLive(t, "cdc_ddl")
	e.create(50)
	s := e.serve(e.doc(replaceLoad("")), nil)
	e.waitEqual(2 * time.Minute)

	e.exec(fmt.Sprintf(`ALTER TABLE %s ADD COLUMN note VARCHAR(50)`, e.qt()))
	e.exec(fmt.Sprintf(`INSERT INTO %s VALUES (1000, 'new', 7, 'hello')`, e.qt()))
	e.exec(fmt.Sprintf(`UPDATE %s SET note = 'old row' WHERE id = 5`, e.qt()))
	eventually(t, 3*time.Minute, "the added column in the target", func() bool {
		f, _, err := sources.Read(contract.Source{Kind: "iceberg", Catalog: "lake", Table: e.lakeTable()},
			[]contract.Column{{Name: "id", Type: "bigint"}, {Name: "note", Type: "string"}}, nil, e.cats)
		if err != nil || f.Index("note") < 0 {
			return false
		}
		got := map[int64]string{}
		for r := 0; r < f.NumRows(); r++ {
			if v := f.At(r, f.Index("note")); !v.Null {
				got[f.At(r, f.Index("id")).I] = v.S
			}
		}
		return len(got) == 2 && got[1000] == "hello" && got[5] == "old row"
	})
	e.waitEqual(2 * time.Minute)

	// NUMBER(18,0) to NUMBER(38,0) is a different type to the target.
	e.exec(fmt.Sprintf(`ALTER TABLE %s ALTER COLUMN amount SET DATA TYPE NUMBER(38,0)`, e.qt()))
	e.exec(fmt.Sprintf(`INSERT INTO %s VALUES (2000, 'after', 9, 'x')`, e.qt()))
	select {
	case err := <-s.done:
		if cdc.CodeOf(err) != cdc.ErrTypeChanged {
			t.Fatalf("stopped with %v, want the typed code", err)
		}
		t.Logf("stopped: %v", err)
	case <-time.After(3 * time.Minute):
		t.Fatal("a type change did not stop the stream")
	}
	l, _ := e.lake()
	if _, ok := l[2000]; ok {
		t.Error("the row with the changed type reached the target")
	}
}

// scd2: every version of a key, a delete closing the open one.
func TestLiveSnowflakeHistorizedKeepsClosedAndOpenVersions(t *testing.T) {
	e := newSFLive(t, "cdc_hist")
	e.create(0)
	e.exec(fmt.Sprintf(`INSERT INTO %s VALUES (1, 'ann', 10), (2, 'bob', 20), (3, 'cy', 30)`, e.qt()))
	doc := e.doc(contract.Load{Mode: "scd2", Keys: []string{"id"}, TrackedColumns: []string{"customer", "amount"},
		EffectiveFrom: "_cdc_ts", DeletedFlag: "is_deleted",
		Deletes: &contract.Deletes{DetectedBy: "operation", OperationColumn: "_cdc_op", Codes: []string{"D"}}})
	s := e.serve(doc, nil)
	// Each step is in its own poll (a poll is 2s) so each is its own version.
	step := func(q string) { e.exec(fmt.Sprintf(q, e.qt())); time.Sleep(6 * time.Second) }
	step(`UPDATE %s SET amount = 11 WHERE id = 1`)
	step(`UPDATE %s SET customer = 'robert' WHERE id = 2`)
	step(`DELETE FROM %s WHERE id = 3`)
	step(`UPDATE %s SET amount = 12 WHERE id = 1`)

	var got []string
	eventually(t, 3*time.Minute, "six versions", func() bool {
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

// The prerequisites are checked at startup with the fix in the message: change
// tracking off is CDC_CHANGE_TRACKING_OFF with the ALTER TABLE, and an offset
// older than the table's time travel is CDC_POSITION_UNAVAILABLE naming
// DATA_RETENTION_TIME_IN_DAYS.
func TestLiveSnowflakeRetentionAndChangeTrackingAreRefused(t *testing.T) {
	e := newSFLive(t, "cdc_ret")
	e.create(100)
	s := e.serve(e.doc(replaceLoad("")), nil)
	e.waitEqual(3 * time.Minute)
	if err := s.stop(); err != nil {
		t.Fatal(err)
	}
	run := func(from string) error {
		doc := e.doc(replaceLoad(""))
		_ = doc.Validate()
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		return Serve(ctx, doc, CDCOptions{Options: runner.Options{Connections: e.conns, Catalogs: e.cats}, From: from})
	}
	// A replay from a point three days back, on a table that keeps one day.
	old := "snowflake:" + time.Now().Add(-72*time.Hour).UTC().Format(time.RFC3339Nano)
	err := run(old)
	if cdc.CodeOf(err) != cdc.ErrPositionUnavailable || !strings.Contains(err.Error(), "DATA_RETENTION_TIME_IN_DAYS") {
		t.Fatalf("an offset past the retention: %v", err)
	}
	t.Logf("refused: %v", err)
	// Change tracking off.
	e.exec(fmt.Sprintf(`ALTER TABLE %s SET CHANGE_TRACKING = FALSE`, e.qt()))
	err = run("")
	if cdc.CodeOf(err) != cdc.ErrChangeTrackingOff || !strings.Contains(err.Error(), "SET CHANGE_TRACKING = TRUE") {
		t.Fatalf("change tracking off: %v", err)
	}
	t.Logf("refused: %v", err)
}

// cdc status reads the committed offset out of the Iceberg table; it is a
// Snowflake timestamp and parses back.
func TestLiveSnowflakeStatusReadsTheTablesOwnOffset(t *testing.T) {
	e := newSFLive(t, "cdc_status")
	e.create(20)
	s := e.serve(e.doc(replaceLoad("")), nil)
	e.waitEqual(3 * time.Minute)
	e.exec(fmt.Sprintf(`INSERT INTO %s VALUES (100, 'after', 1)`, e.qt()))
	e.waitEqual(3 * time.Minute)
	eventually(t, 2*time.Minute, "idle", func() bool { return s.report(t).CaughtUp })
	r := s.report(t)
	if r.LagUnit != cdc.LagSeconds {
		t.Errorf("lag unit = %q, want %q", r.LagUnit, cdc.LagSeconds)
	}
	_ = s.stop()
	st, err := CDCStatus(context.Background(), e.doc(replaceLoad("")), runner.Options{Catalogs: e.cats})
	if err != nil || len(st) == 0 {
		t.Fatalf("status: %v", err)
	}
	off := st[0].Offset
	if !strings.HasPrefix(off, "snowflake:") {
		t.Fatalf("status offset %q", off)
	}
	parsed, err := cdc.ParseOffset(off)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("cdc status offset %s", cdc.Format(parsed))
}
