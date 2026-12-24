package cdcserve

// Live change-data-capture tests. They need a Postgres with wal_level=logical
// and skip unless ARTIO_CDC_PG_URL names one:
//
//	docker run -d -p 55433:5432 -e POSTGRES_PASSWORD=pw -e POSTGRES_DB=cdc postgres:16 \
//	    -c wal_level=logical -c max_replication_slots=8 -c max_wal_senders=8
//	ARTIO_CDC_PG_URL=postgresql://postgres:pw@127.0.0.1:55433/cdc go test ./internal/cdcserve -run Live
//
// Each test makes its own tables, slot and publication and drops them, and
// writes its Iceberg catalog under t.TempDir().

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/runner"

	"github.com/jackc/pgx/v5"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/sources"
)

type live struct {
	t     *testing.T
	url   string
	pg    *pgx.Conn
	dir   string
	cats  sources.Catalogs
	conns *contract.Connections
	table string
}

func newLive(t *testing.T, table string) *live {
	t.Helper()
	url := os.Getenv("ARTIO_CDC_PG_URL")
	if url == "" {
		t.Skip("ARTIO_CDC_PG_URL is not set")
	}
	ctx := context.Background()
	pg, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatalf("postgres: %v", err)
	}
	dir := t.TempDir()
	if d := os.Getenv("ARTIO_CDC_SCRATCH"); d != "" {
		dir, _ = os.MkdirTemp(d, table)
	}
	_ = os.MkdirAll(filepath.Join(dir, "lake"), 0o755)
	e := &live{t: t, url: url, pg: pg, dir: dir, table: table,
		cats:  sources.Catalogs{"lake": {Kind: "hadoop", Warehouse: filepath.Join(dir, "lake"), Access: "readwrite"}},
		conns: &contract.Connections{Connections: map[string]contract.Connection{"pg": {URL: url, Driver: "postgres"}}}}
	e.cleanup()
	t.Cleanup(func() {
		e.cleanup()
		pg.Close(ctx)
		if os.Getenv("ARTIO_CDC_SCRATCH") != "" {
			os.RemoveAll(dir)
		}
	})
	return e
}

func (e *live) slot() string { return "slot_" + e.table }
func (e *live) pub() string  { return "pub_" + e.table }

func (e *live) cleanup() {
	ctx := context.Background()
	for i := 0; i < 20; i++ {
		_, err := e.pg.Exec(ctx, fmt.Sprintf(`SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '%s'`, e.slot()))
		if err == nil {
			break
		}
		time.Sleep(200 * time.Millisecond) // the walsender of a killed client lingers briefly
	}
	_, _ = e.pg.Exec(ctx, fmt.Sprintf(`DROP PUBLICATION IF EXISTS %s`, e.pub()))
	_, _ = e.pg.Exec(ctx, fmt.Sprintf(`DROP TABLE IF EXISTS %s`, e.table))
}

func (e *live) exec(sql string, args ...any) {
	e.t.Helper()
	if _, err := e.pg.Exec(context.Background(), sql, args...); err != nil {
		e.t.Fatalf("%s: %v", sql, err)
	}
}

// create makes the standard table: id bigint primary key, customer, amount.
func (e *live) create(rows int) {
	e.exec(fmt.Sprintf(`CREATE TABLE %s (id bigint PRIMARY KEY, customer text, amount bigint)`, e.table))
	if rows > 0 {
		e.exec(fmt.Sprintf(`INSERT INTO %s SELECT g, 'cust' || g, g * 10 FROM generate_series(1, %d) g`, e.table, rows))
	}
}

// doc is the standard document: id as is, customer upper-cased (so the
// projection is visibly applied), amount as is.
func (e *live) doc(load contract.Load) *contract.Document {
	return &contract.Document{Version: "1.9", Pipeline: contract.Pipeline{
		Name: "live_" + e.table,
		Blocks: []contract.Block{{
			Name: "src",
			Source: contract.Source{Kind: "cdc", Connection: "pg", Driver: "postgres", Table: "public." + e.table,
				Publication: e.pub(), Slot: e.slot()},
			Columns: []contract.Column{
				{Name: "id", Type: "bigint", Keep: true},
				{Name: "customer", Type: "string", Keep: true, Transform: &contract.Transform{Fn: "upper"}},
				{Name: "amount", Type: "bigint", Keep: true},
			}}},
		Targets: []contract.Target{{Block: "src", Format: "iceberg", Catalog: "lake", Table: "cdc." + e.table, Load: load}},
	}}
}

func replaceLoad(strategy string) contract.Load {
	return contract.Load{Mode: "cdc", Keys: []string{"id"}, Strategy: strategy, OperationColumn: "_cdc_op", SequenceColumn: "_cdc_seq",
		Operations: &contract.Operations{Insert: []string{"I"}, Update: []string{"U"}, Delete: []string{"D"}}, DeleteMode: "hard"}
}

type served struct {
	cancel context.CancelFunc
	done   chan error
	addr   string
}

func (e *live) serve(doc *contract.Document, tune func(*CDCOptions)) *served {
	e.t.Helper()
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

// stop asks for a graceful stop and returns what Serve returned.
func (s *served) stop() error {
	s.cancel()
	select {
	case err := <-s.done:
		return err
	case <-time.After(60 * time.Second):
		return fmt.Errorf("serve did not stop")
	}
}

func (s *served) report(t *testing.T) BlockReport {
	t.Helper()
	resp, err := http.Get("http://" + s.addr + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var r Report
	if err := json.NewDecoder(resp.Body).Decode(&r); err != nil || len(r.Blocks) == 0 {
		t.Fatalf("metrics: %v", err)
	}
	return r.Blocks[0]
}

// src is the source as the target should hold it.
func (e *live) src() map[int64]string {
	rows, err := e.pg.Query(context.Background(), fmt.Sprintf(`SELECT id, upper(customer), amount FROM %s`, e.table))
	if err != nil {
		e.t.Fatal(err)
	}
	defer rows.Close()
	out := map[int64]string{}
	for rows.Next() {
		var id, amount int64
		var c *string
		if err := rows.Scan(&id, &c, &amount); err != nil {
			e.t.Fatal(err)
		}
		cs := "<null>"
		if c != nil {
			cs = *c
		}
		out[id] = fmt.Sprintf("%s|%d", cs, amount)
	}
	return out
}

// lake reads the target with the engine's own reader. A key held twice is a
// failure of the test, not a row to be collapsed.
func (e *live) lake() (map[int64]string, error) {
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

func diff(a, b map[int64]string) string {
	var out []string
	for k, v := range a {
		if w, ok := b[k]; !ok {
			out = append(out, fmt.Sprintf("%d only in source (%s)", k, v))
		} else if w != v {
			out = append(out, fmt.Sprintf("%d source %s target %s", k, v, w))
		}
		if len(out) > 5 {
			break
		}
	}
	for k, v := range b {
		if _, ok := a[k]; !ok && len(out) <= 8 {
			out = append(out, fmt.Sprintf("%d only in target (%s)", k, v))
		}
	}
	return fmt.Sprintf("%d vs %d rows: %v", len(a), len(b), out)
}

// waitEqual waits for the target to equal the source: it is eventually
// consistent by design, so it is polled, and the final state must be exact.
func (e *live) waitEqual(timeout time.Duration) {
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

func eventually(t *testing.T, timeout time.Duration, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// A 200k-row table is snapshotted while it is being written to, and the writes
// that follow arrive in order: the target equals the source exactly, with no
// row missing, none doubled, and the health endpoint reports no lag once idle.
func TestLiveSnapshotThenStreamHasNoGapAndNoDuplicate(t *testing.T) {
	e := newLive(t, "cdc_snap")
	e.create(200_000)

	// Writers run before the snapshot starts and keep going through it, so
	// changes land on both sides of the consistent point.
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		conn, err := pgx.Connect(context.Background(), e.url)
		if err != nil {
			return
		}
		defer conn.Close(context.Background())
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			n := int64(i)
			stmts := []string{
				fmt.Sprintf(`INSERT INTO %s VALUES (%d, 'new%d', %d)`, e.table, 1_000_000+n, n, n),
				fmt.Sprintf(`UPDATE %s SET amount = amount + 1, customer = 'upd' || id WHERE id BETWEEN %d AND %d`, e.table, 1+n*7%190_000, 1+n*7%190_000+20),
				fmt.Sprintf(`DELETE FROM %s WHERE id = %d`, e.table, 100_000+n),
			}
			for _, s := range stmts {
				if _, err := conn.Exec(context.Background(), s); err != nil {
					return
				}
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()
	time.Sleep(300 * time.Millisecond)

	s := e.serve(e.doc(replaceLoad("merge-on-read")), nil) // returns after the snapshot
	time.Sleep(3 * time.Second)                            // and a stretch of live writes
	close(stop)
	wg.Wait()
	e.exec(fmt.Sprintf(`INSERT INTO %s VALUES (2000000, 'last', 1)`, e.table))
	e.waitEqual(2 * time.Minute)

	eventually(t, 30*time.Second, "lag to reach zero", func() bool {
		r := s.report(t)
		return r.CaughtUp && r.Lag == 0 && r.State == "streaming"
	})
	r := s.report(t)
	t.Logf("snapshot rows %d, streamed %d changes in %d batches, lag %d bytes, event lag %dms, p50 %dms p99 %dms",
		r.SnapshotRows, r.Changes, r.Batches, r.Lag, r.EventLagMs, r.LatencyP50Ms, r.LatencyP99Ms)
	if r.SnapshotRows < 200_000 {
		t.Errorf("snapshot rows = %d", r.SnapshotRows)
	}
	if err := s.stop(); err != nil {
		t.Fatal(err)
	}
}

// A transaction lands in one batch and one commit: a reader of the target sees
// the table before it or after it, never a part.
func TestLiveATransactionLandsAtomicallyInOneBatch(t *testing.T) {
	e := newLive(t, "cdc_tx")
	e.create(100)
	s := e.serve(e.doc(replaceLoad("")), func(o *CDCOptions) {
		o.Batch = cdc.BatchOptions{MaxRows: 1, MaxWait: 50 * time.Millisecond} // as eager to cut as possible
	})
	e.waitEqual(30 * time.Second)
	before := s.report(t)

	var mu sync.Mutex
	seen := map[int]bool{}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			if l, err := e.lake(); err == nil {
				mu.Lock()
				seen[len(l)] = true
				mu.Unlock()
			}
		}
	}()

	conn, _ := pgx.Connect(context.Background(), e.url)
	defer conn.Close(context.Background())
	tx, _ := conn.Begin(context.Background())
	for i := 0; i < 5; i++ {
		_, err := tx.Exec(context.Background(), fmt.Sprintf(`INSERT INTO %s SELECT g, 'tx', 1 FROM generate_series(%d, %d) g`, e.table, 1000+i*200, 1000+i*200+199))
		if err != nil {
			t.Fatal(err)
		}
	}
	_, _ = tx.Exec(context.Background(), fmt.Sprintf(`UPDATE %s SET amount = 2 WHERE id >= 1000`, e.table))
	if err := tx.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	e.waitEqual(30 * time.Second)
	time.Sleep(500 * time.Millisecond)
	close(stop)
	wg.Wait()

	after := s.report(t)
	if after.Batches-before.Batches != 1 || after.Transactions-before.Transactions != 1 {
		t.Errorf("the transaction took %d batches (%d transactions), want 1",
			after.Batches-before.Batches, after.Transactions-before.Transactions)
	}
	if after.Changes-before.Changes != 2000 {
		t.Errorf("changes = %d, want 1000 inserts + 1000 updates", after.Changes-before.Changes)
	}
	mu.Lock()
	defer mu.Unlock()
	for n := range seen {
		if n != 100 && n != 1100 {
			t.Errorf("a reader saw %d rows: part of the transaction", n)
		}
	}
	t.Logf("a reader of the target saw only %v rows while it landed", keys(seen))
}

func keys(m map[int]bool) []int {
	var out []int
	for k := range m {
		out = append(out, k)
	}
	return out
}

func TestLiveSchemaChangesMidStream(t *testing.T) {
	e := newLive(t, "cdc_ddl")
	e.create(50)
	s := e.serve(e.doc(replaceLoad("")), nil)
	e.waitEqual(30 * time.Second)

	// An added column reaches the target as a nullable column.
	e.exec(fmt.Sprintf(`ALTER TABLE %s ADD COLUMN note text`, e.table))
	e.exec(fmt.Sprintf(`INSERT INTO %s VALUES (1000, 'new', 7, 'hello')`, e.table))
	e.exec(fmt.Sprintf(`UPDATE %s SET note = 'old row' WHERE id = 5`, e.table))
	eventually(t, 60*time.Second, "the added column in the target", func() bool {
		f, _, err := sources.Read(contract.Source{Kind: "iceberg", Catalog: "lake", Table: "cdc." + e.table},
			[]contract.Column{{Name: "id", Type: "bigint"}, {Name: "note", Type: "string"}}, nil, e.cats)
		if err != nil || f.Index("note") < 0 {
			return false
		}
		got := map[int64]string{}
		for r := 0; r < f.NumRows(); r++ {
			v := f.At(r, f.Index("note"))
			if !v.Null {
				got[f.At(r, f.Index("id")).I] = v.S
			}
		}
		return len(got) == 2 && got[1000] == "hello" && got[5] == "old row"
	})
	e.waitEqual(30 * time.Second)

	// A type change stops the stream with a typed error, and the target keeps
	// what it had.
	e.exec(fmt.Sprintf(`ALTER TABLE %s ALTER COLUMN amount TYPE text USING amount::text`, e.table))
	e.exec(fmt.Sprintf(`INSERT INTO %s VALUES (2000, 'after', '9', 'x')`, e.table))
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

func TestLiveHistorizedKeepsClosedAndOpenVersions(t *testing.T) {
	e := newLive(t, "cdc_hist")
	e.create(0)
	e.exec(fmt.Sprintf(`INSERT INTO %s VALUES (1, 'ann', 10), (2, 'bob', 20), (3, 'cy', 30)`, e.table))
	doc := e.doc(contract.Load{Mode: "scd2", Keys: []string{"id"}, TrackedColumns: []string{"customer", "amount"},
		EffectiveFrom: "_cdc_ts", DeletedFlag: "is_deleted",
		Deletes: &contract.Deletes{DetectedBy: "operation", OperationColumn: "_cdc_op", Codes: []string{"D"}}})
	s := e.serve(doc, nil)
	step := func(sql string) { e.exec(fmt.Sprintf(sql, e.table)); time.Sleep(700 * time.Millisecond) } // each in its own batch
	step(`UPDATE %s SET amount = 11 WHERE id = 1`)
	step(`UPDATE %s SET customer = 'robert' WHERE id = 2`)
	step(`DELETE FROM %s WHERE id = 3`)
	step(`UPDATE %s SET amount = 12 WHERE id = 1`)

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

func TestLiveReplicaIdentityIsCheckedAtStartup(t *testing.T) {
	e := newLive(t, "cdc_ident")
	e.exec(fmt.Sprintf(`CREATE TABLE %s (id bigint, customer text, amount bigint)`, e.table)) // no key
	e.exec(fmt.Sprintf(`INSERT INTO %s VALUES (1, 'a', 1)`, e.table))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	err := Serve(ctx, e.doc(replaceLoad("")), CDCOptions{Options: runner.Options{Connections: e.conns, Catalogs: e.cats}})
	if cdc.CodeOf(err) != cdc.ErrReplicaIdentity {
		t.Fatalf("no key, default identity: %v", err)
	}
	t.Logf("refused: %v", err)

	// With the identity the error names, the same document runs and a delete
	// is honoured by the key the target merges on.
	e.exec(fmt.Sprintf(`ALTER TABLE %s REPLICA IDENTITY FULL`, e.table))
	s := e.serve(e.doc(replaceLoad("")), nil)
	e.exec(fmt.Sprintf(`INSERT INTO %s VALUES (2, 'b', 2), (3, 'c', 3)`, e.table))
	e.exec(fmt.Sprintf(`DELETE FROM %s WHERE id = 1`, e.table))
	e.exec(fmt.Sprintf(`UPDATE %s SET amount = 9 WHERE id = 3`, e.table))
	e.waitEqual(30 * time.Second)
	_ = s.stop()
}

func TestLiveAKeyTheIdentityDoesNotCarryIsRefused(t *testing.T) {
	e := newLive(t, "cdc_ident2")
	e.create(3)
	doc := e.doc(replaceLoad(""))
	doc.Pipeline.Targets[0].Load.Keys = []string{"customer"} // not the primary key
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	err := Serve(ctx, doc, CDCOptions{Options: runner.Options{Connections: e.conns, Catalogs: e.cats}})
	if cdc.CodeOf(err) != cdc.ErrReplicaIdentity {
		t.Fatalf("%v", err)
	}
}

func TestLiveReplayAndResumeFromTheTablesOwnOffset(t *testing.T) {
	e := newLive(t, "cdc_replay")
	e.create(100)
	s := e.serve(e.doc(replaceLoad("")), nil)
	e.exec(fmt.Sprintf(`UPDATE %s SET amount = amount + 1 WHERE id <= 10`, e.table))
	e.waitEqual(30 * time.Second)
	eventually(t, 20*time.Second, "idle", func() bool { return s.report(t).CaughtUp })
	committed := s.report(t).Offset
	if err := s.stop(); err != nil {
		t.Fatal(err)
	}

	// Writes while nothing is running, then a restart: it resumes from the
	// table's own offset and catches up.
	e.exec(fmt.Sprintf(`DELETE FROM %s WHERE id > 90`, e.table))
	s = e.serve(e.doc(replaceLoad("")), nil)
	e.waitEqual(30 * time.Second)
	if err := s.stop(); err != nil {
		t.Fatal(err)
	}

	committed = e.committedOffset(t)

	// Replay from before the slot's confirmed position cannot be honoured, and
	// says so.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	err := Serve(ctx, e.doc(replaceLoad("")), CDCOptions{Options: runner.Options{Connections: e.conns, Catalogs: e.cats}, From: "0/1"})
	if cdc.CodeOf(err) != cdc.ErrPositionUnavailable {
		t.Fatalf("replay from before the slot: %v", err)
	}
	t.Logf("refused: %v", err)

	// From the committed offset, it works: a replay that re-applies and stops.
	e.exec(fmt.Sprintf(`INSERT INTO %s VALUES (5000, 'after', 1)`, e.table))
	err = Serve(ctx, e.doc(replaceLoad("")), CDCOptions{Options: runner.Options{Connections: e.conns, Catalogs: e.cats},
		From: strings.TrimPrefix(committed, "postgres:"), ExitWhenCaughtUp: true, Batch: cdc.BatchOptions{MaxWait: 100 * time.Millisecond}})
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	e.waitEqual(10 * time.Second)

	// And from a time: what the slot still holds that committed since.
	from := time.Now().Add(-time.Minute).UTC().Format(time.RFC3339)
	e.exec(fmt.Sprintf(`INSERT INTO %s VALUES (5001, 'after', 2)`, e.table))
	err = Serve(ctx, e.doc(replaceLoad("")), CDCOptions{Options: runner.Options{Connections: e.conns, Catalogs: e.cats},
		From: from, ExitWhenCaughtUp: true, Batch: cdc.BatchOptions{MaxWait: 100 * time.Millisecond}})
	if err != nil {
		t.Fatalf("replay from a time: %v", err)
	}
	e.waitEqual(10 * time.Second)
}

// The process is killed with SIGKILL in the middle of a stream, while writes
// continue, and started again: the target ends identical to the source, with
// no key held twice.
func TestLiveKill9ResumesFromTheCommittedOffset(t *testing.T) {
	e := newLive(t, "cdc_kill")
	e.create(20_000)
	bin := buildBinary(t, e.dir)
	files := e.writeFiles(t, e.doc(replaceLoad("")))

	start := func() (*exec.Cmd, *bytes) {
		cmd := exec.Command(bin, "serve", files.doc, "--connections-file", files.conns, "--catalogs-file", files.cats, // nosemgrep: go.lang.security.audit.dangerous-exec-command.dangerous-exec-command -- test code
			"--progress-addr", files.addr, "--batch-interval", "100ms")
		out := &bytes{}
		cmd.Stderr = out
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		return cmd, out
	}
	cmd, logs := start()
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	metrics := func() (BlockReport, bool) {
		resp, err := http.Get("http://" + files.addr + "/metrics")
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
	eventually(t, 3*time.Minute, "streaming", func() bool { r, ok := metrics(); return ok && r.State == "streaming" })

	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		conn, err := pgx.Connect(context.Background(), e.url)
		if err != nil {
			return
		}
		defer conn.Close(context.Background())
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			n := int64(i)
			_, _ = conn.Exec(context.Background(), fmt.Sprintf(`INSERT INTO %s VALUES (%d, 'k%d', %d)`, e.table, 100_000+n, n, n))      // nosemgrep: go.lang.security.audit.sqli.pgx-sqli.pgx-sqli -- test code
			_, _ = conn.Exec(context.Background(), fmt.Sprintf(`UPDATE %s SET amount = amount + 1 WHERE id = %d`, e.table, 1+n%20_000)) // nosemgrep: go.lang.security.audit.sqli.pgx-sqli.pgx-sqli -- test code
			if n%3 == 0 {
				_, _ = conn.Exec(context.Background(), fmt.Sprintf(`DELETE FROM %s WHERE id = %d`, e.table, 100_000+n-30)) // nosemgrep: go.lang.security.audit.sqli.pgx-sqli.pgx-sqli -- test code
			}
			time.Sleep(2 * time.Millisecond)
		}
	}()
	eventually(t, 60*time.Second, "some batches committed", func() bool { r, _ := metrics(); return r.Batches >= 5 })
	if err := cmd.Process.Signal(os_SIGKILL); err != nil {
		t.Fatal(err)
	}
	_, _ = cmd.Process.Wait()
	t.Logf("killed -9; the table's offset: %s", e.committedOffset(t))
	time.Sleep(2 * time.Second) // writes continue while nothing is running

	cmd, logs = start()
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	eventually(t, 2*time.Minute, "restarted and streaming", func() bool { r, ok := metrics(); return ok && r.State == "streaming" })
	time.Sleep(2 * time.Second)
	close(stop)
	wg.Wait()
	e.waitEqual(2 * time.Minute)
	if !strings.Contains(logs.String(), "resuming from the table's committed offset") {
		t.Errorf("the restart did not resume from the table's offset:\n%s", logs.String())
	}
	_ = cmd.Process.Signal(os_SIGTERM)
	_, _ = cmd.Process.Wait()
}

func (e *live) committedOffset(t *testing.T) string {
	st, err := CDCStatus(context.Background(), e.doc(replaceLoad("")), runner.Options{Catalogs: e.cats})
	if err != nil || len(st) == 0 {
		t.Fatalf("status: %v", err)
	}
	return st[0].Offset
}

type bytes struct {
	mu sync.Mutex
	b  []byte
}

func (b *bytes) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.b = append(b.b, p...)
	return len(p), nil
}
func (b *bytes) String() string { b.mu.Lock(); defer b.mu.Unlock(); return string(b.b) }

type files struct{ doc, conns, cats, addr string }

func (e *live) writeFiles(t *testing.T, doc *contract.Document) files {
	t.Helper()
	l, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := l.Addr().String()
	l.Close()
	f := files{doc: filepath.Join(e.dir, "doc.json"), conns: filepath.Join(e.dir, "connections.json"), cats: filepath.Join(e.dir, "catalogs.json"), addr: addr}
	raw, _ := json.Marshal(doc)
	_ = os.WriteFile(f.doc, raw, 0o644)
	raw, _ = json.Marshal(map[string]any{"connections": map[string]any{"pg": map[string]any{"url": e.url, "driver": "postgres"}}})
	_ = os.WriteFile(f.conns, raw, 0o644)
	raw, _ = json.Marshal(e.cats)
	_ = os.WriteFile(f.cats, raw, 0o644)
	return f
}

var buildOnce sync.Once
var builtBin string

func buildBinary(t *testing.T, dir string) string {
	t.Helper()
	buildOnce.Do(func() {
		out := filepath.Join(os.TempDir(), fmt.Sprintf("artio-etl-cdc-test-%d", os.Getpid()))
		if d := os.Getenv("ARTIO_CDC_SCRATCH"); d != "" {
			out = filepath.Join(d, "artio-etl-test")
		}
		cmd := exec.Command("go", "build", "-o", out, "github.com/xogtatech/artio-etl/cmd/artio-etl")
		if b, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("build: %v\n%s", err, b)
		}
		builtBin = out
	})
	return builtBin
}

var _ = bufio.NewReader
var _ = io.EOF

var (
	os_SIGKILL = syscall.SIGKILL
	os_SIGTERM = syscall.SIGTERM
)
