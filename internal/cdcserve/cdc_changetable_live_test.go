package cdcserve

// Live tests of the changetable cdc driver. The driver is source-agnostic, so
// they prove it on Postgres 16 with change tables that triggers fill, in the
// layouts the driver reads:
//
//	generic       a journal (seq, tx, op, columns, x_ before-image columns)
//	generic-rows  a journal whose updates are two rows (an old image, a new one)
//	db2           a CD table shaped like DB2 SQL Replication's (IBMSNAP_* columns,
//	              X-prefixed before images, key changes as a D and an I) with the
//	              register table ASN.IBMSNAP_REGISTER beside it
//
// They skip unless ARTIO_CDC_CT_URL names a Postgres database:
//
//	docker run -d -p 55471:5432 -e POSTGRES_PASSWORD=pw -e POSTGRES_DB=ct postgres:16
//	ARTIO_CDC_CT_URL=postgresql://postgres:pw@127.0.0.1:55471/ct go test ./internal/cdcserve -run LiveCT -v
//
// DB2 and Teradata themselves are not run here (no arm64 images). Each test
// makes its own tables and drops them; the Iceberg catalog is under t.TempDir().
// ARTIO_CDC_CT_BENCH=1 adds the throughput run.

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/runner"

	"github.com/jackc/pgx/v5"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/sources"
)

type ctVariant struct {
	name string
	kind string // generic, rows, db2
}

var (
	ctGeneric = ctVariant{"generic", "generic"}
	ctRows    = ctVariant{"generic-rows", "rows"}
	ctDB2     = ctVariant{"db2", "db2"}
)

type ctLive struct {
	t      *testing.T
	url    string
	pg     *pgx.Conn
	dir    string
	cats   sources.Catalogs
	conns  *contract.Connections
	base   string
	v      ctVariant
	stopHB chan struct{}
}

func newCTLive(t *testing.T, name string, v ctVariant) *ctLive {
	t.Helper()
	url := os.Getenv("ARTIO_CDC_CT_URL")
	if url == "" {
		t.Skip("ARTIO_CDC_CT_URL is not set")
	}
	ctx := context.Background()
	pg, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatalf("postgres: %v", err)
	}
	dir := t.TempDir()
	e := &ctLive{t: t, url: url, pg: pg, dir: dir, base: "ct_" + name + "_" + strings.ReplaceAll(v.kind, "-", ""), v: v,
		cats:  sources.Catalogs{"lake": {Kind: "hadoop", Warehouse: dir + "/lake", Access: "readwrite"}},
		conns: &contract.Connections{Connections: map[string]contract.Connection{"pg": {URL: url, Driver: "postgres"}}}}
	_ = os.MkdirAll(dir+"/lake", 0o755)
	e.cleanup()
	t.Cleanup(func() {
		if e.stopHB != nil {
			close(e.stopHB)
		}
		e.cleanup()
		pg.Close(ctx)
	})
	return e
}

func (e *ctLive) change() string {
	switch e.v.kind {
	case "db2":
		return e.base + "_cd"
	}
	return e.base + "_j"
}

func (e *ctLive) cleanup() {
	ctx := context.Background()
	for _, s := range []string{
		fmt.Sprintf(`DROP TABLE IF EXISTS %s`, e.base),
		fmt.Sprintf(`DROP TABLE IF EXISTS %s`, e.change()),
		fmt.Sprintf(`DROP FUNCTION IF EXISTS %s_f()`, e.base),
		fmt.Sprintf(`DROP SEQUENCE IF EXISTS %s_s`, e.base),
		fmt.Sprintf(`DROP SEQUENCE IF EXISTS %s_i`, e.base),
	} {
		_, _ = e.pg.Exec(ctx, s)
	}
	_, _ = e.pg.Exec(ctx, `DELETE FROM asn.ibmsnap_register WHERE source_table = $1`, e.base)
}

func (e *ctLive) exec(sql string, args ...any) {
	e.t.Helper()
	if _, err := e.pg.Exec(context.Background(), sql, args...); err != nil {
		e.t.Fatalf("%s: %v", sql, err)
	}
}

// lockKey keys the advisory lock a trigger takes before it draws a sequence
// value: held to the end of the transaction, it makes sequence order commit
// order, which is what the driver relies on (docs/CDC.md, "The trigger").
func (e *ctLive) lockKey() int64 {
	var h int64 = 7
	for _, c := range e.base {
		h = h*31 + int64(c)
	}
	return h
}

// install creates the change table and the trigger for the columns given
// (id, customer, amount, and any added later).
func (e *ctLive) install(extra ...string) {
	cols := append([]string{"id", "customer", "amount"}, extra...)
	typ := func(c string) string {
		switch c {
		case "id", "amount":
			return "bigint"
		}
		return "text"
	}
	list := func(prefix, row string) (names, vals string) {
		var n, v []string
		for _, c := range cols {
			n = append(n, prefix+c)
			v = append(v, row+"."+c)
		}
		return strings.Join(n, ", "), strings.Join(v, ", ")
	}
	var colDefs []string
	for _, c := range cols {
		colDefs = append(colDefs, c+" "+typ(c))
	}
	e.exec(fmt.Sprintf(`CREATE SEQUENCE IF NOT EXISTS %s_s`, e.base))
	e.exec(fmt.Sprintf(`CREATE SEQUENCE IF NOT EXISTS %s_i`, e.base))
	var fn string
	switch e.v.kind {
	case "generic":
		var xdefs []string
		for _, c := range cols {
			xdefs = append(xdefs, "x_"+c+" "+typ(c))
		}
		e.exec(fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (seq bigint PRIMARY KEY, tx bigint NOT NULL, op text NOT NULL, %s, %s)`,
			e.change(), strings.Join(colDefs, ", "), strings.Join(xdefs, ", ")))
		names, newv := list("", "NEW")
		_, oldv := list("", "OLD")
		xn, _ := list("x_", "OLD")
		fn = fmt.Sprintf(`
		BEGIN
		  PERFORM pg_advisory_xact_lock(%d);
		  IF TG_OP = 'INSERT' THEN
		    INSERT INTO %[2]s (seq, tx, op, %[3]s) VALUES (nextval('%[4]s_s'), txid_current(), 'I', %[5]s);
		  ELSIF TG_OP = 'UPDATE' THEN
		    INSERT INTO %[2]s (seq, tx, op, %[3]s, %[6]s) VALUES (nextval('%[4]s_s'), txid_current(), 'U', %[5]s, %[7]s);
		  ELSE
		    INSERT INTO %[2]s (seq, tx, op, %[3]s) VALUES (nextval('%[4]s_s'), txid_current(), 'D', %[7]s);
		  END IF;
		  RETURN NULL;
		END`, e.lockKey(), e.change(), names, e.base, newv, xn, oldv)
	case "rows":
		e.exec(fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (seq bigint PRIMARY KEY, tx bigint NOT NULL, op text NOT NULL, %s)`, e.change(), strings.Join(colDefs, ", ")))
		names, newv := list("", "NEW")
		_, oldv := list("", "OLD")
		fn = fmt.Sprintf(`
		BEGIN
		  PERFORM pg_advisory_xact_lock(%d);
		  IF TG_OP = 'INSERT' THEN
		    INSERT INTO %[2]s (seq, tx, op, %[3]s) VALUES (nextval('%[4]s_s'), txid_current(), 'I', %[5]s);
		  ELSIF TG_OP = 'UPDATE' THEN
		    INSERT INTO %[2]s (seq, tx, op, %[3]s) VALUES (nextval('%[4]s_s'), txid_current(), 'B', %[6]s);
		    INSERT INTO %[2]s (seq, tx, op, %[3]s) VALUES (nextval('%[4]s_s'), txid_current(), 'U', %[5]s);
		  ELSE
		    INSERT INTO %[2]s (seq, tx, op, %[3]s) VALUES (nextval('%[4]s_s'), txid_current(), 'D', %[6]s);
		  END IF;
		  RETURN NULL;
		END`, e.lockKey(), e.change(), names, e.base, newv, oldv)
	case "db2":
		var xdefs []string
		for _, c := range cols {
			xdefs = append(xdefs, "x"+c+" "+typ(c))
		}
		e.exec(fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s ("IBMSNAP_COMMITSEQ" bytea NOT NULL, "IBMSNAP_INTENTSEQ" bytea NOT NULL, "IBMSNAP_OPERATION" char(1) NOT NULL,
			"IBMSNAP_LOGMARKER" timestamp NOT NULL, "IBMSNAP_UOWID" bytea, %s, %s, PRIMARY KEY ("IBMSNAP_COMMITSEQ", "IBMSNAP_INTENTSEQ"))`,
			e.change(), strings.Join(colDefs, ", "), strings.Join(xdefs, ", ")))
		names, newv := list("", "NEW")
		_, oldv := list("", "OLD")
		xn, _ := list("x", "OLD")
		ins := func(op, vals, cols string) string {
			return fmt.Sprintf(`INSERT INTO %s ("IBMSNAP_COMMITSEQ", "IBMSNAP_INTENTSEQ", "IBMSNAP_OPERATION", "IBMSNAP_LOGMARKER", %s)
				VALUES (decode(cs, 'hex'), decode(lpad(to_hex(nextval('%s_i')), 20, '0'), 'hex'), '%s', clock_timestamp() AT TIME ZONE 'UTC', %s);`,
				e.change(), cols, e.base, op, vals)
		}
		fn = fmt.Sprintf(`
		DECLARE cs text;
		BEGIN
		  cs := current_setting('ct.cs_%[1]s', true);
		  IF cs IS NULL OR cs = '' THEN
		    PERFORM pg_advisory_xact_lock(%[2]d);
		    cs := lpad(to_hex(nextval('%[1]s_s')), 20, '0');
		    PERFORM set_config('ct.cs_%[1]s', cs, true);
		  END IF;
		  IF TG_OP = 'INSERT' THEN
		    %[3]s
		  ELSIF TG_OP = 'UPDATE' THEN
		    IF OLD.id <> NEW.id THEN
		      %[4]s
		      %[3]s
		    ELSE
		      %[5]s
		    END IF;
		  ELSE
		    %[4]s
		  END IF;
		  RETURN NULL;
		END`, e.base, e.lockKey(),
			ins("I", newv, names),
			ins("D", oldv, names),
			ins("U", newv+", "+oldv, names+", "+xn))
	}
	e.exec(fmt.Sprintf(`CREATE OR REPLACE FUNCTION %s_f() RETURNS trigger LANGUAGE plpgsql AS $f$%s$f$`, e.base, fn))
	e.exec(fmt.Sprintf(`DROP TRIGGER IF EXISTS %[1]s_t ON %[1]s`, e.base))
	e.exec(fmt.Sprintf(`CREATE TRIGGER %[1]s_t AFTER INSERT OR UPDATE OR DELETE ON %[1]s FOR EACH ROW EXECUTE FUNCTION %[1]s_f()`, e.base))
}

// create makes the base table with rows, then the change table and trigger.
// The rows exist before the trigger does, so they are in the base table only.
func (e *ctLive) create(rows int) {
	e.exec(fmt.Sprintf(`CREATE TABLE %s (id bigint PRIMARY KEY, customer text, amount bigint)`, e.base))
	if rows > 0 {
		e.exec(fmt.Sprintf(`INSERT INTO %s SELECT g, 'cust' || g, g * 10 FROM generate_series(1, %d) g`, e.base, rows))
	}
	e.install()
	if e.v.kind == "db2" {
		// DB2 has MAX and MIN over a CHAR FOR BIT DATA; Postgres has none over
		// bytea, so the fixture supplies them.
		for _, q := range []string{
			`CREATE FUNCTION ct_bytea_max(a bytea, b bytea) RETURNS bytea LANGUAGE sql IMMUTABLE AS 'SELECT CASE WHEN a IS NULL OR b > a THEN b ELSE a END'`,
			`CREATE FUNCTION ct_bytea_min(a bytea, b bytea) RETURNS bytea LANGUAGE sql IMMUTABLE AS 'SELECT CASE WHEN a IS NULL OR b < a THEN b ELSE a END'`,
			`CREATE AGGREGATE max(bytea) (sfunc = ct_bytea_max, stype = bytea)`,
			`CREATE AGGREGATE min(bytea) (sfunc = ct_bytea_min, stype = bytea)`,
		} {
			_, _ = e.pg.Exec(context.Background(), q) // already there after the first test
		}
		e.exec(`CREATE SCHEMA IF NOT EXISTS asn`)
		e.exec(`CREATE TABLE IF NOT EXISTS asn.ibmsnap_register (source_owner varchar, source_table varchar, global_record char(1),
			phys_change_owner varchar, phys_change_table varchar, before_img_prefix varchar, state char(1), synchtime timestamp)`)
		e.exec(`INSERT INTO asn.ibmsnap_register VALUES ('public', $1, 'N', 'public', $2, 'X', 'A', now() AT TIME ZONE 'UTC')`, e.base, e.change())
		// The capture's heartbeat: SYNCHTIME advances while it runs.
		e.stopHB = make(chan struct{})
		go func(stop chan struct{}) {
			c, err := pgx.Connect(context.Background(), e.url)
			if err != nil {
				return
			}
			defer c.Close(context.Background())
			for {
				select {
				case <-stop:
					return
				case <-time.After(2 * time.Second):
					_, _ = c.Exec(context.Background(), `UPDATE asn.ibmsnap_register SET synchtime = now() AT TIME ZONE 'UTC' WHERE source_table = $1 AND state = 'A'`, e.base)
				}
			}
		}(e.stopHB)
	}
}

func (e *ctLive) source() contract.Source {
	s := contract.Source{Kind: "cdc", Connection: "pg", Driver: "changetable", Table: "public." + e.base, PollInterval: "100ms"}
	switch e.v.kind {
	case "generic":
		s.ChangeTable, s.Layout, s.OpColumn, s.SeqColumn, s.TxColumn, s.BeforePrefix = "public."+e.change(), "generic", "op", "seq", "tx", "x_"
		s.Ops = &contract.ChangeOps{Insert: []string{"I"}, Update: []string{"U"}, Delete: []string{"D"}}
	case "rows":
		s.ChangeTable, s.Layout, s.OpColumn, s.SeqColumn, s.TxColumn, s.OrderColumn, s.BeforeRow = "public."+e.change(), "generic", "op", "seq", "tx", "seq", true
		s.Ops = &contract.ChangeOps{Insert: []string{"I"}, Update: []string{"U"}, Delete: []string{"D"}, UpdateBefore: []string{"B"}}
	case "db2":
		s.Layout = "db2-sqlrep" // the CD table and the before-image prefix come from the register
	}
	return s
}

func (e *ctLive) doc(load contract.Load) *contract.Document {
	d := &contract.Document{Version: "1.9", Pipeline: contract.Pipeline{
		Name: "ct_" + e.base,
		Blocks: []contract.Block{{
			Name:   "src",
			Source: e.source(),
			Columns: []contract.Column{
				{Name: "id", Type: "bigint", Keep: true},
				{Name: "customer", Type: "string", Keep: true, Transform: &contract.Transform{Fn: "upper"}},
				{Name: "amount", Type: "bigint", Keep: true},
			}}},
		Targets: []contract.Target{{Block: "src", Format: "iceberg", Catalog: "lake", Table: "cdc." + e.base, Load: load}},
	}}
	if err := d.Validate(); err != nil {
		e.t.Fatalf("the document is invalid: %v", err)
	}
	return d
}

func (e *ctLive) serve(doc *contract.Document, tune func(*CDCOptions)) *served {
	e.t.Helper()
	return serveDoc(e.t, doc, runner.Options{Connections: e.conns, Catalogs: e.cats}, tune)
}

func serveDoc(t *testing.T, doc *contract.Document, o runner.Options, tune func(*CDCOptions)) *served {
	t.Helper()
	addr := ctFreeAddr()
	ctx, cancel := context.WithCancel(context.Background())
	ready := make(chan struct{})
	opts := CDCOptions{Options: o, Batch: cdc.BatchOptions{MaxRows: 10_000, MaxWait: 200 * time.Millisecond}, Listen: addr, Ready: ready}
	if tune != nil {
		tune(&opts)
	}
	s := &served{cancel: cancel, done: make(chan error, 1), addr: addr}
	go func() { s.done <- Serve(ctx, doc, opts) }()
	select {
	case <-ready:
	case err := <-s.done:
		t.Fatalf("serve ended before it was ready: %v", err)
	case <-time.After(5 * time.Minute):
		t.Fatal("serve not ready")
	}
	t.Cleanup(cancel)
	return s
}

func (e *ctLive) src() map[int64]string {
	rows, err := e.pg.Query(context.Background(), fmt.Sprintf(`SELECT id, upper(customer), amount FROM %s`, e.base))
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

func (e *ctLive) lake() (map[int64]string, error) {
	f, _, err := sources.Read(contract.Source{Kind: "iceberg", Catalog: "lake", Table: "cdc." + e.base},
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

func (e *ctLive) waitEqual(timeout time.Duration) {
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

// writers runs concurrent inserts, updates, key changes, deletes and rolled
// back transactions until stopped.
func (e *ctLive) writers(n int, stop <-chan struct{}, wg *sync.WaitGroup) {
	for w := 0; w < n; w++ {
		wg.Add(1)
		go func(w int) {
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
				k := int64(i*n + w)
				lo := 1 + k*7%190_000
				stmts := []string{
					fmt.Sprintf(`INSERT INTO %s VALUES (%d, 'new%d', %d)`, e.base, 1_000_000+k, k, k),
					fmt.Sprintf(`UPDATE %s SET amount = amount + 1, customer = 'upd' || id WHERE id BETWEEN %d AND %d`, e.base, lo, lo+20),
					fmt.Sprintf(`DELETE FROM %s WHERE id = %d`, e.base, 100_000+k),
				}
				if k%5 == 0 {
					// A key change: the row moves to a new id.
					stmts = append(stmts, fmt.Sprintf(`UPDATE %s SET id = %d WHERE id = %d`, e.base, 5_000_000+k, 195_000+k%4000))
				}
				for _, q := range stmts {
					if _, err := conn.Exec(context.Background(), q); err != nil {
						return
					}
				}
				if k%7 == 0 { // a rolled back transaction leaves a gap in the sequence
					if tx, err := conn.Begin(context.Background()); err == nil {
						_, _ = tx.Exec(context.Background(), fmt.Sprintf(`INSERT INTO %s VALUES (%d, 'rolled', 1)`, e.base, 9_000_000+k))
						_ = tx.Rollback(context.Background())
					}
				}
				time.Sleep(5 * time.Millisecond)
			}
		}(w)
	}
}

func ctEach(t *testing.T, vs []ctVariant, f func(t *testing.T, v ctVariant)) {
	for _, v := range vs {
		t.Run(v.name, func(t *testing.T) { f(t, v) })
	}
}

// A 200k-row table is snapshotted while it is written to; the target equals
// the source exactly afterwards. Key changes, deletes and rolled back
// transactions are in the mix.
func TestLiveCTSnapshotThenStreamHasNoGapAndNoDuplicate(t *testing.T) {
	ctEach(t, []ctVariant{ctGeneric, ctDB2}, func(t *testing.T, v ctVariant) {
		e := newCTLive(t, "snap", v)
		e.create(200_000)
		stop := make(chan struct{})
		var wg sync.WaitGroup
		e.writers(2, stop, &wg)
		time.Sleep(300 * time.Millisecond)
		s := e.serve(e.doc(replaceLoad("merge-on-read")), nil)
		time.Sleep(3 * time.Second)
		close(stop)
		wg.Wait()
		e.exec(fmt.Sprintf(`INSERT INTO %s VALUES (2000000, 'last', 1)`, e.base))
		e.waitEqual(3 * time.Minute)
		eventually(t, 60*time.Second, "caught up", func() bool { r := s.report(t); return r.CaughtUp && r.State == "streaming" })
		r := s.report(t)
		t.Logf("%s: snapshot rows %d, %d changes in %d batches, lag %d %s, p50 %dms p99 %dms",
			v.name, r.SnapshotRows, r.Changes, r.Batches, r.Lag, r.LagUnit, r.LatencyP50Ms, r.LatencyP99Ms)
		if r.SnapshotRows < 200_000 {
			t.Errorf("snapshot rows = %d", r.SnapshotRows)
		}
		if err := s.stop(); err != nil {
			t.Fatal(err)
		}
	})
}

// Updates written as two rows (an old image, then a new one) are one change
// each, including the ones that move a key.
func TestLiveCTUpdatesAsTwoRows(t *testing.T) {
	e := newCTLive(t, "rows", ctRows)
	e.create(2000)
	s := e.serve(e.doc(replaceLoad("")), nil)
	e.exec(fmt.Sprintf(`UPDATE %s SET amount = amount + 1 WHERE id <= 500`, e.base))
	e.exec(fmt.Sprintf(`UPDATE %s SET id = id + 100000 WHERE id BETWEEN 600 AND 700`, e.base))
	e.exec(fmt.Sprintf(`DELETE FROM %s WHERE id > 1900`, e.base))
	e.exec(fmt.Sprintf(`INSERT INTO %s VALUES (5000, 'x', 1)`, e.base))
	e.waitEqual(2 * time.Minute)
	_ = s.stop()
}

// A multi-statement transaction is grouped by the transaction column into one
// batch and one commit, though its rows carry different sequence values.
func TestLiveCTATransactionLandsInOneBatch(t *testing.T) {
	ctEach(t, []ctVariant{ctGeneric, ctDB2}, func(t *testing.T, v ctVariant) {
		e := newCTLive(t, "tx", v)
		e.create(100)
		s := e.serve(e.doc(replaceLoad("")), func(o *CDCOptions) { o.Batch = cdc.BatchOptions{MaxRows: 1, MaxWait: 50 * time.Millisecond} })
		e.waitEqual(60 * time.Second)
		time.Sleep(2 * time.Second)
		before := s.report(t)
		conn, _ := pgx.Connect(context.Background(), e.url)
		defer conn.Close(context.Background())
		tx, _ := conn.Begin(context.Background())
		for i := 0; i < 5; i++ {
			if _, err := tx.Exec(context.Background(), fmt.Sprintf(`INSERT INTO %s SELECT g, 'tx', 1 FROM generate_series(%d, %d) g`, e.base, 1000+i*200, 1000+i*200+199)); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := tx.Exec(context.Background(), fmt.Sprintf(`UPDATE %s SET amount = 2 WHERE id >= 1000`, e.base)); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(context.Background()); err != nil {
			t.Fatal(err)
		}
		e.waitEqual(60 * time.Second)
		after := s.report(t)
		if after.Batches-before.Batches != 1 || after.Transactions-before.Transactions != 1 || after.Changes-before.Changes != 2000 {
			t.Errorf("batches %d, transactions %d, changes %d; want 1, 1, 2000",
				after.Batches-before.Batches, after.Transactions-before.Transactions, after.Changes-before.Changes)
		}
	})
}

// kill -9 of the serve subprocess mid-stream with writes continuing.
func TestLiveCTKill9ResumesFromTheCommittedOffset(t *testing.T) {
	ctEach(t, []ctVariant{ctGeneric, ctDB2}, func(t *testing.T, v ctVariant) {
		e := newCTLive(t, "kill", v)
		e.create(20_000)
		bin := buildBinary(t, e.dir)
		doc := e.doc(replaceLoad(""))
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
		time.Sleep(2 * time.Second) // writes continue while nothing runs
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
	})
}

func (e *ctLive) writeFiles(t *testing.T, doc *contract.Document) files {
	t.Helper()
	f := files{doc: e.dir + "/doc.json", conns: e.dir + "/connections.json", cats: e.dir + "/catalogs.json", addr: ctFreeAddr()}
	raw, _ := json.Marshal(doc)
	_ = os.WriteFile(f.doc, raw, 0o644)
	raw, _ = json.Marshal(map[string]any{"connections": map[string]any{"pg": map[string]any{"url": e.url, "driver": "postgres"}}})
	_ = os.WriteFile(f.conns, raw, 0o644)
	raw, _ = json.Marshal(e.cats)
	_ = os.WriteFile(f.cats, raw, 0o644)
	return f
}

// A column added to the change table and the base table reaches the target as
// a nullable column; one that onNewColumn ignore leaves out does not; a
// projected column that is dropped stops the stream; a type change too.
func TestLiveCTSchemaChanges(t *testing.T) {
	e := newCTLive(t, "ddl", ctGeneric)
	e.create(50)
	s := e.serve(e.doc(replaceLoad("")), nil)
	e.waitEqual(60 * time.Second)

	e.exec(fmt.Sprintf(`ALTER TABLE %s ADD COLUMN note text`, e.base))
	e.exec(fmt.Sprintf(`ALTER TABLE %s ADD COLUMN note text, ADD COLUMN x_note text`, e.change()))
	e.install("note")
	e.exec(fmt.Sprintf(`INSERT INTO %s VALUES (1000, 'new', 7, 'hello')`, e.base))
	e.exec(fmt.Sprintf(`UPDATE %s SET note = 'old row' WHERE id = 5`, e.base))
	eventually(t, 90*time.Second, "the added column in the target", func() bool {
		f, _, err := sources.Read(contract.Source{Kind: "iceberg", Catalog: "lake", Table: "cdc." + e.base},
			[]contract.Column{{Name: "id", Type: "bigint"}, {Name: "note", Type: "string"}}, nil, e.cats)
		if err != nil || f.Index("note") < 0 {
			t.Logf("read: %v", err)
			return false
		}
		got := map[int64]string{}
		for r := 0; r < f.NumRows(); r++ {
			if v := f.At(r, f.Index("note")); !v.Null {
				got[f.At(r, f.Index("id")).I] = v.S
			}
		}
		t.Logf("notes: %v", got)
		return len(got) == 2 && got[1000] == "hello" && got[5] == "old row"
	})
	e.waitEqual(60 * time.Second)

	// A projected column dropped from the change table stops the stream.
	e.exec(fmt.Sprintf(`DROP TRIGGER %[1]s_t ON %[1]s`, e.base))
	e.exec(fmt.Sprintf(`ALTER TABLE %s DROP COLUMN amount, DROP COLUMN x_amount`, e.change()))
	select {
	case err := <-s.done:
		if cdc.CodeOf(err) != cdc.ErrColumnDropped {
			t.Fatalf("stopped with %v, want the typed code", err)
		}
		t.Logf("stopped: %v", err)
	case <-time.After(2 * time.Minute):
		t.Fatal("a dropped projected column did not stop the stream")
	}
}

func TestLiveCTIgnoredNewColumnAndTypeChange(t *testing.T) {
	e := newCTLive(t, "ign", ctGeneric)
	e.create(20)
	doc := e.doc(replaceLoad(""))
	doc.Pipeline.Blocks[0].Source.OnNewColumn = "ignore"
	s := e.serve(doc, nil)
	e.waitEqual(60 * time.Second)
	e.exec(fmt.Sprintf(`ALTER TABLE %s ADD COLUMN note text`, e.base))
	e.exec(fmt.Sprintf(`ALTER TABLE %s ADD COLUMN note text, ADD COLUMN x_note text`, e.change()))
	e.install("note")
	e.exec(fmt.Sprintf(`INSERT INTO %s VALUES (1000, 'new', 7, 'hello')`, e.base))
	e.waitEqual(60 * time.Second)
	f, _, err := sources.Read(contract.Source{Kind: "iceberg", Catalog: "lake", Table: "cdc." + e.base}, []contract.Column{{Name: "id", Type: "bigint"}}, nil, e.cats)
	if err != nil || f.Index("note") >= 0 {
		t.Errorf("an ignored column is in the target: %v", err)
	}
	// A type change stops the stream with a typed error.
	e.exec(fmt.Sprintf(`DROP TRIGGER %[1]s_t ON %[1]s`, e.base))
	e.exec(fmt.Sprintf(`ALTER TABLE %s ALTER COLUMN customer TYPE varchar(40)`, e.change()))
	select {
	case err := <-s.done:
		if cdc.CodeOf(err) != cdc.ErrTypeChanged {
			t.Fatalf("stopped with %v, want the typed code", err)
		}
	case <-time.After(2 * time.Minute):
		t.Fatal("a type change did not stop the stream")
	}
}

// An offset whose following rows were pruned is refused, not skipped.
func TestLiveCTPrunedOffsetIsRefused(t *testing.T) {
	e := newCTLive(t, "ret", ctGeneric)
	e.create(100)
	s := e.serve(e.doc(replaceLoad("")), nil)
	e.exec(fmt.Sprintf(`UPDATE %s SET amount = amount + 1`, e.base))
	e.waitEqual(60 * time.Second)
	if err := s.stop(); err != nil {
		t.Fatal(err)
	}
	// Changes the stopped stream never sees, then a purge that removes them and
	// everything older.
	e.exec(fmt.Sprintf(`UPDATE %s SET amount = amount + 1`, e.base))
	e.exec(fmt.Sprintf(`UPDATE %s SET amount = amount + 1`, e.base))
	e.exec(fmt.Sprintf(`DELETE FROM %s WHERE seq <= (SELECT max(seq) - 50 FROM %s)`, e.change(), e.change()))
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	err := Serve(ctx, e.doc(replaceLoad("")), CDCOptions{Options: runner.Options{Connections: e.conns, Catalogs: e.cats}})
	if cdc.CodeOf(err) != cdc.ErrPositionUnavailable {
		t.Fatalf("%v", err)
	}
	t.Logf("refused: %v", err)
}

// A historized target keeps closed and open versions.
func TestLiveCTHistorizedTarget(t *testing.T) {
	e := newCTLive(t, "hist", ctGeneric)
	e.exec(fmt.Sprintf(`CREATE TABLE %s (id bigint PRIMARY KEY, customer text, amount bigint)`, e.base))
	e.install()
	e.exec(fmt.Sprintf(`INSERT INTO %s VALUES (1, 'ann', 10), (2, 'bob', 20), (3, 'cy', 30)`, e.base))
	doc := e.doc(contract.Load{Mode: "scd2", Keys: []string{"id"}, TrackedColumns: []string{"customer", "amount"},
		EffectiveFrom: "_cdc_ts", DeletedFlag: "is_deleted",
		Deletes: &contract.Deletes{DetectedBy: "operation", OperationColumn: "_cdc_op", Codes: []string{"D"}}})
	s := e.serve(doc, nil)
	step := func(q string) { e.exec(fmt.Sprintf(q, e.base)); time.Sleep(700 * time.Millisecond) }
	step(`UPDATE %s SET amount = 11 WHERE id = 1`)
	step(`UPDATE %s SET customer = 'robert' WHERE id = 2`)
	step(`DELETE FROM %s WHERE id = 3`)
	step(`UPDATE %s SET amount = 12 WHERE id = 1`)
	var got []string
	eventually(t, 60*time.Second, "versions", func() bool {
		f, _, err := sources.Read(contract.Source{Kind: "iceberg", Catalog: "lake", Table: "cdc." + e.base},
			[]contract.Column{{Name: "id", Type: "bigint"}, {Name: "customer", Type: "string"}, {Name: "amount", Type: "bigint"},
				{Name: "is_current", Type: "boolean"}, {Name: "is_deleted", Type: "boolean"}}, nil, e.cats)
		if err != nil {
			return false
		}
		got = nil
		for r := 0; r < f.NumRows(); r++ {
			got = append(got, fmt.Sprintf("%d/%s/%d/current=%v/deleted=%v", f.At(r, 0).I, f.At(r, 1).S, f.At(r, 2).I, f.At(r, 3).B, f.At(r, 4).B))
		}
		return len(got) >= 6
	})
	have := map[string]bool{}
	for _, g := range got {
		have[g] = true
	}
	for _, w := range []string{"1/ANN/10/current=false/deleted=false", "1/ANN/11/current=false/deleted=false", "1/ANN/12/current=true/deleted=false",
		"2/BOB/20/current=false/deleted=false", "2/ROBERT/20/current=true/deleted=false", "3/CY/30/current=false/deleted=true"} {
		if !have[w] {
			t.Errorf("missing version %s\nhave %v", w, got)
		}
	}
	_ = s.stop()
}

// cdc status reads the offset and its unit from the target.
func TestLiveCTStatus(t *testing.T) {
	e := newCTLive(t, "stat", ctGeneric)
	e.create(30)
	s := e.serve(e.doc(replaceLoad("")), nil)
	e.exec(fmt.Sprintf(`UPDATE %s SET amount = amount + 1`, e.base))
	e.waitEqual(60 * time.Second)
	eventually(t, 30*time.Second, "caught up", func() bool { return s.report(t).CaughtUp })
	_ = s.stop()
	st, err := CDCStatus(context.Background(), e.doc(replaceLoad("")), runner.Options{Catalogs: e.cats})
	if err != nil || len(st) != 1 {
		t.Fatalf("status: %v %v", st, err)
	}
	if !strings.HasPrefix(st[0].Offset, "changetable:") || st[0].LagUnit != "rows" || st[0].Driver != "changetable" {
		t.Errorf("status = %+v", st[0])
	}
	t.Logf("status: offset %s, unit %s, rows %s", st[0].Offset, st[0].LagUnit, st[0].Rows)
}

// The DB2 layout's register checks refuse with what to run.
func TestLiveCTDB2RegisterRefusals(t *testing.T) {
	e := newCTLive(t, "reg", ctDB2)
	e.create(10)
	run := func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		return Serve(ctx, e.doc(replaceLoad("")), CDCOptions{Options: runner.Options{Connections: e.conns, Catalogs: e.cats}})
	}
	close(e.stopHB)
	e.stopHB = nil
	e.exec(`UPDATE asn.ibmsnap_register SET state = 'I' WHERE source_table = $1`, e.base)
	if err := run(); cdc.CodeOf(err) != cdc.ErrCaptureNotRunning || !strings.Contains(err.Error(), "asncap") {
		t.Fatalf("inactive: %v", err)
	} else {
		t.Logf("refused: %v", err)
	}
	e.exec(`UPDATE asn.ibmsnap_register SET state = 'A', synchtime = now() AT TIME ZONE 'UTC' - interval '2 hours' WHERE source_table = $1`, e.base)
	if err := run(); cdc.CodeOf(err) != cdc.ErrCaptureNotRunning {
		t.Fatalf("stale: %v", err)
	}
	e.exec(`DELETE FROM asn.ibmsnap_register WHERE source_table = $1`, e.base)
	if err := run(); cdc.CodeOf(err) != cdc.ErrNotRegistered || !strings.Contains(err.Error(), "REGISTRATION") {
		t.Fatalf("unregistered: %v", err)
	} else {
		t.Logf("refused: %v", err)
	}
	// A declared column the change table lacks.
	e.exec(`INSERT INTO asn.ibmsnap_register VALUES ('public', $1, 'N', 'public', $2, 'X', 'A', now() AT TIME ZONE 'UTC')`, e.base, e.change())
	doc := e.doc(replaceLoad(""))
	doc.Pipeline.Blocks[0].Columns = append(doc.Pipeline.Blocks[0].Columns, contract.Column{Name: "nosuch", Type: "string", Keep: true})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := Serve(ctx, doc, CDCOptions{Options: runner.Options{Connections: e.conns, Catalogs: e.cats}}); cdc.CodeOf(err) != cdc.ErrColumnNotFound {
		t.Fatalf("missing column: %v", err)
	} else {
		t.Logf("refused: %v", err)
	}
}

func ctFreeAddr() string {
	l, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := l.Addr().String()
	l.Close()
	return addr
}
