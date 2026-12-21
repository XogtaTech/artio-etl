package deliver

// Live deliveries, each against a server an environment variable names; every
// test skips when its variable is unset.
//
//	ARTIO_DELIVER_PG_URL      postgres://user:pw@host:port/db
//	ARTIO_DELIVER_MSSQL_URL   sqlserver://sa:pw@host:port?database=settle&encrypt=disable
//	ARTIO_DELIVER_ORACLE_URL  oracle://user:pw@host:port/FREEPDB1
//	ARTIO_DELIVER_KAFKA_BROKERS host:port
//	ARTIO_DELIVER_SFTP_URL    sftp://user@host:port/upload
//	ARTIO_DELIVER_SFTP_PASSWORD, ARTIO_DELIVER_SFTP_KNOWN_HOSTS (the content of a known_hosts file)
//
// The SQL Server database needs READ_COMMITTED_SNAPSHOT ON: without it a
// reader of the table waits for the delivery's locks instead of seeing the
// table as it was, and the "invisible until committed" checks block.
// docs/DELIVER.md names the images they were run against.

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/sources"
)

func liveEnv(t *testing.T, name string) string {
	t.Helper()
	v := os.Getenv(name)
	if v == "" {
		t.Skipf("%s is not set", name)
	}
	return v
}

// liveFrame is n rows of (txn_id, card_number, amount, at), starting at id.
func liveFrame(id, n int) *frame.Frame {
	fields := []frame.Field{
		{Name: "txn_id", Kind: frame.KindInt},
		{Name: "card_number", Kind: frame.KindString},
		frame.DecimalField("amount", 12, 2),
		{Name: "at", Kind: frame.KindTimestamp},
	}
	f := frame.New(fields)
	at := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)
	for i := 0; i < n; i++ {
		_ = f.Append([]frame.Value{
			frame.Int(int64(id + i)),
			frame.Str(fmt.Sprintf("41111111111111%02d", id+i)),
			{Kind: frame.KindDecimal, I: int64(12345 + i), Scale: 2, Prec: 12},
			frame.Time(at.Add(time.Duration(i) * time.Minute)),
		})
	}
	return f
}

func failingStream(f *frame.Frame) frame.Stream {
	return func(yield func(*frame.Frame, error) bool) {
		if yield(f, nil) {
			yield(nil, errors.New("the vault refused part-way through"))
		}
	}
}

// --- databases --------------------------------------------------------------

type liveDB struct {
	url   string
	table string
	db    *sql.DB
}

func openLiveDB(t *testing.T, url, table string, setup ...string) *liveDB {
	t.Helper()
	driver, target, err := sources.DSN(contract.Connection{URL: url})
	if err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open(driver, target)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	_, _ = db.Exec("DROP TABLE " + table) // nosemgrep: go.lang.security.audit.database.string-formatted-query.string-formatted-query, go.lang.security.audit.sqli.gosql-sqli.gosql-sqli -- test code
	for _, q := range setup {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { _, _ = db.Exec("DROP TABLE " + table) }) // nosemgrep: go.lang.security.audit.database.string-formatted-query.string-formatted-query, go.lang.security.audit.sqli.gosql-sqli.gosql-sqli -- test code
	return &liveDB{url: url, table: table, db: db}
}

func (l *liveDB) count(t *testing.T) int {
	t.Helper()
	var n int
	if err := l.db.QueryRow("SELECT COUNT(*) FROM " + l.table).Scan(&n); err != nil { // nosemgrep: go.lang.security.audit.database.string-formatted-query.string-formatted-query -- test code
		t.Fatal(err)
	}
	return n
}

func (l *liveDB) target(mode string) (contract.Target, *contract.Connections) {
	return contract.Target{Block: "out", Deliver: &contract.Deliver{Connection: "db", Kind: contract.DeliverDatabase, Table: l.table, Mode: mode}},
		&contract.Connections{Connections: map[string]contract.Connection{"db": {URL: l.url}}}
}

// exerciseDatabase is the same proof for every dialect: rows are invisible to
// another session until the commit, a failed stream rolls everything back,
// replace swaps the table's rows in one transaction, and a block column the
// table lacks is refused before a row is sent.
func exerciseDatabase(t *testing.T, l *liveDB) {
	ctx := context.Background()

	t.Run("append is invisible until committed", func(t *testing.T) {
		tgt, conns := l.target("append")
		f := liveFrame(1, 3)
		st, err := Open(ctx, conns, 0, tgt, f.Fields, Run{RunID: "r1"})
		if err != nil {
			t.Fatal(err)
		}
		if err := st.Write(ctx, f.Fields, stream(f)); err != nil {
			t.Fatal(err)
		}
		if n := l.count(t); n != 0 {
			t.Fatalf("another session sees %d staged rows", n)
		}
		if err := st.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		if n := l.count(t); n != 3 {
			t.Fatalf("after commit: %d rows", n)
		}
		var amount string
		if err := l.db.QueryRow("SELECT CAST(amount AS VARCHAR(20)) FROM " + l.table + " WHERE txn_id = 2").Scan(&amount); err != nil { // nosemgrep: go.lang.security.audit.database.string-formatted-query.string-formatted-query -- test code
			t.Fatal(err)
		}
		if strings.TrimSpace(amount) != "123.46" {
			t.Fatalf("amount %q", amount)
		}
	})

	t.Run("a failed stream rolls back", func(t *testing.T) {
		tgt, conns := l.target("append")
		f := liveFrame(10, 2)
		st, err := Open(ctx, conns, 0, tgt, f.Fields, Run{RunID: "r2"})
		if err != nil {
			t.Fatal(err)
		}
		if err := st.Write(ctx, f.Fields, failingStream(f)); err == nil {
			t.Fatal("the stream's failure was swallowed")
		}
		st.Abort()
		if n := l.count(t); n != 3 {
			t.Fatalf("after the abort: %d rows, want the 3 committed before", n)
		}
	})

	t.Run("replace swaps the rows in one transaction", func(t *testing.T) {
		tgt, conns := l.target("replace")
		f := liveFrame(100, 2)
		st, err := Open(ctx, conns, 0, tgt, f.Fields, Run{RunID: "r3"})
		if err != nil {
			t.Fatal(err)
		}
		if err := st.Write(ctx, f.Fields, stream(f)); err != nil {
			t.Fatal(err)
		}
		if n := l.count(t); n != 3 {
			t.Fatalf("before the commit another session sees %d rows, want the old 3", n)
		}
		if err := st.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		var lo int
		if err := l.db.QueryRow("SELECT MIN(txn_id) FROM " + l.table).Scan(&lo); err != nil { // nosemgrep: go.lang.security.audit.database.string-formatted-query.string-formatted-query -- test code
			t.Fatal(err)
		}
		if n := l.count(t); n != 2 || lo != 100 {
			t.Fatalf("after replace: %d rows from %d", n, lo)
		}
	})

	t.Run("a replace that fails leaves the old rows", func(t *testing.T) {
		tgt, conns := l.target("replace")
		f := liveFrame(200, 2)
		st, err := Open(ctx, conns, 0, tgt, f.Fields, Run{RunID: "r4"})
		if err != nil {
			t.Fatal(err)
		}
		_ = st.Write(ctx, f.Fields, failingStream(f))
		st.Abort()
		if n := l.count(t); n != 2 {
			t.Fatalf("a failed replace left %d rows", n)
		}
	})

	t.Run("a column the table lacks is refused before a row is sent", func(t *testing.T) {
		tgt, conns := l.target("append")
		f := liveFrame(1, 1)
		fields := append(append([]frame.Field{}, f.Fields...), frame.Field{Name: "no_such_column", Kind: frame.KindString})
		_, err := Open(ctx, conns, 0, tgt, fields, Run{RunID: "r5"})
		var de *Error
		if !errors.As(err, &de) || de.Code != CodeRefused || !strings.Contains(err.Error(), "no_such_column") {
			t.Fatalf("%v", err)
		}
	})
}

func TestLiveDeliverPostgres(t *testing.T) {
	url := liveEnv(t, "ARTIO_DELIVER_PG_URL")
	l := openLiveDB(t, url, "settlement.chargebacks", "CREATE SCHEMA IF NOT EXISTS settlement", `CREATE TABLE settlement.chargebacks (
		txn_id bigint, card_number text, amount numeric(12,2), at timestamptz, loaded_at timestamptz DEFAULT now())`)
	exerciseDatabase(t, l)
}

// lostCommitProxy forwards a Postgres connection, and once the client sends
// COMMIT it lets the server have it and then drops the connection instead
// of passing back the answer: the destination committed, the run never
// heard.
func lostCommitProxy(t *testing.T, upstream string) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			s, err := net.Dial("tcp", upstream)
			if err != nil {
				c.Close()
				continue
			}
			var drop atomic.Bool
			go func() {
				buf := make([]byte, 64<<10)
				for {
					n, err := c.Read(buf)
					if n > 0 {
						if bytes.Contains(bytes.ToLower(buf[:n]), []byte("commit\x00")) {
							drop.Store(true)
						}
						if _, werr := s.Write(buf[:n]); werr != nil {
							return
						}
					}
					if err != nil {
						s.Close()
						return
					}
				}
			}()
			go func() {
				buf := make([]byte, 64<<10)
				for {
					n, err := s.Read(buf)
					if n > 0 && drop.Load() {
						// The server answered the COMMIT; the client never
						// hears it.
						c.Close()
						s.Close()
						return
					}
					if n > 0 {
						if _, werr := c.Write(buf[:n]); werr != nil {
							return
						}
					}
					if err != nil {
						c.Close()
						return
					}
				}
			}()
		}
	}()
	return ln.Addr().String()
}

// A commit the database accepted, whose answer was lost: the rows are
// there, and the delivery says commit_unknown, never aborted, and is not
// retryable, so nothing runs it again blindly.
func TestLivePostgresCommitWhoseAnswerIsLostIsUnknown(t *testing.T) {
	raw := liveEnv(t, "ARTIO_DELIVER_PG_URL")
	l := openLiveDB(t, raw, "settlement.lost_commit", "CREATE SCHEMA IF NOT EXISTS settlement",
		`CREATE TABLE settlement.lost_commit (txn_id bigint, card_number text, amount numeric(12,2), at timestamptz)`)
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	u.Host = lostCommitProxy(t, u.Host)
	q := u.Query()
	q.Set("sslmode", "disable")
	u.RawQuery = q.Encode()
	ctx := context.Background()
	tgt := contract.Target{Block: "out", Deliver: &contract.Deliver{Connection: "db", Kind: contract.DeliverDatabase, Table: l.table, Mode: "append"}}
	conns := &contract.Connections{Connections: map[string]contract.Connection{"db": {URL: u.String()}}}
	f := liveFrame(1, 3)
	st, err := Open(ctx, conns, 0, tgt, f.Fields, Run{Pipeline: "p", RunID: "lost"})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Write(ctx, f.Fields, stream(f)); err != nil {
		t.Fatal(err)
	}
	err = st.Commit(ctx)
	var de *Error
	if !errors.As(err, &de) || de.Code != CodeCommitUnknown || de.Retryable() || !strings.Contains(err.Error(), "p/lost/0") {
		t.Fatalf("%v", err)
	}
	st.Abort()
	if r := st.Result(); r.Status != StatusCommitUnknown || r.DeliveryID != "p/lost/0" {
		t.Fatalf("%+v", r)
	}
	// The destination did take it: the outcome really was unknown to the run.
	deadline := time.Now().Add(10 * time.Second)
	for l.count(t) != 3 {
		if time.Now().After(deadline) {
			t.Fatalf("the destination holds %d rows; the proxy did not let the commit through", l.count(t))
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func TestLiveDeliverSQLServer(t *testing.T) {
	url := liveEnv(t, "ARTIO_DELIVER_MSSQL_URL")
	l := openLiveDB(t, url, "dbo.chargebacks", `CREATE TABLE dbo.chargebacks (
		txn_id bigint, card_number varchar(19), amount decimal(12,2), at datetime2, loaded_at datetime2 DEFAULT SYSUTCDATETIME())`)
	exerciseDatabase(t, l)
}

func TestLiveDeliverOracle(t *testing.T) {
	url := liveEnv(t, "ARTIO_DELIVER_ORACLE_URL")
	l := openLiveDB(t, url, "chargebacks", `CREATE TABLE chargebacks (
		txn_id NUMBER(19), card_number VARCHAR2(19), amount NUMBER(12,2), at TIMESTAMP, loaded_at TIMESTAMP DEFAULT SYSTIMESTAMP)`)
	exerciseDatabase(t, l)
}

// --- kafka ------------------------------------------------------------------

func TestLiveDeliverKafkaAbortedIsInvisibleToReadCommitted(t *testing.T) {
	brokers := liveEnv(t, "ARTIO_DELIVER_KAFKA_BROKERS")
	ctx := context.Background()
	topic := fmt.Sprintf("artio_deliver_%d", time.Now().UnixNano())
	conns := &contract.Connections{Connections: map[string]contract.Connection{
		"k": {Driver: "kafka", Properties: map[string]string{"brokers": brokers}},
	}}
	tgt := contract.Target{Block: "out", Deliver: &contract.Deliver{Connection: "k", Kind: contract.DeliverKafka, Topic: topic, Key: "txn_id"}}

	// A topic that does not exist is refused when the delivery opens.
	if _, err := Open(ctx, conns, 0, tgt, nil, Run{Pipeline: "live", RunID: "0"}); err == nil || !strings.Contains(err.Error(), "does not exist") {
		t.Fatalf("a missing topic: %v", err)
	}
	createTopic(t, brokers, topic)

	// An aborted delivery: its records reach the log, marked aborted.
	f := liveFrame(1, 3)
	st, err := Open(ctx, conns, 0, tgt, f.Fields, Run{Pipeline: "live", RunID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Write(ctx, f.Fields, stream(f)); err != nil {
		t.Fatal(err)
	}
	st.Abort()

	// A failed stream: aborted as well.
	st, err = Open(ctx, conns, 0, tgt, f.Fields, Run{Pipeline: "live", RunID: "b"})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Write(ctx, f.Fields, failingStream(liveFrame(20, 2))); err == nil {
		t.Fatal("the stream's failure was swallowed")
	}
	st.Abort()

	// A committed one.
	g := liveFrame(100, 2)
	st, err = Open(ctx, conns, 0, tgt, g.Fields, Run{Pipeline: "live", RunID: "c"})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Write(ctx, g.Fields, stream(g)); err != nil {
		t.Fatal(err)
	}
	if err := st.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if st.Result().TransactionalID != "artio-etl/live/"+topic {
		t.Fatalf("transactional id %s", st.Result().TransactionalID)
	}

	committed := consume(t, brokers, topic, kgo.ReadCommitted(), 2)
	if len(committed) != 2 {
		t.Fatalf("read_committed sees %d records, want the 2 committed", len(committed))
	}
	for _, r := range committed {
		if !strings.Contains(string(r.Value), `"txn_id":10`) || !strings.HasPrefix(string(r.Key), "10") {
			t.Fatalf("an aborted record is visible: key %s value %s", r.Key, r.Value)
		}
	}
	// The aborted records are in the log: a read_uncommitted consumer sees
	// them, which is what makes the read_committed answer a proof.
	if all := consume(t, brokers, topic, kgo.ReadUncommitted(), 5); len(all) < 5 {
		t.Fatalf("read_uncommitted sees %d records; the aborted ones never reached the log", len(all))
	}
}

// A producer that never finished (a run that died with its transaction open)
// is fenced by the next run under the same transactional id: the broker
// aborts what it left, and it can no longer commit.
func TestLiveDeliverKafkaNextRunFencesAnUnfinishedOne(t *testing.T) {
	brokers := liveEnv(t, "ARTIO_DELIVER_KAFKA_BROKERS")
	ctx := context.Background()
	topic := fmt.Sprintf("artio_fence_%d", time.Now().UnixNano())
	createTopic(t, brokers, topic)
	conns := &contract.Connections{Connections: map[string]contract.Connection{
		"k": {Driver: "kafka", Properties: map[string]string{"brokers": brokers}},
	}}
	tgt := contract.Target{Block: "out", Deliver: &contract.Deliver{Connection: "k", Kind: contract.DeliverKafka, Topic: topic}}
	f := liveFrame(1, 3)
	dead, err := Open(ctx, conns, 0, tgt, f.Fields, Run{Pipeline: "live", RunID: "dead"})
	if err != nil {
		t.Fatal(err)
	}
	if err := dead.Write(ctx, f.Fields, stream(f)); err != nil {
		t.Fatal(err)
	}
	g := liveFrame(100, 2)
	next, err := Open(ctx, conns, 0, tgt, g.Fields, Run{Pipeline: "live", RunID: "next"})
	if err != nil {
		t.Fatal(err)
	}
	if err := next.Write(ctx, g.Fields, stream(g)); err != nil {
		t.Fatal(err)
	}
	if err := next.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := dead.Commit(ctx); err == nil {
		t.Fatal("a fenced producer committed")
	}
	got := consume(t, brokers, topic, kgo.ReadCommitted(), 2)
	if len(got) != 2 {
		t.Fatalf("read_committed sees %d records, want the next run's 2", len(got))
	}
}

func createTopic(t *testing.T, brokers, topic string) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	req := kmsg.NewPtrCreateTopicsRequest()
	rt := kmsg.NewCreateTopicsRequestTopic()
	rt.Topic, rt.NumPartitions, rt.ReplicationFactor = topic, 3, 1
	req.Topics = append(req.Topics, rt)
	resp, err := req.RequestWith(context.Background(), cl)
	if err != nil {
		t.Fatal(err)
	}
	if e := kerr.ErrorForCode(resp.Topics[0].ErrorCode); e != nil {
		t.Fatal(e)
	}
}

func consume(t *testing.T, brokers, topic string, iso kgo.IsolationLevel, want int) []*kgo.Record {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers), kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.FetchIsolationLevel(iso))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	var out []*kgo.Record
	deadline := time.Now().Add(20 * time.Second)
	quiet := time.Time{}
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		fs := cl.PollFetches(ctx)
		cancel()
		fs.EachRecord(func(r *kgo.Record) { out = append(out, r) })
		if len(out) >= want {
			// Wait a little longer for anything that should not be there.
			if quiet.IsZero() {
				quiet = time.Now().Add(3 * time.Second)
			} else if time.Now().After(quiet) {
				break
			}
		}
	}
	return out
}

// --- sftp -------------------------------------------------------------------

func sftpConns(t *testing.T, knownHosts string) *contract.Connections {
	return &contract.Connections{Connections: map[string]contract.Connection{"files": {
		Driver: "sftp", URL: liveEnv(t, "ARTIO_DELIVER_SFTP_URL"),
		Properties: map[string]string{"password": liveEnv(t, "ARTIO_DELIVER_SFTP_PASSWORD"), "known_hosts": knownHosts, "file_mode": "0640"},
	}}}
}

func TestLiveDeliverSFTP(t *testing.T) {
	known := liveEnv(t, "ARTIO_DELIVER_SFTP_KNOWN_HOSTS")
	conns := sftpConns(t, known)
	ctx := context.Background()
	dir := fmt.Sprintf("live-%d", time.Now().UnixNano())
	f := liveFrame(1, 3)
	store := func(st *Staged) *sftpStore { return st.sink.(*fileSink).store.(*sftpStore) }

	t.Run("staged under the partial name, renamed at commit", func(t *testing.T) {
		st, err := Open(ctx, conns, 0, fileTarget(dir+"/a.csv", "csv", "create"), f.Fields, Run{RunID: "r1"})
		if err != nil {
			t.Fatal(err)
		}
		if err := st.Write(ctx, f.Fields, stream(f)); err != nil {
			t.Fatal(err)
		}
		s := store(st)
		final := s.base + "/" + dir + "/a.csv"
		if ok, _ := s.exists(PartialName(final, "r1")); !ok {
			t.Fatal("no partial file before the commit")
		}
		if ok, _ := s.exists(final); ok {
			t.Fatal("the final name exists before the commit")
		}
		info, err := s.c.Stat(PartialName(final, "r1"))
		if err != nil || info.Mode().Perm() != 0o640 {
			t.Fatalf("partial mode: %v %v", info, err)
		}
		if err := st.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		check, err := Open(ctx, conns, 0, fileTarget(dir+"/a.csv", "csv", "replace"), nil, Run{RunID: "check"})
		if err != nil {
			t.Fatal(err)
		}
		defer check.Abort()
		cs := store(check)
		if ok, _ := cs.exists(PartialName(final, "r1")); ok {
			t.Fatal("the partial is still there after the commit")
		}
		fh, err := cs.c.Open(final)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(fh)
		fh.Close()
		if !strings.HasPrefix(string(b), "txn_id,card_number,amount,at\r\n1,4111111111111101,123.45,") {
			t.Fatalf("content %q", b)
		}
	})

	t.Run("create never clobbers, also at commit", func(t *testing.T) {
		if _, err := Open(ctx, conns, 0, fileTarget(dir+"/a.csv", "csv", "create"), f.Fields, Run{RunID: "r2"}); err == nil {
			t.Fatal("create over an existing file was opened")
		}
		st, err := Open(ctx, conns, 0, fileTarget(dir+"/b.csv", "csv", "create"), f.Fields, Run{RunID: "r3"})
		if err != nil {
			t.Fatal(err)
		}
		if err := st.Write(ctx, f.Fields, stream(f)); err != nil {
			t.Fatal(err)
		}
		// Someone else writes b.csv while the run is staging.
		s := store(st)
		final := s.base + "/" + dir + "/b.csv"
		w, err := s.c.Create(final)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = w.Write([]byte("theirs"))
		w.Close()
		err = st.Commit(ctx)
		var de *Error
		if !errors.As(err, &de) || de.Code != CodeRefused {
			t.Fatalf("commit over a file that appeared: %v", err)
		}
		check, _ := Open(ctx, conns, 0, fileTarget(dir+"/b.csv", "csv", "replace"), nil, Run{RunID: "check"})
		defer check.Abort()
		cs := store(check)
		fh, _ := cs.c.Open(final)
		b, _ := io.ReadAll(fh)
		fh.Close()
		if string(b) != "theirs" {
			t.Fatalf("the existing file was replaced: %q", b)
		}
		if ok, _ := cs.exists(PartialName(final, "r3")); ok {
			t.Fatal("the partial was left behind")
		}
	})

	t.Run("replace swaps atomically; an abort leaves the old file", func(t *testing.T) {
		g := liveFrame(50, 1)
		st, err := Open(ctx, conns, 0, fileTarget(dir+"/a.csv", "csv", "replace"), g.Fields, Run{RunID: "r4"})
		if err != nil {
			t.Fatal(err)
		}
		_ = st.Write(ctx, g.Fields, failingStream(g))
		st.Abort()
		st, err = Open(ctx, conns, 0, fileTarget(dir+"/a.csv", "csv", "replace"), g.Fields, Run{RunID: "r5"})
		if err != nil {
			t.Fatal(err)
		}
		s := store(st)
		final := s.base + "/" + dir + "/a.csv"
		if ok, _ := s.exists(PartialName(final, "r4")); ok {
			t.Fatal("the aborted partial was left behind")
		}
		if err := st.Write(ctx, g.Fields, stream(g)); err != nil {
			t.Fatal(err)
		}
		if err := st.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		check, _ := Open(ctx, conns, 0, fileTarget(dir+"/a.csv", "csv", "replace"), nil, Run{RunID: "check"})
		defer check.Abort()
		fh, _ := store(check).c.Open(final)
		b, _ := io.ReadAll(fh)
		fh.Close()
		if !strings.Contains(string(b), "\r\n50,") || strings.Contains(string(b), "\r\n1,") {
			t.Fatalf("replace content %q", b)
		}
	})

	t.Run("a host key known_hosts does not hold is refused", func(t *testing.T) {
		other := "[127.0.0.1]:1 ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIJdD7y3aLq454yWBdwLWbieU1ebz9/cu7/QEXn9OIeZJ\n"
		host := strings.Fields(known)[0]
		wrong := host + " ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIJdD7y3aLq454yWBdwLWbieU1ebz9/cu7/QEXn9OIeZJ\n"
		for name, kh := range map[string]string{"unknown host": other, "wrong key": wrong} {
			_, err := Open(ctx, sftpConns(t, kh), 0, fileTarget(dir+"/c.csv", "csv", "create"), nil, Run{RunID: "x"})
			var de *Error
			if !errors.As(err, &de) || de.Code != CodeRefused || !strings.Contains(err.Error(), "known_hosts") {
				t.Errorf("%s: %v", name, err)
			}
		}
	})
}

// Revealed columns over a plaintext broker connection are delivered, not
// refused: the broker's security is its owner's decision. The run's
// evidence records the transport and that the delivery carries revealed
// values.
func TestLiveDeliverKafkaRecordsAPlaintextTransport(t *testing.T) {
	brokers := liveEnv(t, "ARTIO_DELIVER_KAFKA_BROKERS")
	ctx := context.Background()
	topic := fmt.Sprintf("artio_deliver_plain_%d", time.Now().UnixNano())
	createTopic(t, brokers, topic)
	conns := &contract.Connections{Connections: map[string]contract.Connection{
		"k": {Driver: "kafka", Properties: map[string]string{"brokers": brokers, "tls": "false"}},
	}}
	tgt := contract.Target{Block: "out", Deliver: &contract.Deliver{Connection: "k", Kind: contract.DeliverKafka, Topic: topic}}
	f := liveFrame(1, 2)
	st, err := Open(ctx, conns, 0, tgt, f.Fields, Run{Pipeline: "live", RunID: "p", Revealed: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Write(ctx, f.Fields, stream(f)); err != nil {
		t.Fatal(err)
	}
	if err := st.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if r := st.Result(); r.Status != StatusCommitted || r.Transport != TransportPlaintext || !r.CarriesRevealed {
		t.Fatalf("%+v", r)
	}
}

// The transport of a database delivery is in its result: with sslmode unset
// (prefer), whatever the server agreed, and the setting it was read from.
func TestLivePostgresDeliveryRecordsItsTransport(t *testing.T) {
	raw := liveEnv(t, "ARTIO_DELIVER_PG_URL")
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	q.Del("sslmode")
	u.RawQuery = q.Encode()
	l := openLiveDB(t, u.String(), "settlement.transport_probe", "CREATE SCHEMA IF NOT EXISTS settlement",
		"CREATE TABLE settlement.transport_probe (txn_id bigint)")
	tgt, conns := l.target("append")
	st, err := Open(context.Background(), conns, 0, tgt, nil, Run{Pipeline: "p", RunID: "r", Revealed: true})
	if err != nil {
		t.Fatal(err)
	}
	r := st.Result()
	st.Abort()
	switch {
	case r.Transport == sources.TransportPlaintext && strings.Contains(r.TransportSetting, "declined"):
	case r.Transport == sources.TransportUnverified && strings.Contains(r.TransportSetting, "accepted"):
	default:
		t.Fatalf("transport %q, setting %q", r.Transport, r.TransportSetting)
	}
	if !strings.HasPrefix(r.TransportSetting, "sslmode=prefer") {
		t.Fatalf("setting %q", r.TransportSetting)
	}
}
