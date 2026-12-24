package cdcserve

// Live change-data-capture tests for the MySQL driver. They skip unless
// ARTIO_CDC_MYSQL_URL names a server running with
//
//	docker run -d -p 3307:3306 -e MYSQL_ROOT_PASSWORD=pw -e MYSQL_DATABASE=cdc mysql:8.4 \
//	    --binlog-format=ROW --binlog-row-image=FULL --gtid-mode=ON --enforce-gtid-consistency=ON \
//	    --binlog-row-metadata=FULL --server-id=1
//	ARTIO_CDC_MYSQL_URL=mysql://root:pw@127.0.0.1:3307/cdc go test ./internal/cdcserve -run LiveMySQL
//
// The user needs ALL on the database (SUPER/SYSTEM_VARIABLES_ADMIN for the
// tests that flip binlog_row_metadata, and RELOAD/BINLOG_ADMIN for the one that
// purges logs); root of the container has them.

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

	_ "github.com/go-sql-driver/mysql"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/sources"
)

type mlive struct {
	t     *testing.T
	url   string
	db    *sql.DB
	dir   string
	cats  sources.Catalogs
	conns *contract.Connections
	table string
}

func newMLive(t *testing.T, table string) *mlive {
	t.Helper()
	raw := os.Getenv("ARTIO_CDC_MYSQL_URL")
	if raw == "" {
		t.Skip("ARTIO_CDC_MYSQL_URL is not set")
	}
	db, err := sql.Open("mysql", mysqlDSN(raw))
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(8)
	dir := t.TempDir()
	if d := os.Getenv("ARTIO_CDC_SCRATCH"); d != "" {
		dir, _ = os.MkdirTemp(d, table)
	}
	_ = os.MkdirAll(filepath.Join(dir, "lake"), 0o755)
	e := &mlive{t: t, url: raw, db: db, dir: dir, table: table,
		cats:  sources.Catalogs{"lake": {Kind: "hadoop", Warehouse: filepath.Join(dir, "lake"), Access: "readwrite"}},
		conns: &contract.Connections{Connections: map[string]contract.Connection{"my": {URL: raw, Driver: "mysql"}}}}
	e.exec(`SET GLOBAL binlog_row_metadata = 'FULL'`)
	e.exec(fmt.Sprintf(`DROP TABLE IF EXISTS %s`, table))
	t.Cleanup(func() {
		_, _ = db.Exec(fmt.Sprintf(`DROP TABLE IF EXISTS %s`, table)) // nosemgrep: go.lang.security.audit.database.string-formatted-query.string-formatted-query, go.lang.security.audit.sqli.gosql-sqli.gosql-sqli -- test code
		_, _ = db.Exec(`SET GLOBAL binlog_row_metadata = 'FULL'`)
		db.Close()
		if os.Getenv("ARTIO_CDC_SCRATCH") != "" {
			os.RemoveAll(dir)
		}
	})
	return e
}

func mysqlDSN(raw string) string {
	u, _ := url.Parse(raw)
	pw, _ := u.User.Password()
	return u.User.Username() + ":" + pw + "@tcp(" + u.Host + ")/" + strings.Trim(u.Path, "/") +
		"?time_zone=%27%2B00%3A00%27&interpolateParams=true&maxAllowedPacket=0"
}

func (e *mlive) exec(q string, args ...any) {
	e.t.Helper()
	if _, err := e.db.Exec(q, args...); err != nil {
		e.t.Fatalf("%s: %v", q, err)
	}
}

// rowsSQL is "n, ..." for n in [a, b], through a recursive CTE.
func rowsSQL(a, b int64, cols string) string {
	return fmt.Sprintf(`SELECT %s FROM (WITH RECURSIVE s(n) AS (SELECT %d UNION ALL SELECT n+1 FROM s WHERE n < %d) SELECT n FROM s) x`, cols, a, b)
}

func (e *mlive) create(rows int) {
	e.exec(fmt.Sprintf(`CREATE TABLE %s (id bigint PRIMARY KEY, customer varchar(100), amount bigint) ENGINE=InnoDB`, e.table))
	if rows > 0 {
		e.insertRange(1, int64(rows), "n, CONCAT('cust', n), n * 10")
	}
}

func (e *mlive) insertRange(a, b int64, cols string) {
	e.t.Helper()
	ctx := context.Background()
	c, err := e.db.Conn(ctx)
	if err != nil {
		e.t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.ExecContext(ctx, `SET SESSION cte_max_recursion_depth = 10000000`); err != nil {
		e.t.Fatal(err)
	}
	for lo := a; lo <= b; lo += 50_000 {
		hi := min(lo+49_999, b)
		if _, err := c.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s `, e.table)+rowsSQL(lo, hi, cols)); err != nil {
			e.t.Fatal(err)
		}
	}
}

func (e *mlive) doc(load contract.Load) *contract.Document {
	return &contract.Document{Version: "1.9", Pipeline: contract.Pipeline{
		Name: "live_" + e.table,
		Blocks: []contract.Block{{
			Name:   "src",
			Source: contract.Source{Kind: "cdc", Connection: "my", Driver: "mysql", Table: "cdc." + e.table},
			Columns: []contract.Column{
				{Name: "id", Type: "bigint", Keep: true},
				{Name: "customer", Type: "string", Keep: true, Transform: &contract.Transform{Fn: "upper"}},
				{Name: "amount", Type: "bigint", Keep: true},
			}}},
		Targets: []contract.Target{{Block: "src", Format: "iceberg", Catalog: "lake", Table: "cdc." + e.table, Load: load}},
	}}
}

func (e *mlive) serve(doc *contract.Document, tune func(*CDCOptions)) *served {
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

func (e *mlive) src() map[int64]string {
	rows, err := e.db.Query(fmt.Sprintf(`SELECT id, UPPER(customer), amount FROM %s`, e.table)) // nosemgrep: go.lang.security.audit.database.string-formatted-query.string-formatted-query -- test code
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

func (e *mlive) lake() (map[int64]string, error) {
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

func (e *mlive) waitEqual(timeout time.Duration) {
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

func (e *mlive) committedOffset(t *testing.T) string {
	st, err := CDCStatus(context.Background(), e.doc(replaceLoad("")), runner.Options{Catalogs: e.cats})
	if err != nil || len(st) == 0 {
		t.Fatalf("status: %v", err)
	}
	return st[0].Offset
}

func TestLiveMySQLSnapshotThenStreamHasNoGapAndNoDuplicate(t *testing.T) {
	e := newMLive(t, "my_snap")
	e.create(200_000)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := 0; w < 3; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				n := int64(i)
				base := int64(1_000_000 + w*1_000_000)
				for _, s := range []string{
					fmt.Sprintf(`INSERT INTO %s VALUES (%d, 'new%d', %d)`, e.table, base+n, n, n),
					fmt.Sprintf(`UPDATE %s SET amount = amount + 1, customer = CONCAT('upd', id) WHERE id BETWEEN %d AND %d`, e.table, 1+(n*7+int64(w)*50_000)%190_000, 1+(n*7+int64(w)*50_000)%190_000+20),
					fmt.Sprintf(`DELETE FROM %s WHERE id = %d`, e.table, 100_000+int64(w)*20_000+n),
				} {
					if _, err := e.db.Exec(s); err != nil {
						return
					}
				}
				time.Sleep(5 * time.Millisecond)
			}
		}(w)
	}
	time.Sleep(300 * time.Millisecond)

	s := e.serve(e.doc(replaceLoad("merge-on-read")), nil)
	time.Sleep(3 * time.Second)
	close(stop)
	wg.Wait()
	e.exec(fmt.Sprintf(`INSERT INTO %s VALUES (9000000, 'last', 1)`, e.table))
	e.waitEqual(2 * time.Minute)
	eventually(t, 30*time.Second, "lag to reach zero", func() bool {
		r := s.report(t)
		return r.CaughtUp && r.Lag == 0 && r.State == "streaming"
	})
	r := s.report(t)
	t.Logf("snapshot rows %d, streamed %d changes in %d batches, lag %d (transactions), p50 %dms p99 %dms offset %s",
		r.SnapshotRows, r.Changes, r.Batches, r.Lag, r.LatencyP50Ms, r.LatencyP99Ms, r.Offset)
	if r.SnapshotRows < 200_000 || r.Changes == 0 {
		t.Errorf("snapshot rows %d changes %d", r.SnapshotRows, r.Changes)
	}
	if err := s.stop(); err != nil {
		t.Fatal(err)
	}
}

func TestLiveMySQLATransactionLandsAtomicallyInOneBatch(t *testing.T) {
	e := newMLive(t, "my_tx")
	e.create(100)
	s := e.serve(e.doc(replaceLoad("")), func(o *CDCOptions) {
		o.Batch = cdc.BatchOptions{MaxRows: 1, MaxWait: 50 * time.Millisecond}
	})
	e.waitEqual(30 * time.Second)
	// A non-matching transaction on another table must not count as ours.
	e.exec(`CREATE TABLE IF NOT EXISTS my_other (a int)`)
	e.exec(`INSERT INTO my_other VALUES (1)`)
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
	ctx := context.Background()
	tx, err := e.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = tx.Exec(`SET SESSION cte_max_recursion_depth = 100000`)
	for i := 0; i < 5; i++ {
		if _, err := tx.Exec(fmt.Sprintf(`INSERT INTO %s `, e.table) + rowsSQL(int64(1000+i*200), int64(1000+i*200+199), "n, 'tx', 1")); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := tx.Exec(fmt.Sprintf(`UPDATE %s SET amount = 2 WHERE id >= 1000`, e.table)); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	e.waitEqual(30 * time.Second)
	time.Sleep(500 * time.Millisecond)
	close(stop)
	wg.Wait()
	after := s.report(t)
	if after.Batches-before.Batches != 1 || after.Transactions-before.Transactions != 1 {
		t.Errorf("the transaction took %d batches (%d transactions), want 1", after.Batches-before.Batches, after.Transactions-before.Transactions)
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
	e.exec(`DROP TABLE IF EXISTS my_other`)
	_ = s.stop()
}

func TestLiveMySQLKeyChangingUpdateAndDeletesAreMerged(t *testing.T) {
	e := newMLive(t, "my_key")
	e.create(50)
	s := e.serve(e.doc(replaceLoad("")), nil)
	e.exec(fmt.Sprintf(`UPDATE %s SET id = id + 100000 WHERE id <= 5`, e.table)) // the key itself changes
	e.exec(fmt.Sprintf(`DELETE FROM %s WHERE id BETWEEN 40 AND 45`, e.table))
	e.exec(fmt.Sprintf(`UPDATE %s SET id = 7000, amount = 1 WHERE id = 10`, e.table))
	e.exec(fmt.Sprintf(`UPDATE %s SET id = 7001 WHERE id = 7000`, e.table)) // twice in a stretch
	e.waitEqual(30 * time.Second)
	l, _ := e.lake()
	if _, old := l[1]; old {
		t.Error("the old key survived a key-changing update")
	}
	if _, ok := l[100001]; !ok {
		t.Error("the new key is missing")
	}
	_ = s.stop()
}

func TestLiveMySQLSchemaChangesMidStream(t *testing.T) {
	for _, meta := range []string{"FULL", "MINIMAL"} {
		t.Run("binlog_row_metadata="+meta, func(t *testing.T) {
			e := newMLive(t, "my_ddl_"+strings.ToLower(meta))
			e.create(50)
			e.exec(`SET GLOBAL binlog_row_metadata = '` + meta + `'`)
			s := e.serve(e.doc(replaceLoad("")), nil)
			e.waitEqual(30 * time.Second)

			e.exec(fmt.Sprintf(`ALTER TABLE %s ADD COLUMN note varchar(40)`, e.table))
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
					if v := f.At(r, f.Index("note")); !v.Null {
						got[f.At(r, f.Index("id")).I] = v.S
					}
				}
				return len(got) == 2 && got[1000] == "hello" && got[5] == "old row"
			})
			e.waitEqual(30 * time.Second)

			e.exec(fmt.Sprintf(`ALTER TABLE %s MODIFY COLUMN amount varchar(20)`, e.table))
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
		})
	}
}

func TestLiveMySQLHistorizedKeepsClosedAndOpenVersions(t *testing.T) {
	e := newMLive(t, "my_hist")
	e.create(0)
	e.exec(fmt.Sprintf(`INSERT INTO %s VALUES (1, 'ann', 10), (2, 'bob', 20), (3, 'cy', 30)`, e.table))
	doc := e.doc(contract.Load{Mode: "scd2", Keys: []string{"id"}, TrackedColumns: []string{"customer", "amount"},
		EffectiveFrom: "_cdc_ts", DeletedFlag: "is_deleted",
		Deletes: &contract.Deletes{DetectedBy: "operation", OperationColumn: "_cdc_op", Codes: []string{"D"}}})
	s := e.serve(doc, nil)
	step := func(q string) { e.exec(fmt.Sprintf(q, e.table)); time.Sleep(700 * time.Millisecond) }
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

func TestLiveMySQLATableWithoutAPrimaryKeyMergesOnTheDeclaredKey(t *testing.T) {
	e := newMLive(t, "my_nokey")
	e.exec(fmt.Sprintf(`CREATE TABLE %s (id bigint, customer varchar(10), amount bigint)`, e.table))
	e.exec(fmt.Sprintf(`INSERT INTO %s VALUES (1, 'a', 1)`, e.table))
	// With a declared key, a table without a primary key works: the row image is full.
	s := e.serve(e.doc(replaceLoad("")), nil)
	e.exec(fmt.Sprintf(`INSERT INTO %s VALUES (2, 'b', 2), (3, 'c', 3)`, e.table))
	e.exec(fmt.Sprintf(`DELETE FROM %s WHERE id = 1`, e.table))
	e.exec(fmt.Sprintf(`UPDATE %s SET amount = 9 WHERE id = 3`, e.table))
	e.waitEqual(30 * time.Second)
	_ = s.stop()
}

func TestLiveMySQLTheRowImageIsCheckedAtStartup(t *testing.T) {
	e := newMLive(t, "my_image")
	e.create(5)
	e.exec(`SET GLOBAL binlog_row_image = 'MINIMAL'`)
	defer func() { _, _ = e.db.Exec(`SET GLOBAL binlog_row_image = 'FULL'`) }()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	err := Serve(ctx, e.doc(replaceLoad("")), CDCOptions{Options: runner.Options{Connections: e.conns, Catalogs: e.cats}})
	if cdc.CodeOf(err) != cdc.ErrRowImage || !strings.Contains(err.Error(), "SET GLOBAL binlog_row_image = 'FULL'") {
		t.Fatalf("%v", err)
	}
	t.Logf("refused: %v", err)
}

// A position whose binary logs have been purged is refused with the typed
// error, and with snapshot when-needed the table is read again and the stream
// carries on.
func TestLiveMySQLAPurgedPositionIsRefusedOrResnapshotted(t *testing.T) {
	e := newMLive(t, "my_purge")
	e.create(100)
	s := e.serve(e.doc(replaceLoad("")), nil)
	e.exec(fmt.Sprintf(`UPDATE %s SET amount = amount + 1 WHERE id <= 10`, e.table))
	e.waitEqual(30 * time.Second)
	eventually(t, 20*time.Second, "idle", func() bool { return s.report(t).CaughtUp })
	if err := s.stop(); err != nil {
		t.Fatal(err)
	}
	committed := e.committedOffset(t)
	t.Logf("committed %s", committed)

	// Writes while nothing is running, then the logs holding them are purged.
	e.exec(fmt.Sprintf(`DELETE FROM %s WHERE id > 90`, e.table))
	e.exec(`FLUSH BINARY LOGS`)
	var file string
	var pos int64
	var a, b, c, d sql.NullString
	if err := e.db.QueryRow(`SHOW BINARY LOG STATUS`).Scan(&file, &pos, &a, &b, &c); err != nil {
		_ = d
		t.Fatal(err)
	}
	e.exec(`PURGE BINARY LOGS TO '` + file + `'`)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	err := Serve(ctx, e.doc(replaceLoad("")), CDCOptions{Options: runner.Options{Connections: e.conns, Catalogs: e.cats}})
	if cdc.CodeOf(err) != cdc.ErrPositionUnavailable {
		t.Fatalf("a purged position: %v", err)
	}
	t.Logf("refused: %v", err)

	doc := e.doc(replaceLoad(""))
	doc.Pipeline.Blocks[0].Source.Snapshot = "when-needed"
	s = e.serve(doc, nil)
	e.waitEqual(60 * time.Second)
	_ = s.stop()
}

func TestLiveMySQLStatusAndStartAtGTID(t *testing.T) {
	e := newMLive(t, "my_status")
	e.create(20)
	var gtid string
	if err := e.db.QueryRow(`SELECT @@global.gtid_executed`).Scan(&gtid); err != nil {
		t.Fatal(err)
	}
	e.exec(fmt.Sprintf(`INSERT INTO %s VALUES (100, 'after', 1)`, e.table))
	// snapshot never, starting after the GTID set read above: only later changes arrive.
	raw := []byte(fmt.Sprintf(`{"kind":"cdc","connection":"my","driver":"mysql","table":"cdc.%s","snapshot":"never","startAt":{"gtid":%q}}`, e.table, gtid))
	var src contract.Source
	if err := json.Unmarshal(raw, &src); err != nil {
		t.Fatal(err)
	}
	doc := e.doc(replaceLoad(""))
	doc.Pipeline.Blocks[0].Source = src
	doc.Pipeline.Blocks[0].Source.StartAt.LSN, doc.Pipeline.Blocks[0].Source.StartAt.GTID = strings.ReplaceAll(gtid, "\n", ""), ""
	s := e.serve(doc, nil)
	eventually(t, 30*time.Second, "the row after the position", func() bool {
		l, err := e.lake()
		return err == nil && len(l) == 1 && l[100] == "AFTER|1"
	})
	eventually(t, 20*time.Second, "idle", func() bool { return s.report(t).CaughtUp })
	_ = s.stop()
	off := e.committedOffset(t)
	if !strings.HasPrefix(off, "mysql:") {
		t.Errorf("status offset %q", off)
	}
	parsed, err := cdc.ParseOffset(off)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("cdc status offset %s", cdc.Format(parsed))
}

// Every type family reads the same from the snapshot (a query) and from the
// stream (the binary log), under a writer whose session time zone is not UTC.
func TestLiveMySQLSnapshotAndStreamAgreeOnEveryType(t *testing.T) {
	e := newMLive(t, "my_types")
	e.exec(fmt.Sprintf("CREATE TABLE %s (id bigint PRIMARY KEY, tu tinyint unsigned, bu bigint unsigned, d decimal(10,2), dw decimal(30,5), f float, db double, "+
		"dt datetime(3), ts timestamp(6) NULL, t time(3), dte date, y year, c char(5), v varchar(30), l1 varchar(10) character set latin1, "+
		"j json, e enum('a','b','c'), s set('x','y','z'), bl blob, bn binary(4), b bit(12), n int NULL)", e.table))
	ctx := context.Background()
	c, err := e.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.ExecContext(ctx, `SET time_zone = '+05:00'`); err != nil {
		t.Fatal(err)
	}
	ins := func(id int) {
		_, err := c.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s VALUES (%d, 250, 5, 12345678.90, 1234567890123456789012345.12345, 1.1, 0.0025, "+
			"'2026-11-03 12:34:56.789', '2026-11-03 12:34:56.123456', '-12:34:56.500', '2026-11-03', 2026, 'ab', 'hello ''x''', CONVERT(0x636166e9 USING latin1), "+
			"'{\"b\": [1, 2, {\"x\": null}], \"a\": \"s\"}', 'b', 'x,z', 'blob\\0data', 'ab', b'101010101010', NULL)", e.table, id))
		if err != nil {
			t.Fatal(err)
		}
	}
	ins(1) // snapshot
	cols := []contract.Column{{Name: "id", Type: "bigint", Keep: true}}
	names := []string{"tu", "bu", "d", "dw", "f", "db", "dt", "ts", "t", "dte", "y", "c", "v", "l1", "j", "e", "s", "bl", "bn", "b", "n"}
	typ := map[string]string{"tu": "bigint", "bu": "string", "d": "decimal(10,2)", "dw": "string", "f": "double", "db": "double", "dt": "timestamp", "ts": "timestamp",
		"t": "string", "dte": "date", "y": "bigint", "c": "string", "v": "string", "l1": "string", "j": "string", "e": "string", "s": "string", "bl": "string",
		"bn": "string", "b": "bigint", "n": "bigint"}
	for _, n := range names {
		cols = append(cols, contract.Column{Name: n, Type: typ[n], Keep: true})
	}
	doc := e.doc(replaceLoad(""))
	doc.Pipeline.Blocks[0].Columns = cols
	s := e.serve(doc, nil)
	ins(2) // stream
	read := func() (map[int64]string, bool) {
		var rcols []contract.Column
		for _, c := range cols {
			rcols = append(rcols, contract.Column{Name: c.Name, Type: c.Type})
		}
		f, _, err := sources.Read(contract.Source{Kind: "iceberg", Catalog: "lake", Table: "cdc." + e.table}, rcols, nil, e.cats)
		if err != nil || f.NumRows() != 2 {
			return nil, false
		}
		out := map[int64]string{}
		for r := 0; r < f.NumRows(); r++ {
			var parts []string
			for i := 1; i < len(cols); i++ {
				v := f.At(r, i)
				if v.Null {
					parts = append(parts, cols[i].Name+"=NULL")
				} else {
					parts = append(parts, fmt.Sprintf("%s=%s", cols[i].Name, v.String()))
				}
			}
			out[f.At(r, 0).I] = strings.Join(parts, " ")
		}
		return out, true
	}
	var got map[int64]string
	eventually(t, 60*time.Second, "both rows", func() bool { var ok bool; got, ok = read(); return ok })
	if got[1] != got[2] {
		t.Errorf("snapshot and stream disagree:\nsnapshot %s\nstream   %s", got[1], got[2])
	}
	t.Logf("row: %s", got[2])
	if !strings.Contains(got[2], "ts=2026-11-03T07:34:56") {
		t.Errorf("the TIMESTAMP is not carried as the instant 07:34:56 UTC (the writer's session was +05:00): %s", got[2])
	}
	_ = s.stop()
}

// The process is killed with SIGKILL in the middle of a stream, while writes
// continue, and started again: the target ends identical to the source.
func TestLiveMySQLKill9ResumesFromTheCommittedOffset(t *testing.T) {
	e := newMLive(t, "my_kill")
	e.create(20_000)
	bin := buildBinary(t, e.dir)
	f := e.writeFiles(t, e.doc(replaceLoad("")))

	start := func() (*exec.Cmd, *bytes) {
		cmd := exec.Command(bin, "serve", f.doc, "--connections-file", f.conns, "--catalogs-file", f.cats, // nosemgrep: go.lang.security.audit.dangerous-exec-command.dangerous-exec-command -- test code
			"--progress-addr", f.addr, "--batch-interval", "100ms")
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
	eventually(t, 3*time.Minute, "streaming", func() bool { r, ok := metrics(); return ok && r.State == "streaming" })

	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			n := int64(i)
			_, _ = e.db.Exec(fmt.Sprintf(`INSERT INTO %s VALUES (%d, 'k%d', %d)`, e.table, 100_000+n, n, n))      // nosemgrep: go.lang.security.audit.database.string-formatted-query.string-formatted-query -- test code
			_, _ = e.db.Exec(fmt.Sprintf(`UPDATE %s SET amount = amount + 1 WHERE id = %d`, e.table, 1+n%20_000)) // nosemgrep: go.lang.security.audit.database.string-formatted-query.string-formatted-query -- test code
			if n%3 == 0 {
				_, _ = e.db.Exec(fmt.Sprintf(`DELETE FROM %s WHERE id = %d`, e.table, 100_000+n-30)) // nosemgrep: go.lang.security.audit.database.string-formatted-query.string-formatted-query -- test code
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
	time.Sleep(2 * time.Second)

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

func (e *mlive) writeFiles(t *testing.T, doc *contract.Document) files {
	t.Helper()
	l, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := l.Addr().String()
	l.Close()
	f := files{doc: filepath.Join(e.dir, "doc.json"), conns: filepath.Join(e.dir, "connections.json"), cats: filepath.Join(e.dir, "catalogs.json"), addr: addr}
	raw, _ := json.Marshal(doc)
	_ = os.WriteFile(f.doc, raw, 0o644)
	raw, _ = json.Marshal(map[string]any{"connections": map[string]any{"my": map[string]any{"url": e.url, "driver": "mysql"}}})
	_ = os.WriteFile(f.conns, raw, 0o644)
	raw, _ = json.Marshal(e.cats)
	_ = os.WriteFile(f.cats, raw, 0o644)
	return f
}

// A replay from a time reaches back past the offset the target committed, and
// into a target that has none it applies the changes since that time only.
func TestLiveMySQLReplaysFromATime(t *testing.T) {
	e := newMLive(t, "cdc_my_replay_time")
	// The replay reads the log from its start, where an earlier drop of the
	// table would stop it.
	e.exec(`RESET BINARY LOGS AND GTIDS`)
	e.create(0)
	doc := e.doc(replaceLoad(""))
	run := func(from string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := Serve(ctx, doc, CDCOptions{Options: runner.Options{Connections: e.conns, Catalogs: e.cats},
			From: from, ExitWhenCaughtUp: true, Batch: cdc.BatchOptions{MaxWait: 100 * time.Millisecond}}); err != nil {
			t.Fatal(err)
		}
	}
	e.exec(fmt.Sprintf(`INSERT INTO %s VALUES (1, 'before', 1)`, e.table))
	time.Sleep(2 * time.Second) // a binary log event's time is in whole seconds
	from := time.Now().UTC().Format(time.RFC3339)
	e.exec(fmt.Sprintf(`INSERT INTO %s VALUES (2, 'after', 2)`, e.table))

	doc.Pipeline.Targets[0].Table = "cdc.replayed"
	doc.Pipeline.Blocks[0].Source.Snapshot = "never"
	run("") // from the log's end: an offset, and no rows
	run(from)
	got := map[int64]bool{}
	f, _, err := sources.Read(contract.Source{Kind: "iceberg", Catalog: "lake", Table: "cdc.replayed"},
		[]contract.Column{{Name: "id", Type: "bigint"}}, nil, e.cats)
	if err != nil {
		t.Fatal(err)
	}
	for r := 0; r < f.NumRows(); r++ {
		got[f.At(r, 0).I] = true
	}
	if len(got) != 1 || !got[2] {
		t.Errorf("a replay from %s applied %v, want row 2 alone", from, got)
	}
}
