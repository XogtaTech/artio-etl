package snowflake

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/xogtatech/snook-etl/internal/cdc"
)

// A fake database/sql driver: a handler answers each statement with canned
// rows, and every statement is recorded, so the tests can check both what the
// connector does with an answer and the exact text it sent. No Snowflake
// account is involved.

type result struct {
	cols []string
	rows [][]driver.Value
	err  error
}

type handler func(q string, args []driver.NamedValue) result

type fakeDB struct {
	mu   sync.Mutex
	h    handler
	seen []string
}

func (f *fakeDB) queries() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.seen...)
}

// matching returns the recorded statements that contain sub.
func (f *fakeDB) matching(sub string) []string {
	var out []string
	for _, q := range f.queries() {
		if strings.Contains(q, sub) {
			out = append(out, q)
		}
	}
	return out
}

func (f *fakeDB) Connect(context.Context) (driver.Conn, error) { return &fakeConn{f}, nil }
func (f *fakeDB) Driver() driver.Driver                        { return fakeDriver{} }

type fakeDriver struct{}

func (fakeDriver) Open(string) (driver.Conn, error) { return nil, errors.New("not used") }

type fakeConn struct{ db *fakeDB }

func (c *fakeConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("prepare not used") }
func (c *fakeConn) Close() error                        { return nil }
func (c *fakeConn) Begin() (driver.Tx, error)           { return nil, errors.New("begin not used") }

func (c *fakeConn) QueryContext(_ context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	c.db.mu.Lock()
	c.db.seen = append(c.db.seen, q)
	h := c.db.h
	c.db.mu.Unlock()
	r := h(q, args)
	if r.err != nil {
		return nil, r.err
	}
	return &fakeRows{cols: r.cols, rows: r.rows}, nil
}

type fakeRows struct {
	cols []string
	rows [][]driver.Value
	i    int
}

func (r *fakeRows) Columns() []string { return r.cols }
func (r *fakeRows) Close() error      { return nil }
func (r *fakeRows) Next(dest []driver.Value) error {
	if r.i >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.i])
	r.i++
	return nil
}

func openFake(t *testing.T, h handler) (*sql.DB, *fakeDB) {
	t.Helper()
	f := &fakeDB{h: h}
	db := sql.OpenDB(f)
	t.Cleanup(func() { _ = db.Close() })
	return db, f
}

// world is a pretend account: one table, its columns, a clock that moves ten
// seconds each time it is read, and the rows a CHANGES query returns.
type world struct {
	mu          sync.Mutex
	warehouse   any
	database    string
	table       []driver.Value // a SHOW TABLES row; nil means the table does not exist
	columns     [][]driver.Value
	base        time.Time
	ticks       int
	changes     [][]driver.Value // rows of the CHANGES query: columns..., action, isupdate, rowid
	changesErr  error
	snapshot    [][]driver.Value
	columnsHook func() [][]driver.Value
	changesFn   func(q string) [][]driver.Value // overrides changes
}

var showCols = []string{"created_on", "name", "database_name", "schema_name", "kind", "retention_time", "change_tracking"}

func showRow(name, kind, retention, ct string) []driver.Value {
	return []driver.Value{"2026-01-01", name, "DB", "PUBLIC", kind, retention, ct}
}

func newWorld() *world {
	return &world{
		warehouse: "ETL_WH",
		database:  "DB",
		table:     showRow("ORDERS", "TABLE", "1", "ON"),
		columns: [][]driver.Value{
			{"ID", "NUMBER", int64(18), int64(0)},
			{"NAME", "TEXT", nil, nil},
			{"AMOUNT", "NUMBER", int64(10), int64(2)},
		},
		base: time.Date(2026, 11, 3, 10, 0, 0, 0, time.UTC),
	}
}

func (w *world) handle(q string, args []driver.NamedValue) result {
	w.mu.Lock()
	defer w.mu.Unlock()
	switch {
	case q == sqlWarehouse:
		return result{cols: []string{"W"}, rows: [][]driver.Value{{w.warehouse}}}
	case q == sqlDatabase:
		return result{cols: []string{"D"}, rows: [][]driver.Value{{w.database}}}
	case q == sqlNow:
		w.ticks++
		return result{cols: []string{"T"}, rows: [][]driver.Value{{w.base.Add(time.Duration(w.ticks) * 10 * time.Second)}}}
	case strings.HasPrefix(q, "SHOW TABLES"):
		if !strings.Contains(q, `."PUBLIC"`) {
			return result{err: errors.New("SQL compilation error: Schema 'DB.public' does not exist or not authorized.")}
		}
		if w.table == nil {
			return result{cols: showCols}
		}
		return result{cols: showCols, rows: [][]driver.Value{w.table}}
	case strings.Contains(q, "INFORMATION_SCHEMA.COLUMNS"):
		cols := w.columns
		if w.columnsHook != nil {
			cols = w.columnsHook()
		}
		return result{cols: []string{"COLUMN_NAME", "DATA_TYPE", "NUMERIC_PRECISION", "NUMERIC_SCALE"}, rows: cols}
	case strings.Contains(q, "CHANGES(INFORMATION"):
		if w.changesErr != nil {
			return result{err: w.changesErr}
		}
		rows := w.changes
		w.changes = nil
		if w.changesFn != nil {
			rows = w.changesFn(q)
		}
		return result{cols: width(rows), rows: rows}
	case strings.Contains(q, " AT(TIMESTAMP"):
		return result{cols: width(w.snapshot), rows: w.snapshot}
	}
	return result{err: errors.New("unexpected statement: " + q)}
}

func testConfig() cdc.Config {
	return cdc.Config{
		Block: "orders", Table: "public.orders", Keys: []string{"ID"},
		Batch:    cdc.BatchOptions{MaxRows: 100, MaxWait: 20 * time.Millisecond},
		RetryMin: time.Millisecond, RetryMax: 5 * time.Millisecond,
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
}

func newTestConn(t *testing.T, w *world, mod func(*cdc.Config)) (*conn, *fakeDB) {
	t.Helper()
	db, f := openFake(t, w.handle)
	cfg := testConfig()
	if mod != nil {
		mod(&cfg)
	}
	c, err := newConn(cfg, db)
	if err != nil {
		t.Fatal(err)
	}
	c.poll = 5 * time.Millisecond
	return c, f
}

// width names as many columns as the rows have.
func width(rows [][]driver.Value) []string {
	if len(rows) == 0 {
		return []string{"c"}
	}
	out := make([]string, len(rows[0]))
	for i := range out {
		out[i] = "c"
	}
	return out
}
