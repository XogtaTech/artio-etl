package databricks

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"io"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/xogtatech/snook-etl/internal/cdc"
)

// A fake SQL warehouse: a database/sql driver that answers the statements the
// connector sends from a struct the test sets up, and records them.

type result struct {
	cols []string
	rows [][]driver.Value
}

type fakeWH struct {
	mu      sync.Mutex
	queries []string

	cdf     string // value of delta.enableChangeDataFeed ("" means unset)
	head    int64
	desc    [][3]string // name, type, comment; a "# Partition Information" row ends the list
	history []histRow
	// snapshot answers SELECT ... VERSION AS OF; changes answers table_changes
	// for a range.
	snapshot func(version int64) (*result, error)
	changes  func(lo, hi int64) (*result, error)
	// fail, when set, can fail any statement first.
	fail func(q string) error
}

var (
	reRange = regexp.MustCompile(`table_changes\('[^']+', (\d+), (\d+)\)`)
	reAsOf  = regexp.MustCompile(`VERSION AS OF (\d+)`)
)

func (w *fakeWH) answer(q string) (*result, error) {
	w.mu.Lock()
	w.queries = append(w.queries, q)
	fail, head, cdf := w.fail, w.head, w.cdf
	desc := append([][3]string(nil), w.desc...)
	hist := append([]histRow(nil), w.history...)
	w.mu.Unlock()
	if fail != nil {
		if err := fail(q); err != nil {
			return nil, err
		}
	}
	switch {
	case strings.HasPrefix(q, "SHOW TBLPROPERTIES"):
		if cdf == "" {
			return &result{cols: []string{"value"}, rows: [][]driver.Value{{"Table does not have property: delta.enableChangeDataFeed"}}}, nil
		}
		return &result{cols: []string{"value"}, rows: [][]driver.Value{{cdf}}}, nil
	case strings.HasPrefix(q, "DESCRIBE TABLE"):
		r := &result{cols: []string{"col_name", "data_type", "comment"}}
		for _, d := range desc {
			r.rows = append(r.rows, []driver.Value{d[0], d[1], d[2]})
		}
		return r, nil
	case strings.HasSuffix(q, "LIMIT 1") && strings.HasPrefix(q, "DESCRIBE HISTORY"):
		return &result{cols: []string{"version", "timestamp", "operation"}, rows: [][]driver.Value{{head, time.Unix(1700000000+head, 0).UTC(), "WRITE"}}}, nil
	case strings.HasPrefix(q, "DESCRIBE HISTORY"):
		r := &result{cols: []string{"version", "timestamp", "operation"}}
		for i := len(hist) - 1; i >= 0; i-- {
			r.rows = append(r.rows, []driver.Value{hist[i].Version, hist[i].Time, "WRITE"})
		}
		return r, nil
	case strings.Contains(q, "VERSION AS OF"):
		m := reAsOf.FindStringSubmatch(q)
		v, _ := strconv.ParseInt(m[1], 10, 64)
		if w.snapshot == nil {
			return nil, fmt.Errorf("no snapshot configured")
		}
		return w.snapshot(v)
	case strings.HasPrefix(q, "SELECT count(*) FROM table_changes"):
		m := reRange.FindStringSubmatch(q)
		lo, _ := strconv.ParseInt(m[1], 10, 64)
		hi, _ := strconv.ParseInt(m[2], 10, 64)
		if w.changes != nil {
			if _, err := w.changes(lo, hi); err != nil {
				return nil, err
			}
		}
		return &result{cols: []string{"count(1)"}, rows: [][]driver.Value{{int64(0)}}}, nil
	case strings.Contains(q, "FROM table_changes"):
		m := reRange.FindStringSubmatch(q)
		lo, _ := strconv.ParseInt(m[1], 10, 64)
		hi, _ := strconv.ParseInt(m[2], 10, 64)
		if w.changes == nil {
			return &result{}, nil
		}
		return w.changes(lo, hi)
	}
	return nil, fmt.Errorf("fake warehouse: unexpected statement %q", q)
}

func (w *fakeWH) setHead(h int64) {
	w.mu.Lock()
	w.head = h
	w.mu.Unlock()
}

func (w *fakeWH) setDesc(d [][3]string) {
	w.mu.Lock()
	w.desc = d
	w.mu.Unlock()
}

func (w *fakeWH) log() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]string(nil), w.queries...)
}

func (w *fakeWH) count(prefix string) int {
	n := 0
	for _, q := range w.log() {
		if strings.HasPrefix(q, prefix) {
			n++
		}
	}
	return n
}

type fakeConnector struct{ w *fakeWH }

func (c fakeConnector) Connect(context.Context) (driver.Conn, error) { return &fakeConn{c.w}, nil }
func (c fakeConnector) Driver() driver.Driver                        { return nil }

type fakeConn struct{ w *fakeWH }

func (c *fakeConn) Prepare(string) (driver.Stmt, error) {
	return nil, fmt.Errorf("prepare unsupported")
}
func (c *fakeConn) Close() error              { return nil }
func (c *fakeConn) Begin() (driver.Tx, error) { return nil, fmt.Errorf("transactions unsupported") }
func (c *fakeConn) QueryContext(_ context.Context, q string, _ []driver.NamedValue) (driver.Rows, error) {
	r, err := c.w.answer(q)
	if err != nil {
		return nil, err
	}
	return &fakeRows{r: r}, nil
}

type fakeRows struct {
	r *result
	i int
}

func (r *fakeRows) Columns() []string { return r.r.cols }
func (r *fakeRows) Close() error      { return nil }
func (r *fakeRows) Next(dest []driver.Value) error {
	if r.i >= len(r.r.rows) {
		return io.EOF
	}
	copy(dest, r.r.rows[r.i])
	r.i++
	return nil
}

// newTestConn is a connector on a fake warehouse over a table
// main.sales.orders(id bigint, customer string, amount decimal(10,2)).
func newTestConn(t *testing.T, w *fakeWH, mutate func(*cdc.Config)) *conn {
	t.Helper()
	db := sql.OpenDB(fakeConnector{w})
	t.Cleanup(func() { db.Close() })
	cfg := cdc.Config{
		Block: "orders", Table: "main.sales.orders", Keys: []string{"id"},
		Batch:    cdc.BatchOptions{MaxRows: 100_000, MaxWait: 20 * time.Millisecond},
		RetryMin: time.Millisecond, RetryMax: 5 * time.Millisecond,
		Options: cdc.Options{},
	}
	if mutate != nil {
		mutate(&cfg)
	}
	tbl, err := parseTable(cfg.Table)
	if err != nil {
		t.Fatal(err)
	}
	c, err := newConn(cfg, tbl, db)
	if err != nil {
		t.Fatal(err)
	}
	c.poll = 5 * time.Millisecond
	return c
}

func ordersDesc() [][3]string {
	return [][3]string{
		{"id", "bigint", ""},
		{"customer", "string", ""},
		{"amount", "decimal(10,2)", ""},
		{"", "", ""},
		{"# Partition Information", "", ""},
		{"# col_name", "data_type", "comment"},
	}
}

func newWH() *fakeWH {
	return &fakeWH{cdf: "true", head: 5, desc: ordersDesc()}
}
