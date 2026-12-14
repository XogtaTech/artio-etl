package runner

// Shared by the live batch-read suites (batch_clickhouse_live_test.go,
// batch_trino_live_test.go): a document whose one block reads a database
// table and whose one target is an Iceberg table under t.TempDir(), run the
// way `artio-etl run` runs it, and the target read back to compare with what
// the database itself says.

import (
	"database/sql"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/decimal"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/sources"
)

// liveCol is one column of a live type table: its type on the server, the
// type the document declares, and the expression that makes the server render
// a cell in the canonical text liveCanon renders the target's cell in.
type liveCol struct {
	name     string
	server   string
	declared string
	canon    string // fmt template over the column name; empty means the column itself
}

// liveLake is a hadoop catalog "lake" under t.TempDir().
func liveLake(t *testing.T) sources.Catalogs {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "lake")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	return sources.Catalogs{"lake": {Kind: "hadoop", Warehouse: dir, Access: "readwrite"}}
}

// liveDoc reads table over connection "src" into lake.<target>.
func liveDoc(name, table, target string, cols []contract.Column, filters []string, limit int) *contract.Document {
	b := contract.Block{
		Name:    "df_src",
		Source:  contract.Source{Kind: "jdbc", Connection: "src", Mode: "table", Table: table},
		Columns: cols, Filters: filters,
	}
	if limit > 0 {
		b.Limit = &limit
	}
	return gapsDoc(name, []contract.Block{b}, nil, []contract.Target{{
		Block: "df_src", Format: "iceberg", Catalog: "lake", Table: target, Load: contract.Load{Mode: "overwrite"},
	}})
}

func liveDeclared(cols []liveCol) []contract.Column {
	out := make([]contract.Column, len(cols))
	for i, c := range cols {
		out[i] = contract.Column{Name: c.name, Type: c.declared, Keep: true}
	}
	return out
}

// liveRun runs the document and fails the test unless it succeeded.
func liveRun(t *testing.T, doc *contract.Document, conns *contract.Connections, cats sources.Catalogs) *Result {
	t.Helper()
	res, err := Run(doc, Options{Connections: conns, Catalogs: cats})
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if res.Status != "succeeded" {
		t.Fatalf("run %s: %+v", res.Status, res.Failure)
	}
	return res
}

// liveRunErr runs a document that is expected to fail and returns its error
// text, whichever way the runner reported it.
func liveRunErr(t *testing.T, doc *contract.Document, conns *contract.Connections, cats sources.Catalogs) string {
	t.Helper()
	res, err := Run(doc, Options{Connections: conns, Catalogs: cats})
	if err != nil {
		return err.Error()
	}
	if res.Status == "succeeded" {
		t.Fatalf("run succeeded, want a failure")
	}
	return fmt.Sprintf("%+v", res.Failure)
}

// liveLakeRead reads the target back.
func liveLakeRead(t *testing.T, cats sources.Catalogs, table string, cols []contract.Column) *frame.Frame {
	t.Helper()
	f, _, err := sources.Read(contract.Source{Kind: "iceberg", Catalog: "lake", Table: table}, cols, nil, cats)
	if err != nil {
		t.Fatalf("read back %s: %v", table, err)
	}
	return f
}

// liveCanon renders a target cell as the server's canonical expression
// renders the source cell: integers in decimal, a decimal as its unscaled
// integer at the column's scale, a float as the signed integer of its IEEE
// bits, a date as YYYY-MM-DD, a timestamp as its UTC wall clock to the
// microsecond, a boolean as true/false, and a null as <null>.
func liveCanon(v frame.Value) string {
	if v.Null {
		return "<null>"
	}
	switch v.Kind {
	case frame.KindInt:
		return fmt.Sprint(v.I)
	case frame.KindDecimal:
		// Both words: a decimal of more than 18 digits keeps its high word in
		// Hi, and I alone is only its low 64 bits.
		return fmt.Sprintf("%s@%d", decimal.FormatWide(decimal.FromParts(v.Hi, v.I), v.Scale), v.Scale)
	case frame.KindFloat:
		return fmt.Sprint(int64(math.Float64bits(v.F)))
	case frame.KindDate:
		return v.T.UTC().Format("2006-01-02")
	case frame.KindTimestamp:
		return v.T.UTC().Format("2006-01-02 15:04:05.000000")
	case frame.KindBool:
		return fmt.Sprint(v.B)
	}
	return v.S
}

// liveServerCanon brings the server's text for a column into liveCanon's
// form: only a decimal needs it, since its text carries the scale the server
// chose to print rather than the column's.
func liveServerCanon(t *testing.T, declared string, s sql.NullString) string {
	if !s.Valid {
		return "<null>"
	}
	f := frame.FieldFromContract("x", declared)
	if f.Kind == frame.KindDecimal {
		u, err := decimal.ParseWide(s.String, f.Scale())
		if err != nil {
			t.Fatalf("server decimal %q at scale %d: %v", s.String, f.Scale(), err)
		}
		return fmt.Sprintf("%s@%d", decimal.FormatWide(u, f.Scale()), f.Scale())
	}
	return s.String
}

// liveCompare checks the target, keyed by its first column, cell for cell
// against the server's canonical rendering of the same table. The query must
// select the key first and then one canonical expression per column, in cols
// order; it returns how many rows were compared.
func liveCompare(t *testing.T, db *sql.DB, query string, cols []liveCol, got *frame.Frame) int {
	t.Helper()
	rows, err := db.Query(query)
	if err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	defer rows.Close()
	byKey := map[string]int{}
	key := got.Index(cols[0].name)
	for r := 0; r < got.NumRows(); r++ {
		k := liveCanon(got.At(r, key))
		if _, dup := byKey[k]; dup {
			t.Fatalf("key %s is in the target twice", k)
		}
		byKey[k] = r
	}
	n := 0
	for rows.Next() {
		cells := make([]sql.NullString, len(cols))
		ptrs := make([]any, len(cols))
		for i := range cells {
			ptrs[i] = &cells[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		k := cells[0].String
		r, ok := byKey[k]
		if !ok {
			t.Errorf("row %s is in the source and not the target", k)
			continue
		}
		delete(byKey, k)
		for i, c := range cols {
			idx := got.Index(c.name)
			if idx < 0 {
				t.Fatalf("target has no column %q", c.name)
			}
			want := liveServerCanon(t, c.declared, cells[i])
			if have := liveCanon(got.At(r, idx)); have != want {
				t.Errorf("row %s, %s (%s declared %s): target %q, source %q",
					k, c.name, c.server, c.declared, have, want)
			}
		}
		n++
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	for k := range byKey {
		t.Errorf("row %s is in the target and not the source", k)
	}
	return n
}

// liveCanonQuery selects every column's canonical expression from table,
// ordered by the first.
func liveCanonQuery(cols []liveCol, table string) string {
	exprs := make([]string, len(cols))
	for i, c := range cols {
		if c.canon == "" {
			exprs[i] = c.name
			continue
		}
		exprs[i] = strings.ReplaceAll(c.canon, "%s", c.name)
	}
	return fmt.Sprintf("SELECT %s FROM %s ORDER BY %s", strings.Join(exprs, ", "), table, cols[0].name)
}

// peakRSS is the process's peak resident set in MiB (ru_maxrss is bytes on
// darwin, KiB on linux).
func peakRSS() int64 {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return -1
	}
	if runtime.GOOS == "darwin" {
		return int64(ru.Maxrss) >> 20
	}
	return int64(ru.Maxrss) >> 10
}

// liveRate logs a throughput line in a fixed shape.
func liveRate(t *testing.T, what string, rows int64, d time.Duration) {
	t.Logf("%s: %d rows in %s = %.0f rows/s, peak RSS %d MiB",
		what, rows, d.Round(time.Millisecond), float64(rows)/d.Seconds(), peakRSS())
}
