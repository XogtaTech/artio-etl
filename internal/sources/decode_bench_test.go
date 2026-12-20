package sources

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// The decode path is measured against a live database, because what it costs is
// the driver's work and this engine's conversion together and separating them
// on synthetic data would measure neither. Set ARTIO_ETL_BENCH_CONNECTIONS to a
// connections file to run it.
//
//	ARTIO_ETL_BENCH_CONNECTIONS=.../connections.json go test ./internal/sources/ \
//	    -run XXX -bench Decode -benchtime 1x
func benchSource(b *testing.B, table string, cols []contract.Column) *Streamed {
	b.Helper()
	path := os.Getenv("ARTIO_ETL_BENCH_CONNECTIONS")
	if path == "" {
		b.Skip("set ARTIO_ETL_BENCH_CONNECTIONS to a connections file")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		b.Fatal(err)
	}
	var conns contract.Connections
	if err := json.Unmarshal(raw, &conns); err != nil {
		b.Fatal(err)
	}
	s, err := Open(contract.Source{
		Kind: "jdbc", Connection: "finance_pg", Mode: "table", Table: table,
	}, cols, &conns, nil, ReadOptions{})
	if err != nil {
		b.Fatal(err)
	}
	return s
}

func benchColumns(n int, prefix string) []contract.Column {
	out := []contract.Column{{Name: "cust_id", Type: "bigint", Keep: true}}
	for i := 0; i < n; i++ {
		name := prefix + "_c" + string(rune('0'+i/10)) + string(rune('0'+i%10))
		t := "string"
		if i%3 == 2 {
			t = "bigint"
		}
		out = append(out, contract.Column{Name: name, Type: t, Keep: true})
	}
	return out
}

// BenchmarkDecodeWide drains a 100-column table and reports cells a second,
// which is the figure to compare against the writer's 39M before it went
// column-wise and 141M after.
func BenchmarkDecodeWide(b *testing.B) {
	cols := benchColumns(99, "cs")
	for i := 0; i < b.N; i++ {
		s := benchSource(b, "bench.customers", cols)
		var rows int
		for batch, err := range s.Batches {
			if err != nil {
				b.Fatal(err)
			}
			rows += batch.NumRows()
		}
		if rows == 0 {
			b.Fatal("read nothing")
		}
		b.SetBytes(int64(rows) * int64(len(cols)))
		b.ReportMetric(float64(rows), "rows")
	}
	_ = frame.KindInt
}

// BenchmarkDriverScanOnly does the driver's half and none of ours: the same
// query, scanned into holders, with no conversion and no frame built. The gap
// between this and BenchmarkDecodeWide is what this package is responsible for.
func BenchmarkDriverScanOnly(b *testing.B) {
	path := os.Getenv("ARTIO_ETL_BENCH_CONNECTIONS")
	if path == "" {
		b.Skip("set ARTIO_ETL_BENCH_CONNECTIONS to a connections file")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		b.Fatal(err)
	}
	var conns contract.Connections
	if err := json.Unmarshal(raw, &conns); err != nil {
		b.Fatal(err)
	}
	conn := conns.Connections["finance_pg"]
	driver, target, err := dsn(conn)
	if err != nil {
		b.Fatal(err)
	}

	cols := benchColumns(99, "cs")
	names := make([]string, len(cols))
	for i, c := range cols {
		names[i], _ = quoteIdent(c.Name)
	}
	query := "SELECT " + names[0] // nosemgrep: go.lang.security.audit.database.string-formatted-query.string-formatted-query -- test code
	for _, n := range names[1:] {
		query += ", " + n
	}
	query += " FROM bench.customers"

	for i := 0; i < b.N; i++ {
		db, err := sql.Open(driver, target)
		if err != nil {
			b.Fatal(err)
		}
		rows, err := db.Query(query)
		if err != nil {
			b.Fatal(err)
		}
		holders := make([]any, len(cols))
		for j := range holders {
			holders[j] = new(any)
		}
		var n int
		for rows.Next() {
			if err := rows.Scan(holders...); err != nil {
				b.Fatal(err)
			}
			n++
		}
		rows.Close()
		db.Close()
		b.SetBytes(int64(n) * int64(len(cols)))
		b.ReportMetric(float64(n), "rows")
	}
}

// benchQuery builds the same 100-column SELECT the other benchmarks use.
func benchQuery(cols []contract.Column) string {
	first, _ := quoteIdent(cols[0].Name)
	q := "SELECT " + first
	for _, c := range cols[1:] {
		next, _ := quoteIdent(c.Name)
		q += ", " + next
	}
	return q + " FROM bench.customers"
}

func benchDSN(b *testing.B) string {
	b.Helper()
	path := os.Getenv("ARTIO_ETL_BENCH_CONNECTIONS")
	if path == "" {
		b.Skip("set ARTIO_ETL_BENCH_CONNECTIONS to a connections file")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		b.Fatal(err)
	}
	var conns contract.Connections
	if err := json.Unmarshal(raw, &conns); err != nil {
		b.Fatal(err)
	}
	_, target, err := dsn(conns.Connections["finance_pg"])
	if err != nil {
		b.Fatal(err)
	}
	return target
}

// pgx native, values boxed into `any` the way database/sql does. This isolates
// the wire protocol from the boxing: same decode shape, different driver path.
func BenchmarkPgxValues(b *testing.B) {
	target := benchDSN(b)
	cols := benchColumns(99, "cs")
	ctx := context.Background()
	for i := 0; i < b.N; i++ {
		conn, err := pgx.Connect(ctx, target)
		if err != nil {
			b.Fatal(err)
		}
		rows, err := conn.Query(ctx, benchQuery(cols))
		if err != nil {
			b.Fatal(err)
		}
		var n int
		for rows.Next() {
			if _, err := rows.Values(); err != nil {
				b.Fatal(err)
			}
			n++
		}
		rows.Close()
		conn.Close(ctx)
		b.SetBytes(int64(n) * int64(len(cols)))
		b.ReportMetric(float64(n), "rows")
	}
}

// pgx native, decoded straight into typed destinations. No `any` holds a value
// at any point, which is the thing database/sql cannot avoid.
func BenchmarkPgxTypedScan(b *testing.B) {
	target := benchDSN(b)
	cols := benchColumns(99, "cs")
	ctx := context.Background()

	ints := make([]pgtype.Int8, len(cols))
	texts := make([]pgtype.Text, len(cols))
	dests := make([]any, len(cols))
	for i, c := range cols {
		if frame.KindFromContract(c.Type) == frame.KindInt {
			dests[i] = &ints[i]
		} else {
			dests[i] = &texts[i]
		}
	}

	for i := 0; i < b.N; i++ {
		conn, err := pgx.Connect(ctx, target)
		if err != nil {
			b.Fatal(err)
		}
		rows, err := conn.Query(ctx, benchQuery(cols))
		if err != nil {
			b.Fatal(err)
		}
		var n int
		for rows.Next() {
			if err := rows.Scan(dests...); err != nil {
				b.Fatal(err)
			}
			n++
		}
		rows.Close()
		conn.Close(ctx)
		b.SetBytes(int64(n) * int64(len(cols)))
		b.ReportMetric(float64(n), "rows")
	}
}

// The floor: the bytes off the wire, undecoded. Nothing can be faster than
// this, so it says how much of the read is inherent.
func BenchmarkPgxRawValues(b *testing.B) {
	target := benchDSN(b)
	cols := benchColumns(99, "cs")
	ctx := context.Background()
	for i := 0; i < b.N; i++ {
		conn, err := pgx.Connect(ctx, target)
		if err != nil {
			b.Fatal(err)
		}
		rows, err := conn.Query(ctx, benchQuery(cols))
		if err != nil {
			b.Fatal(err)
		}
		var n, bytes int
		for rows.Next() {
			for _, v := range rows.RawValues() {
				bytes += len(v)
			}
			n++
		}
		rows.Close()
		conn.Close(ctx)
		b.SetBytes(int64(n) * int64(len(cols)))
		b.ReportMetric(float64(n), "rows")
		b.ReportMetric(float64(bytes)/1e6, "MB-wire")
	}
}

// A table read over several connections at once, split by key range. The read
// is otherwise a single connection and a single core on both sides, which is
// what the timings above suggest is the real constraint.
func benchmarkParallelRead(b *testing.B, parts int) {
	target := benchDSN(b)
	cols := benchColumns(99, "cs")
	ctx := context.Background()
	const total = 2_000_000

	for i := 0; i < b.N; i++ {
		var wg sync.WaitGroup
		var read int64
		for p := 0; p < parts; p++ {
			wg.Add(1)
			go func(p int) {
				defer wg.Done()
				lo := int64(p) * total / int64(parts)
				hi := int64(p+1) * total / int64(parts)
				conn, err := pgx.Connect(ctx, target)
				if err != nil {
					b.Error(err)
					return
				}
				defer conn.Close(ctx)
				q := fmt.Sprintf("%s WHERE cust_id > %d AND cust_id <= %d",
					benchQuery(cols), lo, hi)
				rows, err := conn.Query(ctx, q) // nosemgrep: go.lang.security.audit.sqli.pgx-sqli.pgx-sqli -- test code
				if err != nil {
					b.Error(err)
					return
				}
				defer rows.Close()
				var n int64
				for rows.Next() {
					if _, err := rows.Values(); err != nil {
						b.Error(err)
						return
					}
					n++
				}
				atomic.AddInt64(&read, n)
			}(p)
		}
		wg.Wait()
		b.SetBytes(read * int64(len(cols)))
		b.ReportMetric(float64(read), "rows")
	}
}

func BenchmarkParallelRead1(b *testing.B) { benchmarkParallelRead(b, 1) }
func BenchmarkParallelRead4(b *testing.B) { benchmarkParallelRead(b, 4) }
func BenchmarkParallelRead8(b *testing.B) { benchmarkParallelRead(b, 8) }
