package sources

import (
	"database/sql"
	"encoding/json"
	"os"
	"testing"

	"github.com/xogtatech/etl-engine-go/internal/contract"
	"github.com/xogtatech/etl-engine-go/internal/frame"
)

// The decode path is measured against a live database, because what it costs is
// the driver's work and this engine's conversion together and separating them
// on synthetic data would measure neither. Set ETLGO_BENCH_CONNECTIONS to a
// connections file to run it.
//
//	ETLGO_BENCH_CONNECTIONS=.../connections.json go test ./internal/sources/ \
//	    -run XXX -bench Decode -benchtime 1x
func benchSource(b *testing.B, table string, cols []contract.Column) *Streamed {
	b.Helper()
	path := os.Getenv("ETLGO_BENCH_CONNECTIONS")
	if path == "" {
		b.Skip("set ETLGO_BENCH_CONNECTIONS to a connections file")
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
	}, cols, &conns, nil, 0, false)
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
	path := os.Getenv("ETLGO_BENCH_CONNECTIONS")
	if path == "" {
		b.Skip("set ETLGO_BENCH_CONNECTIONS to a connections file")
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
		names[i] = quoteIdent(c.Name)
	}
	query := "SELECT " + names[0]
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
