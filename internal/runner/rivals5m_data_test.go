package runner

import (
	"bufio"
	"context"
	"io"
	"math/big"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/jackc/pgx/v5"
	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/sources"
)

// The fifth round's generated inputs, one step per R5M_GEN value:
//
//	R5M_GEN=scd2  R5M_DIR=/tmp/rivals5m/lake-scd2  R5M_ROWS=5000000   two Iceberg tables
//	R5M_GEN=pg    R5M_PG=postgres://bench:bench@localhost:54329/bench R5M_ROWS=5000000
//
// (The events/customers lake is the fourth round's: ARTIO_GAPS_ROWS=5000000
// ARTIO_GAPS_DIR=/tmp/rivals5m ARTIO_GAPS_SHAPES=none go test ./internal/runner
// -run GapsFunction. The EBCDIC file is cmd/ebcdicgen.)
func TestRivals5mData(t *testing.T) {
	gen := os.Getenv("R5M_GEN")
	if gen == "" {
		t.Skip("set R5M_GEN=scd2|pg")
	}
	n, err := strconv.Atoi(os.Getenv("R5M_ROWS"))
	if err != nil || n < 1 {
		t.Fatalf("R5M_ROWS=%q is not a row count", os.Getenv("R5M_ROWS"))
	}
	switch gen {
	case "scd2":
		genSCD2(t, os.Getenv("R5M_DIR"), n)
	case "pg":
		genPostgres(t, os.Getenv("R5M_PG"), n)
	default:
		t.Fatalf("unknown R5M_GEN %q", gen)
	}
}

// The scd2 inputs. bench.dim_initial is n customers, all inserts. bench.dim_changes is
// n/10 changes against it: half of them (n/20) change a tracked column (city),
// n/100 change only the untracked balance, n/50 are deletes carrying the key
// and nothing else (a narrow replica identity), and n/50 are new customers.
// Which key each touches is a residue, so the four classes are disjoint:
// tracked i = 20k; untracked i = 100k+3; deleted i = 50k+11; new i = n+k.
var scd2Cities = []string{"Lyon", "Nice", "Paris", "Lille", "Nantes", "Metz"}

func genSCD2(t *testing.T, dir string, n int) {
	if dir == "" {
		t.Fatal("set R5M_DIR")
	}
	os.RemoveAll(dir)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	cats := sources.Catalogs{"lake": {Kind: "hadoop", Warehouse: dir, Access: "readwrite"}}
	cat, _, err := cats.OpenForWrite(ctx, "lake")
	if err != nil {
		t.Fatal(err)
	}
	if err := cat.CreateNamespace(ctx, icetable.Identifier{"bench"}, nil); err != nil {
		t.Fatal(err)
	}
	pf := iceberg.PrimitiveTypes
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "cust_id", Type: pf.Int64},
		iceberg.NestedField{ID: 2, Name: "name", Type: pf.String},
		iceberg.NestedField{ID: 3, Name: "city", Type: pf.String},
		iceberg.NestedField{ID: 4, Name: "balance", Type: iceberg.MustDecimalTypeOf(12, 2)},
		iceberg.NestedField{ID: 5, Name: "updated_at", Type: pf.TimestampTz},
		iceberg.NestedField{ID: 6, Name: "op", Type: pf.String},
	)
	dt := &arrow.Decimal128Type{Precision: 12, Scale: 2}
	nf := func(name string, typ arrow.DataType) arrow.Field {
		return arrow.Field{Name: name, Type: typ, Nullable: true}
	}
	as := arrow.NewSchema([]arrow.Field{
		nf("cust_id", arrow.PrimitiveTypes.Int64), nf("name", arrow.BinaryTypes.String), nf("city", arrow.BinaryTypes.String),
		nf("balance", dt), nf("updated_at", arrow.FixedWidthTypes.Timestamp_us), nf("op", arrow.BinaryTypes.String),
	}, nil)
	t1 := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC).Unix()
	t2 := time.Date(2026, 3, 11, 0, 0, 0, 0, time.UTC).Unix()

	type row struct {
		id         int64
		name, city *string
		cents      int64
		at         int64
		op         string
	}
	s := func(v string) *string { return &v }
	write := func(table string, count int, at func(i int) row) {
		writeGapsTable(t, cat, table, schema, as, count, func(b *array.RecordBuilder, lo, hi int) {
			for i := lo; i < hi; i++ {
				r := at(i)
				b.Field(0).(*array.Int64Builder).Append(r.id)
				ns, cs := b.Field(1).(*array.StringBuilder), b.Field(2).(*array.StringBuilder)
				if r.name == nil {
					ns.AppendNull()
				} else {
					ns.Append(*r.name)
				}
				if r.city == nil {
					cs.AppendNull()
				} else {
					cs.Append(*r.city)
				}
				b.Field(3).(*array.Decimal128Builder).Append(decimal128.FromBigInt(big.NewInt(r.cents)))
				b.Field(4).(*array.TimestampBuilder).Append(arrow.Timestamp(r.at * 1_000_000))
				b.Field(5).(*array.StringBuilder).Append(r.op)
			}
		})
	}
	base := func(i int) (string, string, int64) {
		return "cust-" + strconv.Itoa(i), scd2Cities[i%len(scd2Cities)], int64((i * 37) % 900000)
	}
	write("dim_initial", n, func(i int) row {
		nm, ct, c := base(i)
		return row{int64(i), s(nm), s(ct), c, t1 + int64(i%86400), "I"}
	})
	tracked, untracked, deleted, fresh := n/20, n/100, n/50, n/50
	write("dim_changes", tracked+untracked+deleted+fresh, func(j int) row {
		at := t2 + int64(j%86400)
		switch {
		case j < tracked:
			i := j * 20
			nm, _, _ := base(i)
			return row{int64(i), s(nm), s(scd2Cities[(i+1)%len(scd2Cities)]), int64((i * 41) % 900000), at, "U"}
		case j < tracked+untracked:
			i := (j-tracked)*100 + 3
			nm, ct, _ := base(i)
			return row{int64(i), s(nm), s(ct), int64((i * 43) % 900000), at, "U"}
		case j < tracked+untracked+deleted:
			i := (j-tracked-untracked)*50 + 11
			return row{int64(i), nil, nil, 0, at, "D"}
		default:
			i := n + (j - tracked - untracked - deleted)
			nm, ct, c := base(i)
			return row{int64(i), s(nm), s(ct), c, at, "I"}
		}
	})
	t.Logf("scd2 inputs: %d initial, %d changes (%d tracked, %d untracked-only, %d deletes, %d inserts) under %s",
		n, tracked+untracked+deleted+fresh, tracked, untracked, deleted, fresh, dir)
}

// The Postgres events table: the fourth round's first six columns value for
// value (so postgres_join_agg joins to the same customers) plus qty and price.
func genPostgres(t *testing.T, dsn string, n int) {
	if dsn == "" {
		t.Fatal("set R5M_PG")
	}
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	for _, q := range []string{
		`DROP SCHEMA IF EXISTS bench CASCADE`,
		`CREATE SCHEMA bench`,
		`CREATE TABLE bench.events (
			event_id bigint NOT NULL, cust_id bigint, amount_cents bigint, updated_at timestamptz,
			region text, email text, qty bigint, price double precision)`,
	} {
		if _, err := conn.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	customers := max(n/20, 1)
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).Unix()
	pr, pw := io.Pipe()
	go func() {
		var buf []byte
		w := bufio.NewWriterSize(pw, 1<<20)
		for i := 0; i < n; i++ {
			buf = buf[:0]
			buf = strconv.AppendInt(buf, int64(i), 10)
			buf = append(buf, ',')
			buf = strconv.AppendInt(buf, int64((i*7919)%customers), 10)
			buf = append(buf, ',')
			if i%40 != 0 {
				buf = strconv.AppendInt(buf, int64(i%100000)-50000, 10)
			}
			buf = append(buf, ',')
			secs := base + int64((i*7919)%(365*86400))
			// The lap's microsecond keeps updated_at unique past 31,536,000 rows.
			buf = time.Unix(secs, int64(i/(365*86400))*1000).UTC().AppendFormat(buf, "2006-01-02 15:04:05.000000+00")
			buf = append(buf, ',')
			buf = append(buf, fnRegions[i%len(fnRegions)]...)
			buf = append(buf, ',')
			if i%20 != 0 {
				buf = append(buf, "User"...)
				buf = strconv.AppendInt(buf, int64(i), 10)
				buf = append(buf, "@Example.COM"...)
			}
			buf = append(buf, ',')
			buf = strconv.AppendInt(buf, int64(i%20+1), 10)
			buf = append(buf, ',')
			buf = strconv.AppendFloat(buf, float64(i%9973)/8, 'f', -1, 64)
			buf = append(buf, '\n')
			w.Write(buf)
		}
		w.Flush()
		pw.Close()
	}()
	started := time.Now()
	tag, err := conn.PgConn().CopyFrom(ctx, pr, `COPY bench.events FROM STDIN WITH (FORMAT csv)`)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("COPY %d rows in %v", tag.RowsAffected(), time.Since(started).Round(time.Millisecond))
	for _, q := range []string{
		`ALTER TABLE bench.events ADD PRIMARY KEY (event_id)`,
		`CREATE INDEX events_updated_at ON bench.events (updated_at)`,
		`VACUUM ANALYZE bench.events`,
		`CHECKPOINT`,
	} {
		if _, err := conn.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	var size string
	conn.QueryRow(ctx, `SELECT pg_size_pretty(pg_total_relation_size('bench.events'))`).Scan(&size)
	t.Logf("bench.events: %d rows, %s with indexes", n, size)
}
