package sources

import (
	"context"
	"fmt"
	"os"
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// With ARTIO_TEST_PG_DSN set to a Postgres the test may write a scratch table
// in, scanPgx must stage exactly the cells scanRows does, nulls, infinities,
// dates before 2000 and integer columns read as floats included.
func TestScanPgxMatchesScanRows(t *testing.T) {
	dsn := os.Getenv("ARTIO_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("set ARTIO_TEST_PG_DSN to compare the native Postgres read with database/sql")
	}
	ctx := context.Background()
	db, err := openSQL("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		`DROP TABLE IF EXISTS artio_pgx_scratch`,
		`CREATE TABLE artio_pgx_scratch (id bigint, i4 int, i2 smallint, d8 double precision, f4 real, b boolean,
			tz timestamptz, ts timestamp, dt date, tx text, vc varchar(20), ch char(5))`,
		`INSERT INTO artio_pgx_scratch VALUES
			(1, 2, 3, 1.5, 2.5, true, '2026-11-10 01:02:03.123456+05', '1999-12-31 23:59:59.999999', '1999-12-31', 'hello', 'wörld', 'ab'),
			(-9223372036854775807, -2147483648, -32768, 'NaN', '-Infinity', false, 'infinity', '-infinity', 'infinity', '', '', ''),
			(NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
			(4, 5, 6, -0.0, 3.4e38, true, '1969-07-20 20:17:40+00', '2000-01-01 00:00:00', '1970-01-01', 'a''b', 'x y', 'abcde')`,
	} {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	defer db.ExecContext(ctx, `DROP TABLE IF EXISTS artio_pgx_scratch`)

	run := func(name, query string, kinds []frame.Kind) {
		fields := make([]frame.Field, len(kinds))
		for i, k := range kinds {
			fields[i] = frame.Field{Name: fmt.Sprint("c", i), Kind: k}
		}
		collect := func(read func(emit func(*frame.Frame, error) bool) bool) []string {
			var out []string
			read(func(f *frame.Frame, err error) bool {
				if err != nil {
					t.Fatalf("%s: %v", name, err)
				}
				for r := 0; r < f.NumRows(); r++ {
					out = append(out, fmt.Sprint(f.Row(r)))
				}
				return true
			})
			return out
		}
		want := collect(func(emit func(*frame.Frame, error) bool) bool {
			rows, err := db.QueryContext(ctx, query)
			if err != nil {
				t.Fatal(err)
			}
			scanRows(rows, fields, kinds, nil, 3, emit) // 3: batches split mid-table
			return true
		})
		var handled bool
		got := collect(func(emit func(*frame.Frame, error) bool) bool {
			handled = scanPgx(ctx, db, query, fields, kinds, 3, emit)
			return handled
		})
		if !handled {
			t.Fatalf("%s: scanPgx declined a supported query", name)
		}
		if len(got) != len(want) {
			t.Fatalf("%s: %d rows, want %d", name, len(got), len(want))
		}
		for i := range want {
			if got[i] != want[i] {
				t.Errorf("%s row %d:\n got %s\nwant %s", name, i, got[i], want[i])
			}
		}
	}
	K := frame.Kind(0)
	_ = K
	run("typed", `SELECT id, i4, i2, d8, f4, b, tz, ts, dt, tx, vc, ch FROM artio_pgx_scratch ORDER BY id NULLS LAST`,
		[]frame.Kind{frame.KindInt, frame.KindInt, frame.KindInt, frame.KindFloat, frame.KindFloat, frame.KindBool,
			frame.KindTimestamp, frame.KindTimestamp, frame.KindDate, frame.KindString, frame.KindString, frame.KindString})
	run("ints as floats", `SELECT id, i4, i2 FROM artio_pgx_scratch ORDER BY id NULLS LAST`,
		[]frame.Kind{frame.KindFloat, frame.KindFloat, frame.KindFloat})

	// A column the native path does not take sends the whole query back.
	fields := []frame.Field{{Name: "c0", Kind: frame.KindString}}
	if scanPgx(ctx, db, `SELECT id FROM artio_pgx_scratch`, fields, []frame.Kind{frame.KindString}, 3,
		func(*frame.Frame, error) bool { t.Fatal("emitted from a declined query"); return false }) {
		t.Fatal("a bigint read as a string must be declined")
	}
}
