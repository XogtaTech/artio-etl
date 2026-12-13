package sources

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/predicate"
)

var pushCols = []contract.Column{
	{Name: "id", Type: "bigint", Keep: true},
	{Name: "i", Type: "bigint", Keep: true},
	{Name: "f", Type: "double", Keep: true},
	{Name: "s", Type: "string", Keep: true},
	{Name: "b", Type: "boolean", Keep: true},
	{Name: "d", Type: "decimal(18,2)", Keep: true},
	{Name: "ts", Type: "timestamp", Keep: true},
}

// writePushdownTable builds an Iceberg table with a column of every kind a
// filter meets and nulls scattered through all of them.
func writePushdownTable(t *testing.T) Catalogs {
	t.Helper()
	ctx := context.Background()
	cats := Catalogs{"lake": {Kind: "hadoop", Warehouse: t.TempDir()}}
	cat, err := openCatalog(ctx, "lake", cats["lake"])
	if err != nil {
		t.Fatal(err)
	}
	if err := cat.CreateNamespace(ctx, icetable.Identifier{"p"}, nil); err != nil {
		t.Fatal(err)
	}
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 2, Name: "i", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 3, Name: "f", Type: iceberg.PrimitiveTypes.Float64},
		iceberg.NestedField{ID: 4, Name: "s", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 5, Name: "b", Type: iceberg.PrimitiveTypes.Bool},
		iceberg.NestedField{ID: 6, Name: "d", Type: iceberg.MustDecimalTypeOf(18, 2)},
		iceberg.NestedField{ID: 7, Name: "ts", Type: iceberg.PrimitiveTypes.TimestampTz},
	)
	tbl, err := cat.CreateTable(ctx, icetable.Identifier{"p", "t"}, schema)
	if err != nil {
		t.Fatal(err)
	}
	as := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "i", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "f", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
		{Name: "s", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "b", Type: arrow.FixedWidthTypes.Boolean, Nullable: true},
		{Name: "d", Type: &arrow.Decimal128Type{Precision: 18, Scale: 2}, Nullable: true},
		{Name: "ts", Type: arrow.FixedWidthTypes.Timestamp_us, Nullable: true},
	}, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, as)
	defer b.Release()
	words := []string{"alpha", "beta", "gamma", "Alpha", "a_1", "delta", "be", "5"}
	base := time.Date(2026, 4, 30, 12, 0, 0, 0, time.UTC)
	for r := 0; r < 48; r++ {
		b.Field(0).(*array.Int64Builder).Append(int64(r))
		if r%7 == 3 {
			b.Field(1).(*array.Int64Builder).AppendNull()
		} else {
			b.Field(1).(*array.Int64Builder).Append(int64((r*7)%40 - 20))
		}
		if r%9 == 4 {
			b.Field(2).(*array.Float64Builder).AppendNull()
		} else {
			b.Field(2).(*array.Float64Builder).Append(float64(r%9)*1.25 - 5)
		}
		if r%8 == 5 {
			b.Field(3).(*array.StringBuilder).AppendNull()
		} else {
			b.Field(3).(*array.StringBuilder).Append(words[r%len(words)])
		}
		if r%6 == 1 {
			b.Field(4).(*array.BooleanBuilder).AppendNull()
		} else {
			b.Field(4).(*array.BooleanBuilder).Append(r%3 == 0)
		}
		if r%10 == 6 {
			b.Field(5).(*array.Decimal128Builder).AppendNull()
		} else {
			cents := int64((r * 137) % 3000)
			if r%8 == 1 {
				cents = 1234
			}
			b.Field(5).(*array.Decimal128Builder).Append(decimal128.FromI64(cents))
		}
		if r%11 == 8 {
			b.Field(6).(*array.TimestampBuilder).AppendNull()
		} else {
			b.Field(6).(*array.TimestampBuilder).Append(arrow.Timestamp(base.Add(time.Duration(r) * 6 * time.Hour).UnixMicro()))
		}
	}
	rec := b.NewRecord()
	defer rec.Release()
	rdr, err := array.NewRecordReader(as, []arrow.Record{rec})
	if err != nil {
		t.Fatal(err)
	}
	defer rdr.Release()
	txn := tbl.NewTransaction()
	if err := txn.Append(ctx, rdr, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := txn.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	return cats
}

func idsOf(t *testing.T, f *frame.Frame) []int64 {
	t.Helper()
	var out []int64
	idx := -1
	for i, fl := range f.Fields {
		if fl.Name == "id" {
			idx = i
		}
	}
	if idx < 0 {
		t.Fatal("no id column")
	}
	for i := 0; i < f.NumRows(); i++ {
		out = append(out, f.Col(idx).At(i).I)
	}
	return out
}

// Every filter, however it is split between the Iceberg scan and the engine,
// returns exactly the rows the engine alone returns over the whole table.
func TestIcebergPushdownNeverChangesTheAnswer(t *testing.T) {
	cats := writePushdownTable(t)
	src := contract.Source{Kind: "iceberg", Catalog: "lake", Table: "p.t"}

	all, _, err := Read(src, pushCols, nil, cats)
	if err != nil {
		t.Fatal(err)
	}
	index := map[string]int{}
	for i, fl := range all.Fields {
		index[fl.Name] = i
	}

	type tc struct {
		filter string
		pushed bool // wholly handled by the Iceberg scan
	}
	cases := []tc{
		// translatable, and exact: pushed
		{"i > 5", true}, {"i <= -5", true}, {"i = 7", true}, {"i != 7", true}, {"i BETWEEN -5 AND 5", true},
		{"i NOT BETWEEN -5 AND 5", true}, {"i IN (1, 2, 3, -20)", true}, {"i NOT IN (1, 2, 3)", true},
		{"f > -2.5", true}, {"f >= 0 AND f < 3", true}, {"f IN (1.25, 2.5)", true}, {"f = 2.5", true},
		{"s = 'alpha'", true}, {"s != 'alpha'", true}, {"s > 'b'", true}, {"s IN ('alpha', 'beta')", true},
		{"s NOT IN ('alpha')", true}, {"s LIKE 'al%'", false}, {"s IS NULL", true}, {"s IS NOT NULL", true},
		{"b = true", true}, {"b = false", true}, {"b != true", true},
		{"i > 0 AND s = 'alpha'", true}, {"i > 10 OR s = 'beta'", true}, {"NOT (i > 5)", true},
		{"NOT (i > 5 AND s = 'alpha')", true}, {"i IS NULL OR i > 10", true}, {"5 < i", true}, {"NOT (i IN (1, 2, 7))", true}, {"i != 7 OR s IS NULL", true},
		{"(i > 3 OR s = 'beta') AND NOT (f < 0)", true}, {"NOT (i NOT IN (1, 2, 3, -20))", true},
		// not expressible in Iceberg, or not the same in Iceberg: kept by the engine
		{"s LIKE '%ha'", false}, {"s LIKE 'a_%'", false}, {"s NOT LIKE 'al%'", false}, {"s ILIKE 'AL%'", false},
		{"i + 1 > 5", false}, {"i > f", false}, {"upper(s) = 'ALPHA'", false}, {"coalesce(i, 0) > 5", false},
		{"CASE WHEN i > 0 THEN 1 ELSE 0 END = 1", false}, {"i = NULL", false}, {"i <> NULL", false},
		{"s = 5", false}, {"i = '5'", false}, {"s2 IS NULL", false}, // s2: not a column at all, see below
		{"d > 10", false}, {"d = 12.34", false}, {"d BETWEEN 1 AND 20", false},
		{"ts > '2026-05-01'", false}, {"ts >= '2026-05-01 12:00:00'", false}, {"ts BETWEEN '2026-05-01' AND '2026-05-02'", false},
		{"i > 5.5", false}, {"f < 1e1", true}, {"b = 'true'", false}, {"b", false},
		// a mix: the pushable parts go, the rest stays, the answer is the same
		{"i > 0 AND i + 1 < 10 AND s = 'alpha'", false}, {"d > 10 AND i < 5", false},
		{"ts > '2026-05-01' AND s LIKE 'al%' AND s != 'beta'", false},
		// Spark spellings with no Iceberg equivalent (null-safe equality, RE2 matching,
		// a user escape, a column as the pattern, a parameterised cast): the default
		// for a node the pushdown does not know is that it stays in the engine
		{"i IS DISTINCT FROM 7", false}, {"i IS NOT DISTINCT FROM 7", false}, {"s <=> 'alpha'", false},
		{"i IS DISTINCT FROM NULL", false}, {"NOT (s IS NOT DISTINCT FROM 'alpha')", false},
		{"s RLIKE '^al'", false}, {"s NOT RLIKE 'beta'", false}, {"s REGEXP 'a$'", false},
		{"s NOT LIKE 'al!%' ESCAPE '!'", false}, {"s LIKE s", false}, {"CAST(d AS DECIMAL(10,1)) > 10", false},
		{"i > 0 AND s IS DISTINCT FROM 'beta'", false}, {"i IS DISTINCT FROM 7 AND i > 0 AND s = 'alpha'", false},
		// the shapes added when the filter language closed its gaps with Spark: a comparison as the
		// operand of IS DISTINCT FROM, Java-only regex syntax (lookaround, possessive, \p), a per-row
		// pattern with ESCAPE, and a literal whose backslash Spark's lexer drops. None has a node
		// the sources know except the last, which is an ordinary LIKE
		{"i = 7 IS DISTINCT FROM b", false}, {"b IS DISTINCT FROM i = 7", false}, {"i > 0 AND i = 7 IS NOT DISTINCT FROM b", false},
		{"i BETWEEN 0 AND 5 AND s IS DISTINCT FROM 'beta'", false}, {"s <=> 'alpha' AND i > 0", false},
		{"s RLIKE '(?<=a)l'", false}, {"s RLIKE 'a++l'", false}, {`s RLIKE '\\p{L}+'`, false}, {"s RLIKE '[[:alpha:]]'", false},
		{"s LIKE s ESCAPE '!'", false}, {"s NOT LIKE concat(s, '!%') ESCAPE '!'", false}, {`s LIKE 'al\p%'`, false},
		{"CAST(s AS VARCHAR(2)) = 'alpha'", false},
	}
	for _, c := range cases {
		if c.filter == "s2 IS NULL" {
			continue
		}
		e, err := predicate.Compile(c.filter)
		if err != nil {
			t.Fatalf("%s: %v", c.filter, err)
		}
		var want []int64
		for r, row := range all.Rows() {
			keep, err := e.Eval(row, index)
			if err != nil {
				t.Fatalf("%s: %v", c.filter, err)
			}
			if keep {
				want = append(want, all.Col(0).At(r).I)
			}
		}

		_, residual, err := splitIcebergFilters([]string{c.filter}, pushCols)
		if err != nil {
			t.Fatalf("%s: %v", c.filter, err)
		}
		if c.pushed && len(residual) > 0 {
			t.Errorf("%s: expected to be pushed whole, %d conjunct(s) stayed in the engine", c.filter, len(residual))
		}
		if !c.pushed && len(residual) == 0 {
			t.Errorf("%s: expected part of it to stay in the engine", c.filter)
		}

		s, err := Open(src, pushCols, nil, cats, ReadOptions{Filters: []string{c.filter}})
		if err != nil {
			t.Fatalf("%s: open: %v", c.filter, err)
		}
		got, err := frame.Collect(s.Batches)
		if err != nil {
			t.Fatalf("%s: read: %v", c.filter, err)
		}
		if got == nil {
			got = frame.New(s.Fields)
		}
		if fmt.Sprint(idsOf(t, got)) != fmt.Sprint(want) {
			t.Errorf("%s: scan returned ids %v, engine alone keeps %v", c.filter, idsOf(t, got), want)
		}
		if len(want) == 0 && c.filter != "i = NULL" && c.filter != "i <> NULL" {
			t.Errorf("%s keeps no rows: the comparison proves nothing", c.filter)
		}
	}
}

// A row limit counts rows the filter keeps, so it must not be applied before
// the part of the filter the engine runs.
func TestALimitIsAppliedAfterTheEnginesShareOfTheFilter(t *testing.T) {
	cats := writePushdownTable(t)
	src := contract.Source{Kind: "iceberg", Catalog: "lake", Table: "p.t"}
	s, err := Open(src, pushCols, nil, cats, ReadOptions{Filters: []string{"i + 0 > -100"}, Limit: 5})
	if err != nil {
		t.Fatal(err)
	}
	got, err := frame.Collect(s.Batches)
	if err != nil {
		t.Fatal(err)
	}
	if got.NumRows() != 5 {
		t.Errorf("limit 5 over a filter keeping most rows returned %d", got.NumRows())
	}
}

// The JDBC side: what is sent to the database is only what the database
// would answer the way the engine does.
func TestJDBCPushesOnlyWhatTheDatabaseAnswersIdentically(t *testing.T) {
	cols := []contract.Column{
		{Name: "id", Type: "bigint", Keep: true},
		{Name: "price", Type: "decimal(18,2)", Keep: true},
		{Name: "score", Type: "double", Keep: true},
		{Name: "name", Type: "string", Keep: true},
		{Name: "active", Type: "boolean", Keep: true},
		{Name: "created", Type: "timestamp", Keep: true},
		{Name: "day", Type: "date", Keep: true},
		{Name: "shown", Type: "string", Alias: "label", Keep: true},
	}
	src := contract.Source{Kind: "jdbc", Table: "t"}
	type tc struct {
		driver, filter string
		pushed         bool
	}
	cases := []tc{
		{"pgx", "id > 5", true}, {"pgx", "id <= -5", true}, {"pgx", "id IN (1, 2)", true}, {"pgx", "id BETWEEN 1 AND 9", true},
		{"pgx", "id > 5.5", true}, {"pgx", "id IS NULL", true},
		{"pgx", "price > 10", true}, {"pgx", "price = 12.34", true}, {"pgx", "price >= 1e1", false},
		{"pgx", "price > '10'", false}, {"pgx", "id = '5'", false}, {"pgx", "id > 1e1", false},
		{"pgx", "score > 0.5", true}, {"pgx", "score > 1e3", true},
		{"pgx", "name = 'x'", true}, {"pgx", "name != 'x'", true}, {"pgx", "name IN ('a', 'b')", true},
		{"pgx", "name LIKE 'a%'", true}, {"pgx", "name > 'b'", false}, {"pgx", "name BETWEEN 'a' AND 'b'", false},
		{"pgx", "name = 5", false}, {"pgx", `name LIKE 'a\\_%'`, false}, {"pgx", `name = 'a\\b'`, false}, {"pgx", "name ILIKE 'a%'", false},
		{"pgx", "active = true", true}, {"pgx", "active = 'true'", false}, {"pgx", "active", false},
		{"pgx", "created > '2026-05-01'", false}, {"pgx", "day = '2026-05-01'", false},
		{"pgx", "id + 1 > 5", false}, {"pgx", "id > price", false}, {"pgx", "upper(name) = 'X'", false},
		{"pgx", "id = NULL", false}, {"pgx", "label = 'x'", false}, {"pgx", "missing = 1", false},
		{"pgx", "NOT (id > 5 AND name = 'x')", true}, {"pgx", "id > 5 OR created > '2026-05-01'", false},
		{"clickhouse", "name > 'b'", true}, {"clickhouse", "name BETWEEN 'a' AND 'b'", true},
		{"trino", "name > 'b'", true}, {"snowflake", "name = 'x'", true}, {"databricks", "name = 'x'", true},
		{"mysql", "name = 'x'", false}, {"mysql", "name LIKE 'a%'", false}, {"mysql", "name IN ('a')", false},
		{"mysql", "id > 5", true}, {"mysql", "active = true", true},
		{"sqlserver", "name = 'x'", false}, {"sqlserver", "active = true", false}, {"sqlserver", "id > 5", true},
		// null-safe comparison, RLIKE (a database's regex dialect is not RE2), a user ESCAPE and a
		// column pattern are never sent: every driver's version of them differs from the engine's
		{"pgx", "id IS DISTINCT FROM 5", false}, {"pgx", "name IS NOT DISTINCT FROM 'x'", false}, {"mysql", "id <=> 5", false},
		{"pgx", "name RLIKE '^a'", false}, {"pgx", "name NOT REGEXP 'a'", false}, {"clickhouse", "name RLIKE 'a'", false},
		{"pgx", "name LIKE 'a!%' ESCAPE '!'", false}, {"pgx", "name LIKE label", false}, {"pgx", "CAST(price AS DECIMAL(10,1)) > 1", false},
		{"pgx", "id > 5 AND name RLIKE 'a'", false},
		// the shapes added when the filter language closed its gaps with Spark (see the Iceberg cases)
		{"pgx", "id = 5 IS DISTINCT FROM active", false}, {"pgx", "id > 5 AND id = 5 IS NOT DISTINCT FROM active", false},
		{"pgx", "name RLIKE '(?<=a)b'", false}, {"pgx", `name RLIKE '\\p{L}'`, false}, {"mysql", "name RLIKE 'a++b'", false},
		{"pgx", "name LIKE label ESCAPE '!'", false}, {"pgx", `name LIKE 'a\y%'`, true}, {"pgx", "CAST(name AS VARCHAR(2)) = 'ab'", false},
	}
	for _, c := range cases {
		pushed, residual, err := splitJDBCFilters(src, cols, c.driver, []string{c.filter})
		if err != nil {
			t.Fatalf("%s %s: %v", c.driver, c.filter, err)
		}
		if c.pushed && (len(residual) > 0 || len(pushed) == 0) {
			t.Errorf("%s: %s should be pushed whole (pushed %v, kept %d)", c.driver, c.filter, pushed, len(residual))
		}
		if !c.pushed && len(residual) == 0 {
			t.Errorf("%s: %s must stay in the engine, but was pushed as %v", c.driver, c.filter, pushed)
		}
		// Whatever is pushed must render to SQL without error.
		query, _, err := buildQueryWithFilters(src, cols, contract.Connection{}, pushed, c.driver, 0)
		if err != nil {
			t.Errorf("%s: %s: %v", c.driver, c.filter, err)
		}
		if len(pushed) > 0 && !strings.Contains(query, "WHERE") {
			t.Errorf("%s: %s pushed but the query has no WHERE: %s", c.driver, c.filter, query)
		}
	}

	// A conjunction splits: the clean part goes to the database, the rest stays.
	pushed, residual, _ := splitJDBCFilters(src, cols, "pgx",
		[]string{"id > 5 AND created > '2026-05-01' AND name = 'x'"})
	if len(pushed) != 2 || len(residual) != 1 {
		t.Errorf("want 2 pushed and 1 kept, got %v / %d", pushed, len(residual))
	}
	pushed, residual, _ = splitJDBCFilters(src, cols, "pgx",
		[]string{"id > 5 AND name IS DISTINCT FROM 'x' AND name RLIKE 'a' AND name = 'y'"})
	if len(pushed) != 2 || len(residual) != 2 {
		t.Errorf("want id > 5 and name = 'y' pushed and the two new shapes kept, got %v / %d", pushed, len(residual))
	}
	pushed, residual, _ = splitJDBCFilters(src, cols, "pgx",
		[]string{"id > 5 AND id = 5 IS DISTINCT FROM active AND name LIKE label ESCAPE '!' AND name = 'y'"})
	if len(pushed) != 2 || len(residual) != 2 {
		t.Errorf("want id > 5 and name = 'y' pushed, a comparison-operand IS DISTINCT FROM and a per-row ESCAPE kept; got %v / %d", pushed, len(residual))
	}
}

// A timestamp or date comparison goes to Postgres only when the database's own
// column type is known and agrees with the declared one, and the literal is an
// ISO date or a zone-less date-time. Everything else stays in the engine, and
// no other dialect takes one.
func TestPostgresTakesTemporalConjunctsOnlyWhereTheAnswersAgree(t *testing.T) {
	cols := []contract.Column{
		{Name: "created", Type: "timestamp", Keep: true},
		{Name: "day", Type: "date", Keep: true},
		{Name: "id", Type: "bigint", Keep: true},
	}
	src := contract.Source{Kind: "jdbc", Table: "t"}
	real := map[string]string{"created": "timestamptz", "day": "date"}
	type tc struct {
		driver, filter string
		types          map[string]string
		pushed         bool
	}
	for _, c := range []tc{
		{"pgx", "created >= '2026-03-01'", real, true},
		{"pgx", "created < '2026-06-01 12:30:00'", real, true},
		{"pgx", "created BETWEEN '2026-03-01' AND '2026-04-01T00:00:00'", real, true},
		{"pgx", "created IN ('2026-03-01', '2026-03-02')", real, true},
		{"pgx", "created = '2026-03-01'", map[string]string{"created": "timestamp"}, true},
		{"pgx", "day >= '2026-03-01'", real, true},
		// no type from the database: stay in the engine
		{"pgx", "created >= '2026-03-01'", nil, false},
		// a zone in the text means different things against timestamp and timestamptz
		{"pgx", "created >= '2026-03-01T00:00:00+05:00'", real, false},
		{"pgx", "created >= '2026-03-01T00:00:00Z'", real, false},
		// declared timestamp over a database date, and the reverse, are not the same comparison
		{"pgx", "created >= '2026-03-01 10:00:00'", map[string]string{"created": "date"}, false},
		{"pgx", "day >= '2026-03-01'", map[string]string{"day": "timestamptz"}, false},
		// a date column against a date-time, an invalid date, a number
		{"pgx", "day >= '2026-03-01 10:00:00'", real, false},
		{"pgx", "created >= '2026-02-30'", real, false},
		{"pgx", "created >= 5", real, false},
		// other dialects never
		{"mysql", "created >= '2026-03-01'", real, false},
		{"sqlserver", "created >= '2026-03-01'", real, false},
		{"oracle", "day >= '2026-03-01'", real, false},
	} {
		pushed, residual, err := splitJDBCFiltersTyped(src, cols, c.driver, []string{c.filter}, c.types)
		if err != nil {
			t.Fatalf("%s %s: %v", c.driver, c.filter, err)
		}
		if c.pushed && (len(residual) > 0 || len(pushed) == 0) {
			t.Errorf("%s: %s should be pushed (pushed %v, kept %d)", c.driver, c.filter, pushed, len(residual))
		}
		if !c.pushed && len(residual) == 0 {
			t.Errorf("%s: %s must stay in the engine, but was pushed as %v", c.driver, c.filter, pushed)
		}
		if c.pushed {
			q, _, err := buildQueryWithFilters(src, cols, contract.Connection{}, pushed, c.driver, 0)
			if err != nil || !strings.Contains(q, "WHERE") {
				t.Errorf("%s: pushed but the query is %q, %v", c.filter, q, err)
			}
		}
	}
}
