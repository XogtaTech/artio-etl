package runner

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime/pprof"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/sources"
)

// The fourth round: function-heavy shapes, end to end through Run.
//
// The three earlier rounds measured operators, then five simple daily shapes.
// These seven shapes spend their time in the function library instead: a wide
// scalar block across every family, a filter-heavy block, a wide window, a wide
// aggregate, an explode, a join-window-aggregate, and one document chaining
// them. scripts/duckdb_fnbench.py runs the same seven in DuckDB over the same
// Parquet files, scripts/polars_fnbench.py the idiomatic ones in Polars, and
// scripts/fnbench_compare.py proves the outputs equal before any timing counts.
//
// Environment, on top of the gaps test's ARTIO_GAPS_ROWS, ARTIO_GAPS_DIR and
// ARTIO_GAPS_WRITERS:
//
//	ARTIO_GAPS_SHAPES      comma-separated shape names; default all
//	ARTIO_GAPS_REUSE=1     keep the lake already under ARTIO_GAPS_DIR
//	ARTIO_GAPS_REPS        runs per shape (default 1); the first is the warm-up
//	ARTIO_GAPS_CPUPROFILE  a directory; each shape's runs are profiled into it
//
//	ARTIO_GAPS_ROWS=5000000 ARTIO_GAPS_DIR=/tmp/gaps-fn go test ./internal/runner/ -run GapsFunction -v -count=1 -timeout 60m
func TestGapsFunctionShapes(t *testing.T) {
	rowsEnv := os.Getenv("ARTIO_GAPS_ROWS")
	if rowsEnv == "" {
		t.Skip("set ARTIO_GAPS_ROWS to run the function-heavy shapes")
	}
	n, err := strconv.Atoi(rowsEnv)
	if err != nil || n < 1 {
		t.Fatalf("ARTIO_GAPS_ROWS=%q is not a row count", rowsEnv)
	}
	dir := os.Getenv("ARTIO_GAPS_DIR")
	if dir == "" {
		dir = t.TempDir()
	}
	writers, _ := strconv.Atoi(os.Getenv("ARTIO_GAPS_WRITERS"))
	reps, _ := strconv.Atoi(os.Getenv("ARTIO_GAPS_REPS"))
	reps = max(reps, 1)
	lake := filepath.Join(dir, "lake")
	cats := sources.Catalogs{"lake": {Kind: "hadoop", Warehouse: lake, Access: "readwrite"}}
	if os.Getenv("ARTIO_GAPS_REUSE") == "" {
		os.RemoveAll(lake)
		if err := os.MkdirAll(lake, 0o755); err != nil {
			t.Fatal(err)
		}
		built := time.Now()
		writeFnTables(t, cats, n)
		t.Logf("tables: %d events, %d customers, built in %v under %s", n, max(n/20, 1), time.Since(built).Round(time.Millisecond), lake)
	}

	want := map[string]bool{}
	for _, s := range strings.Split(os.Getenv("ARTIO_GAPS_SHAPES"), ",") {
		if s = strings.TrimSpace(s); s != "" {
			want[s] = true
		}
	}
	profDir := os.Getenv("ARTIO_GAPS_CPUPROFILE")
	if profDir != "" {
		if err := os.MkdirAll(profDir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	tsvPath := filepath.Join(dir, fmt.Sprintf("fn-go-%dw.tsv", max(writers, 1)))
	tsv, err := os.OpenFile(tsvPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer tsv.Close()

	for _, sh := range fnShapes(n) {
		if len(want) > 0 && !want[sh.name] {
			continue
		}
		out := filepath.Join(dir, "out-fn", fmt.Sprintf("go%dw", max(writers, 1)), sh.name)
		if profDir != "" {
			f, err := os.Create(filepath.Join(profDir, sh.name+".prof"))
			if err != nil {
				t.Fatal(err)
			}
			if err := pprof.StartCPUProfile(f); err != nil {
				t.Fatal(err)
			}
			defer f.Close()
		}
		for rep := 0; rep < reps; rep++ {
			os.RemoveAll(out)
			started := time.Now()
			res, err := Run(sh.doc, Options{Catalogs: cats, Warehouse: out, Format: "parquet", TargetWriters: writers})
			took := time.Since(started)
			if err != nil {
				if profDir != "" {
					pprof.StopCPUProfile()
				}
				t.Fatalf("%s: %v", sh.name, err)
			}
			if res.Status != "succeeded" {
				t.Fatalf("%s: status=%s failure=%+v", sh.name, res.Status, res.Failure)
			}
			rowsOut := 0
			for _, w := range res.Targets {
				rowsOut += w.RowCount
			}
			line := fmt.Sprintf("%s\t%d\t%d\t%d\t%d\t%.0f", sh.name, rep, n, rowsOut, took.Milliseconds(), float64(n)/took.Seconds())
			fmt.Fprintln(tsv, line)
			t.Logf("fn %-14s rep=%d rows_in=%-9d rows_out=%-9d %8v", sh.name, rep, n, rowsOut, took.Round(time.Millisecond))
		}
		if profDir != "" {
			pprof.StopCPUProfile()
		}
	}
}

type fnShape struct {
	name string
	doc  *contract.Document
}

func fnShapes(n int) []fnShape {
	return []fnShape{
		{"scalar_wide", fnScalarWide()},
		{"scalar_extra", fnScalarExtra()},
		{"filter_heavy", fnFilterHeavy(n)},
		{"window_wide", fnWindowWide()},
		{"aggregate_wide", fnAggregateWide(n)},
		{"explode_agg", fnExplodeAgg()},
		{"join_window_agg", fnJoinWindowAgg()},
		{"everything", fnEverything(n)},
	}
}

// fnTypes is the declared type of each events column, which a transform
// carries as the type of the column it reads.
var fnTypes = map[string]string{
	"event_id": "bigint", "cust_id": "bigint", "amount_cents": "bigint", "updated_at": "timestamp",
	"region": "string", "email": "string", "payload": "string", "tags": "array<string>",
	"qty": "bigint", "price": "double", "discount": "double", "created_at": "timestamp",
	"ship_date": "string", "note": "string", "flag": "boolean", "code": "string",
	"sep": "string",
}

func lit(v any) contract.Arg       { return contract.Arg{Kind: "literal", Value: v} }
func colArg(c string) contract.Arg { return contract.Arg{Kind: "column", Value: c} }

// keep passes a column through; tx computes a function of one under an alias.
func keep(name string) contract.Column {
	return contract.Column{Name: name, Type: fnTypes[name], Keep: true}
}
func tx(src, alias, fn string, args ...contract.Arg) contract.Column {
	return contract.Column{
		Name: src, Alias: alias, Type: fnTypes[src], Keep: true,
		Transform: &contract.Transform{Fn: fn, Args: args},
	}
}
func win(src, alias, fn string, part []string, order []contract.WindowOrder, args ...contract.Arg) contract.Column {
	return contract.Column{
		Name: src, Alias: alias, Type: fnTypes[src], Keep: true,
		Transform: &contract.Transform{Fn: fn, Args: args, Window: &contract.Window{PartitionBy: part, OrderBy: order}},
	}
}

func fnEvents(filters []string, cols ...contract.Column) contract.Block {
	return contract.Block{
		Name:    "df_events",
		Source:  contract.Source{Kind: "iceberg", Catalog: "lake", Table: "bench.events"},
		Columns: cols, Filters: filters,
	}
}

func fnDoc(name string, blocks []contract.Block, joins []contract.Join, target string) *contract.Document {
	d := gapsDoc(name, blocks, joins, []contract.Target{{Block: target, Table: "out." + name, Load: contract.Load{Mode: "overwrite"}}})
	d.Version = "1.7"
	return d
}

// 1. scalar-wide: one block, every function family, one function per column.
func fnScalarWide() *contract.Document {
	cols := []contract.Column{
		keep("event_id"), keep("cust_id"), keep("email"), keep("region"), keep("created_at"), keep("discount"),
		// strings
		tx("email", "s_upper", "upper"),
		tx("email", "s_lower", "lower"),
		tx("note", "s_trim", "trim"),
		tx("email", "s_substring", "substring", lit(2), lit(5)),
		tx("sep", "s_concat_ws", "concat_ws", colArg("email"), colArg("region")),
		tx("region", "s_lpad", "lpad", lit(6), lit("*")),
		tx("email", "s_replace", "replace", lit("Example"), lit("Sample")),
		tx("email", "s_split_part", "split_part", lit("@"), lit(2)),
		tx("note", "s_regexp_replace", "regexp_replace", lit("[0-9]+"), lit("#")),
		tx("note", "s_regexp_extract", "regexp_extract", lit("ref=([A-Z]+-[0-9]+)"), lit(1)),
		tx("note", "s_initcap", "initcap"),
		tx("email", "s_length", "length"),
		tx("email", "s_md5", "md5"),
		tx("email", "s_sha2", "sha2", lit(256)),
		// datetime
		tx("updated_at", "d_format", "date_format", lit("yyyy-MM-dd HH:mm")),
		tx("updated_at", "d_trunc", "date_trunc", lit("month")),
		tx("updated_at", "d_datediff", "datediff", colArg("created_at")),
		tx("updated_at", "d_add_months", "add_months", lit(3)),
		tx("updated_at", "d_unix", "unix_timestamp"),
		tx("updated_at", "d_year", "year"),
		tx("updated_at", "d_month", "month"),
		tx("updated_at", "d_dow", "dayofweek"),
		tx("ship_date", "d_to_date", "to_date", lit("yyyy-MM-dd")),
		tx("updated_at", "d_tsadd", "timestampadd", lit("HOUR"), lit(36)),
		tx("updated_at", "d_last_day", "last_day"),
		// math
		tx("price", "m_round", "round", lit(2)),
		tx("price", "m_bround", "bround", lit(2)),
		tx("amount_cents", "m_abs", "abs"),
		tx("amount_cents", "m_pmod", "pmod", lit(7)),
		tx("price", "m_greatest", "greatest", colArg("discount")),
		tx("price", "m_least", "least", colArg("discount")),
		tx("qty", "m_ln", "ln"),
		tx("price", "m_sqrt", "sqrt"),
		// conditional
		tx("amount_cents", "c_coalesce", "coalesce", lit(0)),
		tx("region", "c_nullif", "nullif", lit("US")),
		tx("email", "c_nvl2", "nvl2", lit("has"), lit("none")),
		tx("flag", "c_if", "if", lit("vip"), lit("std")),
		// json
		tx("payload", "j_kind", "get_json_object", lit("$.k")),
		tx("payload", "j_nested", "get_json_object", lit("$.n.d")),
		// nested
		tx("tags", "n_contains", "array_contains", lit("t3")),
		tx("tags", "n_array_size", "array_size"),
		tx("tags", "n_try_element", "try_element_at", lit(2)),
		tx("tags", "n_join", "array_join", lit(",")),
		tx("tags", "n_sorted", "array_sort"),
		// casts
		tx("code", "k_try_int", "try_cast", lit("int")),
		tx("amount_cents", "k_str", "cast", lit("string")),
	}
	return fnDoc("fn_scalar_wide", []contract.Block{fnEvents(nil, cols...)}, nil, "df_events")
}

// 1b. scalar-extra: a second block of single-function columns over the families
// scalar-wide leaves out, so more of the library runs against DuckDB's answer.
func fnScalarExtra() *contract.Document {
	cols := []contract.Column{
		keep("event_id"), keep("email"), keep("region"), keep("price"), keep("qty"), keep("discount"),
		keep("amount_cents"), keep("code"), keep("tags"),
		tx("email", "e_reverse", "reverse"),
		tx("region", "e_repeat", "repeat", lit(2)),
		tx("email", "e_translate", "translate", lit("aeiou"), lit("AEIOU")),
		tx("email", "e_left", "left", lit(4)),
		tx("email", "e_right", "right", lit(4)),
		tx("region", "e_rpad", "rpad", lit(7), lit("-")),
		tx("note", "e_ltrim", "ltrim"),
		tx("note", "e_rtrim", "rtrim"),
		tx("email", "e_startswith", "startswith", lit("User1")),
		tx("email", "e_endswith", "endswith", lit("COM")),
		tx("email", "e_contains", "contains", lit("99")),
		tx("email", "e_instr", "instr", lit("@")),
		tx("email", "e_char_length", "char_length"),
		tx("region", "e_ascii", "ascii"),
		tx("email", "e_substring_index", "substring_index", lit("@"), lit(1)),
		tx("region", "e_hex", "hex"),
		tx("email", "e_levenshtein", "levenshtein", colArg("region")),
		tx("email", "e_concat", "concat", lit("-"), colArg("region")),
		tx("email", "e_base64", "base64"),
		tx("note", "e_regexp_count", "regexp_count", lit("[0-9]")),
		tx("note", "e_regexp_like", "regexp_like", lit("ref=AB-[0-4]")),
		tx("email", "e_sha1", "sha1"),
		tx("updated_at", "e_date_add", "date_add", lit(10)),
		tx("updated_at", "e_date_sub", "date_sub", lit(10)),
		tx("updated_at", "e_quarter", "quarter"),
		tx("updated_at", "e_weekofyear", "weekofyear"),
		tx("updated_at", "e_dayofyear", "dayofyear"),
		tx("updated_at", "e_dayofmonth", "dayofmonth"),
		tx("updated_at", "e_hour", "hour"),
		tx("updated_at", "e_minute", "minute"),
		tx("updated_at", "e_second", "second"),
		tx("updated_at", "e_weekday", "weekday"),
		tx("ship_date", "e_to_timestamp", "to_timestamp", lit("yyyy-MM-dd")),
		tx("price", "e_ceil", "ceil"),
		tx("price", "e_floor", "floor"),
		tx("discount", "e_exp", "exp"),
		tx("qty", "e_log10", "log10"),
		tx("qty", "e_log2", "log2"),
		tx("price", "e_cbrt", "cbrt"),
		tx("qty", "e_power", "power", lit(2)),
		tx("amount_cents", "e_signum", "signum"),
		tx("amount_cents", "e_negative", "negative"),
		tx("price", "e_atan2", "atan2", colArg("qty")),
		tx("discount", "e_degrees", "degrees"),
		tx("discount", "e_cos", "cos"),
		tx("discount", "e_tanh", "tanh"),
		tx("qty", "e_factorial", "factorial"),
		tx("qty", "e_shiftleft", "shiftleft", lit(2)),
		tx("qty", "e_shiftright", "shiftright", lit(1)),
		tx("qty", "e_bit_count", "bit_count"),
		tx("qty", "e_bin", "bin"),
		tx("amount_cents", "e_div", "div", lit(7)),
		tx("amount_cents", "e_mod", "mod", lit(7)),
		tx("price", "e_try_divide", "try_divide", colArg("discount")),
		tx("email", "e_ifnull", "ifnull", lit("n/a")),
		tx("email", "e_isnull", "isnull"),
		tx("email", "e_isnotnull", "isnotnull"),
		tx("discount", "e_nullifzero", "nullifzero"),
		tx("discount", "e_zeroifnull", "zeroifnull"),
		tx("tags", "e_array_distinct", "array_distinct"),
		tx("tags", "e_array_max", "array_max"),
		tx("tags", "e_array_min", "array_min"),
		tx("tags", "e_array_position", "array_position", lit("t3")),
		tx("tags", "e_array_remove", "array_remove", lit("t3")),
		tx("tags", "e_array_append", "array_append", lit("zz")),
		tx("tags", "e_size", "size"),
		tx("tags", "e_cardinality", "cardinality"),
		tx("tags", "e_last_tag", "try_element_at", lit(-1)),
		tx("tags", "e_slice", "slice", lit(1), lit(2)),
		tx("tags", "e_compact", "array_compact"),
		tx("amount_cents", "e_cast_double", "cast", lit("double")),
		tx("price", "e_cast_bigint", "cast", lit("bigint")),
		tx("flag", "e_cast_bool_str", "cast", lit("string")),
		tx("updated_at", "e_cast_date", "cast", lit("date")),
		tx("code", "e_try_bigint", "try_cast", lit("bigint")),
		tx("email", "e_try_int_email", "try_cast", lit("int")),
	}
	return fnDoc("fn_scalar_extra", []contract.Block{fnEvents(nil, cols...)}, nil, "df_events")
}

// 2. filter-heavy: ten filters the Iceberg scan can take, six it cannot.
func fnFilterHeavy(n int) *contract.Document {
	push := []string{
		"event_id >= 1000",
		fmt.Sprintf("event_id < %d", n-1000),
		"amount_cents > -40000",
		"amount_cents <= 45000",
		"region <> 'MEA'",
		"region IN ('US','EU','APAC','LATAM','UK','CA')",
		"updated_at >= '2026-01-15'",
		"updated_at < '2026-12-01'",
		"cust_id BETWEEN 10 AND " + strconv.Itoa(max(n/20, 1)-10),
		"qty >= 2",
	}
	cols := []contract.Column{
		keep("event_id"), keep("cust_id"), keep("amount_cents"), keep("region"), keep("email"), keep("qty"), keep("price"), keep("discount"),
		tx("email", "email_lower", "lower"),
		tx("region", "region_lower", "lower"),
		tx("updated_at", "month", "month"),
	}
	b := fnEvents(push, cols...)
	engine := []string{
		"email LIKE 'User%9@example.com' OR email LIKE '%1@Example.COM' OR email LIKE '%3@Example.COM'",
		"email RLIKE '^User[0-9]*[1-8]@'",
		"qty IN (2, 4, 6, 8, 10, 12, 14, 16, 18, 20)",
		"price BETWEEN 100 AND 1100",
		"CASE WHEN amount_cents IS NULL THEN 0 WHEN amount_cents < 0 THEN 1 ELSE 2 END <> 1",
		"discount IS DISTINCT FROM 0.05",
		"(amount_cents * qty) % 3 = 0",
	}
	j := contract.Join{Name: "df_filtered", Left: "df_events", Type: "passthrough", Filters: engine}
	return fnDoc("fn_filter_heavy", []contract.Block{b}, []contract.Join{j}, "df_filtered")
}

var fnByTime = []contract.WindowOrder{{Column: "updated_at"}}

// 3. window-wide: every window function the engine has, over cust_id by time,
// then a filter on two of them. Aggregate-over-window (sum OVER) is probed in
// TestGapsAggregateOverWindowIsAbsent.
func fnWindowWide() *contract.Document {
	part := []string{"cust_id"}
	cols := []contract.Column{
		keep("event_id"), keep("cust_id"), keep("amount_cents"), keep("updated_at"),
		win("updated_at", "w_row_number", "row_number", part, fnByTime),
		win("updated_at", "w_rank", "rank", part, fnByTime),
		win("updated_at", "w_dense_rank", "dense_rank", part, fnByTime),
		win("updated_at", "w_percent_rank", "percent_rank", part, fnByTime),
		win("updated_at", "w_cume_dist", "cume_dist", part, fnByTime),
		win("updated_at", "w_ntile", "ntile", part, fnByTime, lit(4)),
		win("amount_cents", "w_lag", "lag", part, fnByTime, lit(1)),
		win("amount_cents", "w_lead", "lead", part, fnByTime, lit(1), lit(0)),
		win("amount_cents", "w_first", "first_value", part, fnByTime),
		win("amount_cents", "w_last", "last_value", part, fnByTime),
		win("amount_cents", "w_nth", "nth_value", part, fnByTime, lit(2)),
	}
	j := contract.Join{Name: "df_changed", Left: "df_events", Type: "passthrough",
		Filters: []string{"w_row_number = 1 OR (w_ntile = 4 AND amount_cents - w_lag > 49000)"}}
	return fnDoc("fn_window_wide", []contract.Block{fnEvents(nil, cols...)}, []contract.Join{j}, "df_changed")
}

// fnAggregates are shape 4's aggregates; the group is region and day.
func fnAggregates() []contract.Aggregate {
	return []contract.Aggregate{
		{Column: "event_id", Fn: "count", Alias: "n_rows"},
		{Column: "amount_cents", Fn: "count", Alias: "n_amount"},
		{Column: "cust_id", Fn: "count", Distinct: true, Alias: "n_cust"},
		{Column: "amount_cents", Fn: "sum", Alias: "sum_amount"},
		{Column: "price", Fn: "avg", Alias: "avg_price"},
		{Column: "amount_cents", Fn: "min", Alias: "min_amount"},
		{Column: "price", Fn: "max", Alias: "max_price"},
		{Column: "price", Fn: "stddev_samp", Alias: "sd_price"},
		{Column: "price", Fn: "var_pop", Alias: "var_price"},
		{Column: "price", Fn: "median", Alias: "med_price"},
		{Column: "price", Fn: "percentile_approx", Args: []contract.Arg{lit(0.5)}, Alias: "p50_price"},
		{Column: "qty", Fn: "collect_set", Alias: "set_qty"},
		{Column: "region", Fn: "any_value", Alias: "any_region"},
		{Column: "price", Fn: "max_by", Args: []contract.Arg{colArg("event_id")}, Alias: "price_at_last"},
		{Column: "cust_id", Fn: "min_by", Args: []contract.Arg{colArg("updated_at")}, Alias: "cust_at_first"},
		{Column: "flag", Fn: "count_if", Alias: "n_flag"},
		{Column: "code", Fn: "listagg", Args: []contract.Arg{lit(",")}, Alias: "codes"},
		{Column: "price", Fn: "corr", Args: []contract.Arg{colArg("amount_cents")}, Alias: "corr_price_amount"},
		{Column: "flag", Fn: "bool_and", Alias: "all_flag"},
		{Column: "flag", Fn: "bool_or", Alias: "any_flag"},
		{Column: "cust_id", Fn: "approx_count_distinct", Alias: "approx_cust"},
		{Column: "price", Fn: "covar_pop", Args: []contract.Arg{colArg("qty")}, Alias: "cov_price_qty"},
	}
}

// 4. aggregate-wide: 22 aggregates per region and day, with a HAVING.
func fnAggregateWide(n int) *contract.Document {
	cols := []contract.Column{
		keep("event_id"), keep("cust_id"), keep("amount_cents"), keep("region"), keep("qty"), keep("price"),
		keep("flag"), keep("code"), keep("updated_at"),
		tx("updated_at", "day", "date"),
	}
	j := contract.Join{Name: "df_daily", Left: "df_events", Type: "passthrough",
		Filters: []string{"event_id >= 0"},
		GroupBy: []string{"region", "day"}, Aggregates: fnAggregates(),
		Having: []string{fmt.Sprintf("n_cust > %d", fnHavingThreshold(n))}}
	return fnDoc("fn_aggregate_wide", []contract.Block{fnEvents(nil, cols...)}, []contract.Join{j}, "df_daily")
}

// fnHavingThreshold keeps about half the (region, day) groups: n/2920 is the
// mean group size, and a group's distinct customers track its size.
func fnHavingThreshold(n int) int { return n / (8 * 365) }

// 5. explode-agg: explode the tag array, then count and sum per tag.
func fnExplodeAgg() *contract.Document {
	b := fnEvents(nil, keep("event_id"), keep("tags"), keep("price"))
	b.Generator = &contract.Generator{Fn: "explode", Column: "tags", As: []string{"tag"}, DropInput: true}
	j := contract.Join{Name: "df_tags", Left: "df_events", Type: "passthrough",
		Filters: []string{"tag IS NOT NULL"},
		GroupBy: []string{"tag"},
		Aggregates: []contract.Aggregate{
			{Column: "event_id", Fn: "count", Alias: "n"},
			{Column: "event_id", Fn: "count", Distinct: true, Alias: "n_events"},
			{Column: "price", Fn: "sum", Alias: "sum_price"},
		}}
	return fnDoc("fn_explode_agg", []contract.Block{b}, []contract.Join{j}, "df_tags")
}

func fnCustomers(cols ...string) contract.Block {
	types := map[string]string{"cust_id": "bigint", "home_region": "string", "balance": "double", "segment": "string", "name": "string"}
	var cs []contract.Column
	for _, c := range cols {
		cs = append(cs, contract.Column{Name: c, Type: types[c], Keep: true})
	}
	return contract.Block{Name: "df_customers", Source: contract.Source{Kind: "iceberg", Catalog: "lake", Table: "bench.customers"}, Columns: cs}
}

// 6. join-window-agg: rank events per customer, keep the latest three, join
// to customers, aggregate per home region.
func fnJoinWindowAgg() *contract.Document {
	b := fnEvents(nil, keep("cust_id"), keep("amount_cents"),
		win("updated_at", "recency", "row_number", []string{"cust_id"}, []contract.WindowOrder{{Column: "updated_at", Desc: true}}))
	keep3 := contract.Join{Name: "df_recent", Left: "df_events", Type: "passthrough", Filters: []string{"recency <= 3"}}
	rollup := contract.Join{Name: "df_rollup", Left: "df_recent", Right: "df_customers", Type: "inner", Using: []string{"cust_id"},
		GroupBy: []string{"home_region"},
		Aggregates: []contract.Aggregate{
			{Column: "amount_cents", Fn: "sum", Alias: "total_cents"},
			{Column: "balance", Fn: "avg", Alias: "avg_balance"},
			{Column: "cust_id", Fn: "count", Alias: "events"},
			{Column: "cust_id", Fn: "count", Distinct: true, Alias: "custs"},
			{Column: "amount_cents", Fn: "min", Alias: "min_cents"},
			{Column: "amount_cents", Fn: "max", Alias: "max_cents"},
			{Column: "amount_cents", Fn: "stddev_samp", Alias: "sd_cents"},
			{Column: "balance", Fn: "max", Alias: "max_balance"},
		}}
	return fnDoc("fn_join_window_agg", []contract.Block{b, fnCustomers("cust_id", "home_region", "balance")},
		[]contract.Join{keep3, rollup}, "df_rollup")
}

// 7. everything: scalar block with a window, filters pushed and not, a join to
// a transformed customers block, then a wide aggregate by region and month.
func fnEverything(n int) *contract.Document {
	byRecent := []contract.WindowOrder{{Column: "updated_at", Desc: true}}
	cols := []contract.Column{
		keep("cust_id"), keep("amount_cents"), keep("price"), keep("qty"), keep("flag"),
		tx("email", "email_lower", "lower"),
		tx("region", "region_upper", "upper"),
		tx("email", "domain", "split_part", lit("@"), lit(2)),
		tx("note", "note_ref", "regexp_extract", lit("ref=([A-Z]+-[0-9]+)"), lit(1)),
		tx("note", "note_words", "initcap"),
		tx("email", "email_len", "length"),
		tx("email", "email_md5", "md5"),
		tx("updated_at", "mon", "month"),
		tx("updated_at", "dow", "dayofweek"),
		tx("updated_at", "day", "date"),
		tx("ship_date", "shipped", "to_date", lit("yyyy-MM-dd")),
		tx("price", "price_r", "round", lit(2)),
		tx("amount_cents", "amount_abs", "abs"),
		tx("amount_cents", "amount_c", "coalesce", lit(0)),
		tx("payload", "kind", "get_json_object", lit("$.k")),
		tx("tags", "n_tags", "array_size"),
		win("updated_at", "recency", "row_number", []string{"cust_id"}, byRecent),
	}
	b := fnEvents([]string{"amount_cents > -45000", "region <> 'MEA'", "qty >= 2", "updated_at >= '2026-01-15'"}, cols...)
	filt := contract.Join{Name: "df_kept", Left: "df_events", Type: "passthrough",
		Filters: []string{"recency <= 5", "email_lower LIKE '%example.com'", "price_r BETWEEN 10 AND 1200"}}
	seg := fnCustomers("cust_id", "home_region", "balance")
	segUp := contract.Column{Name: "segment", Type: "string", Alias: "segment_u", Keep: true, Transform: &contract.Transform{Fn: "upper"}}
	seg.Columns = append(seg.Columns, segUp)
	join := contract.Join{Name: "df_joined", Left: "df_kept", Right: "df_customers", Type: "inner", Using: []string{"cust_id"},
		GroupBy: []string{"home_region", "mon"}}
	join.Aggregates = []contract.Aggregate{
		{Column: "cust_id", Fn: "count", Alias: "n"},
		{Column: "cust_id", Fn: "count", Distinct: true, Alias: "n_cust"},
		{Column: "amount_abs", Fn: "sum", Alias: "sum_abs"},
		{Column: "price_r", Fn: "avg", Alias: "avg_price"},
		{Column: "price_r", Fn: "stddev_samp", Alias: "sd_price"},
		{Column: "amount_abs", Fn: "max", Alias: "max_abs"},
		{Column: "email_len", Fn: "max", Alias: "max_len"},
		{Column: "n_tags", Fn: "sum", Alias: "tags_total"},
		{Column: "balance", Fn: "avg", Alias: "avg_balance"},
		{Column: "flag", Fn: "count_if", Alias: "n_flag"},
		{Column: "kind", Fn: "max", Alias: "max_kind"},
		{Column: "region_upper", Fn: "min", Alias: "min_region"},
		{Column: "segment_u", Fn: "max", Alias: "max_segment"},
		// every computed column is consumed, so no engine can skip computing one
		{Column: "domain", Fn: "max", Alias: "max_domain"},
		{Column: "note_ref", Fn: "max", Alias: "max_ref"},
		{Column: "note_words", Fn: "max", Alias: "max_words"},
		{Column: "email_md5", Fn: "max", Alias: "max_md5"},
		{Column: "shipped", Fn: "min", Alias: "min_shipped"},
		{Column: "dow", Fn: "max", Alias: "max_dow"},
		{Column: "day", Fn: "max", Alias: "max_day"},
	}
	join.Having = []string{"n > 0"}
	return fnDoc("fn_everything", []contract.Block{b, seg}, []contract.Join{filt, join}, "df_joined")
}
