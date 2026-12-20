"""The DuckDB half of the fourth round (function-heavy shapes): the seven
shapes internal/runner/gaps_functions_test.go runs through the Go runner, over
the same Parquet files, written to Parquet the same way.

Reads the data files of bench.events and bench.customers under
ARTIO_GAPS_DIR/lake, runs each shape as one COPY statement --reps times, and
appends one line per run to <dir>/fn-duckdb.tsv. The first run of a shape is
the warm-up; the reporting script discards it. Peak RSS is the process's, so
run one shape per process to get a per-shape figure (scripts/fnbench_run.sh
does). Dialect differences are handled in the SQL so the semantics are the
Go engine's (Spark's), and each one is noted where it occurs.

    .bench-venv/bin/python scripts/duckdb_fnbench.py --dir /tmp/gaps-fn --threads 12 --reps 4
"""

from __future__ import annotations

import argparse
import glob
import os
import resource
import shutil
import time

# Spark's initcap lower-cases the string and upper-cases the first letter of
# each space-delimited word; DuckDB has no initcap.
INITCAP = (
    "array_to_string(list_transform(string_split(lower({c}), ' '), "
    "lambda w: upper(w[1:1]) || w[2:]), ' ')"
)


def shapes(n: int) -> dict[str, str]:
    custs = max(n // 20, 1)
    having = n // (8 * 365)
    return {
        # Spark -> DuckDB: dayofweek is Sunday=1 (DuckDB Sunday=0); date_format
        # patterns become strftime; add_months is date + INTERVAL n MONTH (both
        # clamp to month end); round is HALF_UP and DuckDB's round is half away
        # from zero (equal on these positive values), bround is HALF_EVEN =
        # round_even; pmod is ((a % b) + b) % b; nvl2/if are CASE; size of a
        # null array is null in both array_size and len; coalesce(bigint, 0)
        # is compared as text because the Go engine types it as a string.
        "scalar_wide": f"""
SELECT event_id, cust_id, email, region, created_at, discount,
  upper(email) AS s_upper,
  lower(email) AS s_lower,
  trim(note) AS s_trim,
  substring(email, 2, 5) AS s_substring,
  concat_ws(sep, email, region) AS s_concat_ws,
  lpad(region, 6, '*') AS s_lpad,
  replace(email, 'Example', 'Sample') AS s_replace,
  split_part(email, '@', 2) AS s_split_part,
  regexp_replace(note, '[0-9]+', '#', 'g') AS s_regexp_replace,
  regexp_extract(note, 'ref=([A-Z]+-[0-9]+)', 1) AS s_regexp_extract,
  {INITCAP.format(c='note')} AS s_initcap,
  length(email) AS s_length,
  md5(email) AS s_md5,
  sha256(email) AS s_sha2,
  strftime(updated_at, '%Y-%m-%d %H:%M') AS d_format,
  date_trunc('month', updated_at) AS d_trunc,
  date_diff('day', created_at::DATE, updated_at::DATE) AS d_datediff,
  (updated_at::DATE + INTERVAL 3 MONTH)::DATE AS d_add_months,
  epoch(updated_at)::BIGINT AS d_unix,
  year(updated_at) AS d_year,
  month(updated_at) AS d_month,
  dayofweek(updated_at) + 1 AS d_dow,
  strptime(ship_date, '%Y-%m-%d')::DATE AS d_to_date,
  updated_at + INTERVAL 36 HOUR AS d_tsadd,
  last_day(updated_at::DATE) AS d_last_day,
  round(price, 2) AS m_round,
  round_even(price, 2) AS m_bround,
  abs(amount_cents) AS m_abs,
  ((amount_cents % 7) + 7) % 7 AS m_pmod,
  greatest(price, discount) AS m_greatest,
  least(price, discount) AS m_least,
  ln(qty) AS m_ln,
  sqrt(price) AS m_sqrt,
  coalesce(amount_cents, 0)::VARCHAR AS c_coalesce,
  nullif(region, 'US') AS c_nullif,
  CASE WHEN email IS NOT NULL THEN 'has' ELSE 'none' END AS c_nvl2,
  CASE WHEN flag THEN 'vip' ELSE 'std' END AS c_if,
  json_extract_string(payload, '$.k') AS j_kind,
  json_extract_string(payload, '$.n.d') AS j_nested,
  list_contains(tags, 't3') AS n_contains,
  len(tags) AS n_array_size,
  list_extract(tags, 2) AS n_try_element,
  array_to_string(tags, ',') AS n_join,
  list_sort(tags) AS n_sorted,
  try_cast(code AS INTEGER) AS k_try_int,
  amount_cents::VARCHAR AS k_str
FROM events
""",  # nosec B608 -- benchmark or CI script over its own generated tables
        "scalar_extra": """
SELECT event_id, email, region, price, qty, discount, amount_cents, code, tags,
  reverse(email) AS e_reverse,
  repeat(region, 2) AS e_repeat,
  translate(email, 'aeiou', 'AEIOU') AS e_translate,
  left(email, 4) AS e_left,
  right(email, 4) AS e_right,
  rpad(region, 7, '-') AS e_rpad,
  ltrim(note) AS e_ltrim,
  rtrim(note) AS e_rtrim,
  starts_with(email, 'User1') AS e_startswith,
  ends_with(email, 'COM') AS e_endswith,
  contains(email, '99') AS e_contains,
  instr(email, '@') AS e_instr,
  length(email) AS e_char_length,
  ascii(region) AS e_ascii,
  split_part(email, '@', 1) AS e_substring_index,
  hex(region) AS e_hex,
  levenshtein(email, region) AS e_levenshtein,
  email || '-' || region AS e_concat,
  to_base64(email::BLOB) AS e_base64,
  len(regexp_extract_all(note, '[0-9]')) AS e_regexp_count,
  regexp_matches(note, 'ref=AB-[0-4]') AS e_regexp_like,
  sha1(email) AS e_sha1,
  updated_at::DATE + 10 AS e_date_add,
  updated_at::DATE - 10 AS e_date_sub,
  quarter(updated_at) AS e_quarter,
  weekofyear(updated_at) AS e_weekofyear,
  dayofyear(updated_at) AS e_dayofyear,
  day(updated_at) AS e_dayofmonth,
  hour(updated_at) AS e_hour,
  minute(updated_at) AS e_minute,
  second(updated_at) AS e_second,
  isodow(updated_at) - 1 AS e_weekday,
  strptime(ship_date, '%Y-%m-%d')::TIMESTAMPTZ AS e_to_timestamp,
  ceil(price)::BIGINT AS e_ceil,
  floor(price)::BIGINT AS e_floor,
  exp(discount) AS e_exp,
  log10(qty) AS e_log10,
  log2(qty) AS e_log2,
  cbrt(price) AS e_cbrt,
  pow(qty, 2) AS e_power,
  sign(amount_cents)::DOUBLE AS e_signum,
  -amount_cents AS e_negative,
  atan2(price, qty) AS e_atan2,
  degrees(discount) AS e_degrees,
  cos(discount) AS e_cos,
  tanh(discount) AS e_tanh,
  factorial(qty::INTEGER)::BIGINT AS e_factorial,
  qty << 2 AS e_shiftleft,
  qty >> 1 AS e_shiftright,
  bit_count(qty) AS e_bit_count,
  bin(qty) AS e_bin,
  amount_cents // 7 AS e_div,
  amount_cents % 7 AS e_mod,
  price / nullif(discount, 0) AS e_try_divide,
  coalesce(email, 'n/a') AS e_ifnull,
  email IS NULL AS e_isnull,
  email IS NOT NULL AS e_isnotnull,
  nullif(discount, 0) AS e_nullifzero,
  coalesce(discount, 0) AS e_zeroifnull,
  list_distinct(tags) AS e_array_distinct,
  list_max(tags) AS e_array_max,
  list_min(tags) AS e_array_min,
  CASE WHEN tags IS NULL THEN NULL ELSE coalesce(list_position(tags, 't3'), 0) END AS e_array_position,
  list_filter(tags, lambda x: x <> 't3') AS e_array_remove,
  CASE WHEN tags IS NULL THEN NULL ELSE list_append(tags, 'zz') END AS e_array_append,
  len(tags) AS e_size,
  len(tags) AS e_cardinality,
  list_extract(tags, -1) AS e_last_tag,
  list_slice(tags, 1, 2) AS e_slice,
  list_filter(tags, lambda x: x IS NOT NULL) AS e_compact,
  amount_cents::DOUBLE AS e_cast_double,
  trunc(price)::BIGINT AS e_cast_bigint,
  flag::VARCHAR AS e_cast_bool_str,
  updated_at::DATE AS e_cast_date,
  try_cast(code AS BIGINT) AS e_try_bigint,
  try_cast(email AS INTEGER) AS e_try_int_email
FROM events
""",
        "filter_heavy": f"""
SELECT event_id, cust_id, amount_cents, region, email, qty, price, discount,
  lower(email) AS email_lower, lower(region) AS region_lower, month(updated_at) AS month
FROM events
WHERE event_id >= 1000 AND event_id < {n - 1000}
  AND amount_cents > -40000 AND amount_cents <= 45000
  AND region <> 'MEA' AND region IN ('US','EU','APAC','LATAM','UK','CA')
  AND updated_at >= TIMESTAMPTZ '2026-01-15 00:00:00+00' AND updated_at < TIMESTAMPTZ '2026-12-01 00:00:00+00'
  AND cust_id BETWEEN 10 AND {custs - 10}
  AND qty >= 2
  AND (email LIKE 'User%9@example.com' OR email LIKE '%1@Example.COM' OR email LIKE '%3@Example.COM')
  AND regexp_matches(email, '^User[0-9]*[1-8]@')
  AND qty IN (2, 4, 6, 8, 10, 12, 14, 16, 18, 20)
  AND price BETWEEN 100 AND 1100
  AND CASE WHEN amount_cents IS NULL THEN 0 WHEN amount_cents < 0 THEN 1 ELSE 2 END <> 1
  AND discount IS DISTINCT FROM 0.05
  AND (amount_cents * qty) % 3 = 0
""",  # nosec B608 -- benchmark or CI script over its own generated tables
        # last_value and nth_value use the default frame (`OVER w`), which is
        # Spark's and the Go engine's (docs/PARITY.md section 9). Null order is
        # stated (Spark: ASC nulls first, DESC nulls last); DuckDB's default is
        # NULLS LAST for both.
        "window_wide": """
SELECT * FROM (
  SELECT event_id, cust_id, amount_cents, updated_at,
    row_number() OVER w AS w_row_number,
    rank() OVER w AS w_rank,
    dense_rank() OVER w AS w_dense_rank,
    percent_rank() OVER w AS w_percent_rank,
    cume_dist() OVER w AS w_cume_dist,
    ntile(4) OVER w AS w_ntile,
    lag(amount_cents, 1) OVER w AS w_lag,
    lead(amount_cents, 1, 0) OVER w AS w_lead,
    first_value(amount_cents) OVER w AS w_first,
    last_value(amount_cents) OVER w AS w_last,
    nth_value(amount_cents, 2) OVER w AS w_nth
  FROM events WINDOW w AS (PARTITION BY cust_id ORDER BY updated_at ASC NULLS FIRST)
) WHERE w_row_number = 1 OR (w_ntile = 4 AND amount_cents - w_lag > 49000)
""",
        # percentile_approx is compared against quantile_disc (exact) and
        # approx_count_distinct against DuckDB's HyperLogLog; listagg and
        # collect_set are normalised by sorting in the comparison.
        "aggregate_wide": f"""
SELECT region, updated_at::DATE AS day,
  count(event_id) AS n_rows,
  count(amount_cents) AS n_amount,
  count(DISTINCT cust_id) AS n_cust,
  sum(amount_cents)::BIGINT AS sum_amount,
  avg(price) AS avg_price,
  min(amount_cents) AS min_amount,
  max(price) AS max_price,
  stddev_samp(price) AS sd_price,
  var_pop(price) AS var_price,
  median(price) AS med_price,
  quantile_disc(price, 0.5) AS p50_price,
  list(DISTINCT qty) AS set_qty,
  any_value(region) AS any_region,
  arg_max(price, event_id) AS price_at_last,
  arg_min(cust_id, updated_at) AS cust_at_first,
  count_if(flag) AS n_flag,
  string_agg(code, ',') AS codes,
  corr(price, amount_cents) AS corr_price_amount,
  bool_and(flag) AS all_flag,
  bool_or(flag) AS any_flag,
  approx_count_distinct(cust_id) AS approx_cust,
  covar_pop(price, qty) AS cov_price_qty
FROM events WHERE event_id >= 0
GROUP BY region, updated_at::DATE
HAVING count(DISTINCT cust_id) > {having}
""",  # nosec B608 -- benchmark or CI script over its own generated tables
        "explode_agg": """
SELECT tag, count(event_id) AS n, count(DISTINCT event_id) AS n_events, sum(price) AS sum_price
FROM (SELECT event_id, unnest(tags) AS tag, price FROM events)
WHERE tag IS NOT NULL GROUP BY tag
""",
        "join_window_agg": """
SELECT home_region, sum(amount_cents)::BIGINT AS total_cents, avg(balance) AS avg_balance,
  count(cust_id) AS events, count(DISTINCT cust_id) AS custs,
  min(amount_cents) AS min_cents, max(amount_cents) AS max_cents,
  stddev_samp(amount_cents) AS sd_cents, max(balance) AS max_balance
FROM (SELECT cust_id, amount_cents,
        row_number() OVER (PARTITION BY cust_id ORDER BY updated_at DESC NULLS LAST) AS recency FROM events) e
JOIN customers USING (cust_id)
WHERE recency <= 3
GROUP BY home_region
""",
        "everything": f"""
WITH e AS (
  SELECT cust_id, amount_cents, price, qty, flag,
    lower(email) AS email_lower, upper(region) AS region_upper,
    split_part(email, '@', 2) AS domain,
    regexp_extract(note, 'ref=([A-Z]+-[0-9]+)', 1) AS note_ref,
    {INITCAP.format(c='note')} AS note_words,
    length(email) AS email_len, md5(email) AS email_md5,
    month(updated_at) AS mon, dayofweek(updated_at) + 1 AS dow, updated_at::DATE AS day,
    strptime(ship_date, '%Y-%m-%d')::DATE AS shipped,
    round(price, 2) AS price_r, abs(amount_cents) AS amount_abs,
    json_extract_string(payload, '$.k') AS kind, len(tags) AS n_tags,
    row_number() OVER (PARTITION BY cust_id ORDER BY updated_at DESC NULLS LAST) AS recency
  FROM events
  WHERE amount_cents > -45000 AND region <> 'MEA' AND qty >= 2
    AND updated_at >= TIMESTAMPTZ '2026-01-15 00:00:00+00'
), kept AS (
  SELECT * FROM e WHERE recency <= 5 AND email_lower LIKE '%example.com' AND price_r BETWEEN 10 AND 1200
)
SELECT home_region, mon,
  count(cust_id) AS n, count(DISTINCT cust_id) AS n_cust,
  sum(amount_abs)::BIGINT AS sum_abs, avg(price_r) AS avg_price, stddev_samp(price_r) AS sd_price,
  max(amount_abs) AS max_abs, max(email_len) AS max_len, sum(n_tags)::BIGINT AS tags_total,
  avg(balance) AS avg_balance, count_if(flag) AS n_flag, max(kind) AS max_kind,
  min(region_upper) AS min_region, max(upper(segment)) AS max_segment,
  max(domain) AS max_domain, max(note_ref) AS max_ref, max(note_words) AS max_words, max(email_md5) AS max_md5,
  min(shipped) AS min_shipped, max(dow) AS max_dow, max(day) AS max_day
FROM kept JOIN customers USING (cust_id)
GROUP BY home_region, mon
HAVING count(cust_id) > 0
""",  # nosec B608 -- benchmark or CI script over its own generated tables
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", required=True)
    ap.add_argument("--threads", type=int, default=12)
    ap.add_argument("--reps", type=int, default=4)
    ap.add_argument("--shapes", default="", help="comma-separated; default all")
    args = ap.parse_args()

    import duckdb

    ev = sorted(glob.glob(os.path.join(args.dir, "lake", "**", "events", "**", "*.parquet"), recursive=True))
    cu = sorted(glob.glob(os.path.join(args.dir, "lake", "**", "customers", "**", "*.parquet"), recursive=True))
    if not ev or not cu:
        raise SystemExit(f"no data files under {args.dir}/lake; run the Go test first")
    con = duckdb.connect()
    con.execute(f"SET threads = {args.threads}")  # nosemgrep: python.lang.security.audit.formatted-sql-query.formatted-sql-query, python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- benchmark or CI script over its own generated tables
    con.execute("SET TimeZone = 'UTC'")
    con.execute(f"CREATE VIEW events AS SELECT * FROM read_parquet({ev!r})")  # nosec B608 -- benchmark or CI script over its own generated tables  # nosemgrep: python.lang.security.audit.formatted-sql-query.formatted-sql-query -- benchmark or CI script over its own generated tables
    con.execute(f"CREATE VIEW customers AS SELECT * FROM read_parquet({cu!r})")  # nosec B608 -- benchmark or CI script over its own generated tables  # nosemgrep: python.lang.security.audit.formatted-sql-query.formatted-sql-query -- benchmark or CI script over its own generated tables
    n = con.execute("SELECT count(*) FROM events").fetchone()[0]
    want = {s for s in args.shapes.split(",") if s}
    out = os.path.join(args.dir, "out-fn", "duckdb")
    os.makedirs(out, exist_ok=True)
    tsv = open(os.path.join(args.dir, "fn-duckdb.tsv"), "a")
    for name, sql in shapes(n).items():
        if want and name not in want:
            continue
        path = os.path.join(out, f"{name}.parquet")
        for rep in range(args.reps):
            if os.path.exists(path):
                os.remove(path)
            start = time.monotonic()
            con.execute(f"COPY ({sql}) TO '{path}' (FORMAT PARQUET)")  # nosemgrep: python.lang.security.audit.formatted-sql-query.formatted-sql-query, python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- benchmark or CI script over its own generated tables
            ms = (time.monotonic() - start) * 1000
            rows_out = con.execute(f"SELECT count(*) FROM read_parquet('{path}')").fetchone()[0]  # nosec B608 -- benchmark or CI script over its own generated tables  # nosemgrep: python.lang.security.audit.formatted-sql-query.formatted-sql-query, python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- benchmark or CI script over its own generated tables
            rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
            tsv.write(f"{name}\t{rep}\t{n}\t{rows_out}\t{ms:.0f}\t{n / (ms / 1000):.0f}\t{rss}\n")
            tsv.flush()
            print(f"fn {name:<16} rep={rep} rows_out={rows_out:<9} {ms:8.0f}ms rss={rss / 1e6:.0f}MB")
    tsv.close()


if __name__ == "__main__":
    main()
