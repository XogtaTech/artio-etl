"""The DuckDB half of the fifth round (docs/COMPARISON-20261104.md).

The eight function-heavy shapes are scripts/duckdb_fnbench.py's SQL, unchanged.
The new shapes are written here: quality_gate, postgres_ingest (the postgres
extension, ATTACH ... TYPE postgres), postgres_join_agg, and the second half of
the ebcdic_ingest stand-in (DuckDB has no EBCDIC reader: it loads the Parquet
that mainframeconv decoded and does the casts). scd2_merge is not here: DuckDB
cannot merge into an Iceberg table.

One process runs one shape, --reps times (the first is the warm-up), and appends
`shape engine phase rep rows_out ms session_ms peak_rss_kb` to --tsv. session_ms
is import + connect + extension load + attach + views, the DuckDB analogue of a
Spark session start. Outputs are Parquet under --out/<shape>*.parquet.

    .bench-venv/bin/python scripts/rivals5m_duckdb.py --shape scalar_wide --lake /tmp/rivals5m --out /tmp/rivals5m/out/duckdb --tsv /tmp/rivals5m/duckdb.tsv
"""

from __future__ import annotations

import argparse
import glob
import os
import resource
import sys
import time

T0 = time.monotonic()
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

PG = "host=localhost port=54329 dbname=bench user=bench password=bench"

EBCDIC_STEP2 = """
SELECT txn_id, acct_no, cust_id,
  strptime(txn_date::VARCHAR, '%Y%m%d')::DATE AS txn_date_d,
  strptime(post_date::VARCHAR, '%Y%m%d')::DATE AS post_date_d,
  txn_type, channel,
  amount::DECIMAL(18,2) AS amount_d, balance::DECIMAL(18,2) AS balance_d, fee::DECIMAL(12,2) AS fee_d,
  currency, merchant_name, merchant_city, mcc, status, branch_code, teller_id,
  rate::DECIMAL(10,4) AS rate_d, seq_no
FROM read_parquet({decoded!r})
"""

PG_JOIN_AGG = """
SELECT e.region, e.updated_at::DATE AS day,
  count(e.event_id) AS n_events, count(DISTINCT e.cust_id) AS n_cust,
  sum(e.amount_cents)::BIGINT AS sum_amount, avg(e.price) AS avg_price,
  min(e.amount_cents) AS min_amount, max(e.price) AS max_price,
  sum(e.qty)::BIGINT AS sum_qty, avg(c.balance) AS avg_balance
FROM pg.bench.events e JOIN customers c USING (cust_id)
WHERE e.updated_at >= TIMESTAMPTZ '2026-03-01 00:00:00+00' AND e.updated_at < TIMESTAMPTZ '2026-06-01 00:00:00+00'
  AND e.region IN ('US','EU','APAC')
GROUP BY e.region, e.updated_at::DATE
"""


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--shape", required=True)
    ap.add_argument("--lake", required=True, help="the data directory holding lake/ (the fourth round's layout)")
    ap.add_argument("--out", required=True)
    ap.add_argument("--tsv", required=True)
    ap.add_argument("--threads", type=int, default=12)
    ap.add_argument("--reps", type=int, default=4)
    ap.add_argument("--rows", type=int, default=5_000_000)
    ap.add_argument("--decoded", default="", help="ebcdic_ingest: the Parquet mainframeconv wrote")
    ap.add_argument("--pg-filter-pushdown", default="true", help="SET pg_enable_filter_pushdown")
    args = ap.parse_args()

    import duckdb
    from duckdb_fnbench import shapes

    con = duckdb.connect()
    con.execute(f"SET threads = {args.threads}")  # nosemgrep: python.lang.security.audit.formatted-sql-query.formatted-sql-query, python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- benchmark or CI script over its own generated tables
    con.execute("SET TimeZone = 'UTC'")
    ev = sorted(glob.glob(os.path.join(args.lake, "lake", "**", "events", "**", "*.parquet"), recursive=True))
    cu = sorted(glob.glob(os.path.join(args.lake, "lake", "**", "customers", "**", "*.parquet"), recursive=True))
    con.execute(f"CREATE VIEW events AS SELECT * FROM read_parquet({ev!r})")  # nosec B608 -- benchmark or CI script over its own generated tables  # nosemgrep: python.lang.security.audit.formatted-sql-query.formatted-sql-query -- benchmark or CI script over its own generated tables
    con.execute(f"CREATE VIEW customers AS SELECT * FROM read_parquet({cu!r})")  # nosec B608 -- benchmark or CI script over its own generated tables  # nosemgrep: python.lang.security.audit.formatted-sql-query.formatted-sql-query -- benchmark or CI script over its own generated tables
    if args.shape.startswith("postgres"):
        con.execute("INSTALL postgres")
        con.execute("LOAD postgres")
        con.execute(f"SET pg_enable_filter_pushdown = {args.pg_filter_pushdown}")  # nosemgrep: python.lang.security.audit.formatted-sql-query.formatted-sql-query, python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- benchmark or CI script over its own generated tables
        con.execute(f"ATTACH '{PG}' AS pg (TYPE postgres, READ_ONLY)")  # nosemgrep: python.lang.security.audit.formatted-sql-query.formatted-sql-query, python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- benchmark or CI script over its own generated tables
    os.makedirs(args.out, exist_ok=True)
    session_ms = int((time.monotonic() - T0) * 1000)

    # (name of the output file, SELECT) per output of the shape
    n = args.rows
    if args.shape == "quality_gate":
        cols = "event_id, cust_id, amount_cents, updated_at, region, email"
        outputs = [("events_clean", f"SELECT {cols} FROM events WHERE email IS NOT NULL"),  # nosec B608 -- benchmark or CI script over its own generated tables
                   ("events_rejected", f"SELECT {cols} FROM events WHERE email IS NULL")]  # nosec B608 -- benchmark or CI script over its own generated tables
    elif args.shape == "postgres_ingest":
        outputs = [("pg_events", "SELECT event_id, cust_id, amount_cents, updated_at, region, email, qty, price FROM pg.bench.events")]
    elif args.shape == "postgres_join_agg":
        outputs = [("pg_daily", PG_JOIN_AGG)]
    elif args.shape == "ebcdic_ingest_step2":
        outputs = [("txn_decoded", EBCDIC_STEP2.format(decoded=args.decoded))]
    else:
        outputs = [(args.shape, shapes(n)[args.shape])]

    fname = args.shape.replace("_step2", "")  # the stand-in's second step is the ebcdic_ingest output
    tsv = open(args.tsv, "a")
    for rep in range(args.reps):
        rows_out = 0
        for stale in glob.glob(os.path.join(args.out, fname + "*")):
            os.remove(stale)
        start = time.monotonic()
        paths = []
        for name, sql in outputs:
            path = os.path.join(args.out, f"{fname}.{name}.parquet")
            con.execute(f"COPY ({sql}) TO '{path}' (FORMAT PARQUET)")  # nosemgrep: python.lang.security.audit.formatted-sql-query.formatted-sql-query, python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- benchmark or CI script over its own generated tables
            paths.append(path)
        ms = (time.monotonic() - start) * 1000
        for path in paths:
            rows_out += con.execute(f"SELECT count(*) FROM read_parquet('{path}')").fetchone()[0]  # nosec B608 -- benchmark or CI script over its own generated tables  # nosemgrep: python.lang.security.audit.formatted-sql-query.formatted-sql-query, python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- benchmark or CI script over its own generated tables
        rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024  # bytes on macOS
        tsv.write(f"{args.shape}\tduckdb\t{args.shape}\t{rep}\t{rows_out}\t{ms:.0f}\t{session_ms}\t{rss}\n")
        tsv.flush()
        print(f"{args.shape} rep={rep} rows_out={rows_out} {ms:.0f} ms (session {session_ms} ms) rss={rss // 1024} MB")
    tsv.close()


if __name__ == "__main__":
    main()
