"""The DuckDB half of the grouped-aggregate benchmark, matching cmd/aggbench.

n rows of (key, amount, price): key = (i * 7919) % groups, amount = i % 1000
with every twentieth null, price = decimal(18,2) of (i % 10000 + 1) / 100.
Then count, sum, avg, min and max of amount and the exact sum of price, grouped
by key, materialised as a table. `check` is the grand total of sum(amount),
which every engine must print identically.

    .bench-venv/bin/python scripts/duckdb_aggbench.py --rows 20000000 --groups 1000 --threads 12
"""

from __future__ import annotations

import argparse
import resource
import sys
import time

START = time.monotonic()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=1_000_000)
    parser.add_argument("--groups", type=int, default=1000)
    parser.add_argument("--threads", type=int, default=0)
    parser.add_argument("--memory", default="")
    args = parser.parse_args()

    import duckdb

    con = duckdb.connect()
    if args.threads > 0:
        con.execute(f"SET threads = {args.threads}")  # nosemgrep: python.lang.security.audit.formatted-sql-query.formatted-sql-query, python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- benchmark or CI script over its own generated tables
    if args.memory:
        con.execute(f"SET memory_limit = '{args.memory}'")  # nosemgrep: python.lang.security.audit.formatted-sql-query.formatted-sql-query, python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- benchmark or CI script over its own generated tables
    session_ms = (time.monotonic() - START) * 1000

    gen_start = time.monotonic()
    con.execute(  # nosemgrep: python.lang.security.audit.formatted-sql-query.formatted-sql-query, python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- benchmark or CI script over its own generated tables
        f"""CREATE TABLE t AS
            SELECT (i * 7919) % {args.groups} AS key,
                   CASE WHEN i % 20 = 0 THEN NULL ELSE i % 1000 END AS amount,
                   ((i % 10000) + 1)::DECIMAL(18,2) / 100 AS price
            FROM range(0, {args.rows}) t(i)"""  # nosec B608 -- benchmark or CI script over its own generated tables
    )
    gen_ms = (time.monotonic() - gen_start) * 1000

    agg_start = time.monotonic()
    con.execute(
        """CREATE TABLE g AS
           SELECT key, count(amount) AS count_amount, sum(amount) AS sum_amount,
                  avg(amount) AS avg_amount, min(amount) AS min_amount,
                  max(amount) AS max_amount, sum(price) AS sum_price
           FROM t GROUP BY key"""
    )
    out, check = con.execute("SELECT count(*), sum(sum_amount) FROM g").fetchone()
    agg_ms = (time.monotonic() - agg_start) * 1000

    total_ms = (time.monotonic() - START) * 1000
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    peak //= (1 << 20) if sys.platform == "darwin" else (1 << 10)
    threads = args.threads or con.execute("SELECT current_setting('threads')").fetchone()[0]
    print(
        f"engine=duckdb version={duckdb.__version__} rows={args.rows} groups={args.groups} "
        f"threads={threads} out={out} check={int(check)} session_ms={session_ms:.0f} "
        f"gen_ms={gen_ms:.0f} join_ms={agg_ms:.0f} total_ms={total_ms:.0f} peak_mib={peak}"
    )


if __name__ == "__main__":
    main()
