"""The DuckDB half of the streaming benchmark: the same join as cmd/streambench
streams, written to Parquet, optionally under a memory limit.

cmd/streambench produces the probe side a batch at a time, joins it against a
materialised build side and hands each output batch to the Parquet writer, so
neither the probe side nor the result is ever whole in memory. DuckDB's
equivalent is a COPY of the join to Parquet: its pipeline streams the probe
side through the hash join into the writer in vectors, and `memory_limit`
bounds what it holds, spilling the build side if it must. The probe side is
materialised as a table first in both engines, since streambench generates
its probe rows from nothing and a range() scan would give DuckDB a cheaper
source than any real pipeline has.

    .bench-venv/bin/python scripts/duckdb_streambench.py --rows 20000000 --threads 12 --out /tmp/x.parquet
"""

from __future__ import annotations

import argparse
import os
import resource
import sys
import time

START = time.monotonic()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=20_000_000)
    parser.add_argument("--ratio", type=int, default=5)
    parser.add_argument("--threads", type=int, default=0)
    parser.add_argument("--memory", default="", help="memory_limit, e.g. 256MB")
    parser.add_argument("--out", required=True, help="Parquet file to write")
    args = parser.parse_args()

    import duckdb

    con = duckdb.connect()
    if args.threads > 0:
        con.execute(f"SET threads = {args.threads}")  # nosemgrep: python.lang.security.audit.formatted-sql-query.formatted-sql-query, python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- benchmark or CI script over its own generated tables
    if args.memory:
        con.execute(f"SET memory_limit = '{args.memory}'")  # nosemgrep: python.lang.security.audit.formatted-sql-query.formatted-sql-query, python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- benchmark or CI script over its own generated tables
        con.execute("SET temp_directory = '/tmp/duckdb-rivals-spill'")
    session_ms = (time.monotonic() - START) * 1000

    right_n = max(args.rows // args.ratio, 1)
    gen_start = time.monotonic()
    con.execute(  # nosemgrep: python.lang.security.audit.formatted-sql-query.formatted-sql-query, python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- benchmark or CI script over its own generated tables
        f"""CREATE TABLE l AS
            SELECT i AS id,
                   CASE WHEN i % 20 = 0 THEN NULL ELSE i % {right_n} END AS key
            FROM range(0, {args.rows}) t(i)"""  # nosec B608 -- benchmark or CI script over its own generated tables
    )
    con.execute(  # nosemgrep: python.lang.security.audit.formatted-sql-query.formatted-sql-query, python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- benchmark or CI script over its own generated tables
        f"""CREATE TABLE r AS
            SELECT i AS key, 'label-value-' || i::VARCHAR AS label
            FROM range(0, {right_n}) t(i)"""  # nosec B608 -- benchmark or CI script over its own generated tables
    )
    gen_ms = (time.monotonic() - gen_start) * 1000

    join_start = time.monotonic()
    con.execute(f"COPY (SELECT * FROM l JOIN r USING (key)) TO '{args.out}' (FORMAT PARQUET)")  # nosec B608 -- benchmark or CI script over its own generated tables  # nosemgrep: python.lang.security.audit.formatted-sql-query.formatted-sql-query, python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- benchmark or CI script over its own generated tables
    join_ms = (time.monotonic() - join_start) * 1000
    out = con.execute(f"SELECT count(*) FROM '{args.out}'").fetchone()[0]  # nosec B608 -- benchmark or CI script over its own generated tables  # nosemgrep: python.lang.security.audit.formatted-sql-query.formatted-sql-query, python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- benchmark or CI script over its own generated tables

    total_ms = (time.monotonic() - START) * 1000
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    peak //= (1 << 20) if sys.platform == "darwin" else (1 << 10)
    size = os.path.getsize(args.out) >> 20
    print(
        f"engine=duckdb version={duckdb.__version__} rows_left={args.rows} rows_right={right_n} "
        f"threads={args.threads} memory={args.memory or 'none'} out={out} bytes_mib={size} "
        f"session_ms={session_ms:.0f} gen_ms={gen_ms:.0f} join_ms={join_ms:.0f} "
        f"total_ms={total_ms:.0f} peak_mib={peak}"
    )


if __name__ == "__main__":
    main()
