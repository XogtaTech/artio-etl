"""The DuckDB half of the join benchmark, matching cmd/joinbench exactly.

Same problem as spark_joinbench.py: a left side of n rows (id, key, amount) with
every twentieth key null, a right side of n/5 rows (key, label) so every
non-null key matches exactly once, an inner join USING key, and 0.95n output
rows as the check that the engines did the same work. Wall clock from process
start, because DuckDB's start is part of what a scheduler pays; threads pinned
so the comparison is of engines rather than of defaults.

Sinks: `produce` forces every output row and column to exist (an aggregate over
all three output columns), which is what the Go engine's noop sink costs;
`count` is the cheap action and lets an engine skip materialising the label.

    .bench-venv/bin/python scripts/duckdb_joinbench.py --rows 10000000 --threads 12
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
    parser.add_argument("--ratio", type=int, default=5)
    parser.add_argument("--cols", type=int, default=3,
                        help="columns on the left: id, key, amount, then payload, every sixth a string")
    parser.add_argument("--threads", type=int, default=0, help="0 = DuckDB's default (all cores)")
    parser.add_argument("--memory", default="", help="memory_limit, e.g. 4GB; empty = DuckDB's default")
    parser.add_argument("--sink", choices=("produce", "count", "materialise"), default="produce",
                        help="materialise builds the whole joined table, as the Go engine's frame does")
    args = parser.parse_args()

    import duckdb

    con = duckdb.connect()
    if args.threads > 0:
        con.execute(f"SET threads = {args.threads}")  # nosemgrep: python.lang.security.audit.formatted-sql-query.formatted-sql-query, python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- benchmark or CI script over its own generated tables
    if args.memory:
        con.execute(f"SET memory_limit = '{args.memory}'")  # nosemgrep: python.lang.security.audit.formatted-sql-query.formatted-sql-query, python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- benchmark or CI script over its own generated tables
        # An in-memory database has nowhere to spill unless told; without this
        # a limit below the working set is an out-of-memory error, not a spill.
        con.execute("SET temp_directory = '/tmp/duckdb-rivals-spill'")
    session_ms = (time.monotonic() - START) * 1000

    right_n = max(args.rows // args.ratio, 1)
    gen_start = time.monotonic()
    # Materialised, as the Go engine's frames and Spark's cached ranges are:
    # the join must read real tables, not fold the generator into itself.
    payload = []
    for c in range(3, args.cols):
        if c % 6 == 5:
            payload.append(f"'payload-' || (i % 1024)::VARCHAR AS p{c}")
        else:
            payload.append(f"i + {c} AS p{c}")
    extra = ("," + ",".join(payload)) if payload else ""
    con.execute(  # nosemgrep: python.lang.security.audit.formatted-sql-query.formatted-sql-query, python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- benchmark or CI script over its own generated tables
        f"""CREATE TABLE l AS
            SELECT i AS id,
                   CASE WHEN i % 20 = 0 THEN NULL ELSE i % {right_n} END AS key,
                   i * 7 AS amount{extra}
            FROM range(0, {args.rows}) t(i)"""  # nosec B608 -- benchmark or CI script over its own generated tables
    )
    con.execute(  # nosemgrep: python.lang.security.audit.formatted-sql-query.formatted-sql-query, python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- benchmark or CI script over its own generated tables
        f"""CREATE TABLE r AS
            SELECT i AS key, 'label-' || i::VARCHAR AS label
            FROM range(0, {right_n}) t(i)"""  # nosec B608 -- benchmark or CI script over its own generated tables
    )
    gen_ms = (time.monotonic() - gen_start) * 1000

    join_start = time.monotonic()
    if args.sink == "produce":
        row = con.execute(
            "SELECT count(*), sum(amount), sum(length(label)) FROM l JOIN r USING (key)"
        ).fetchone()
        out = row[0]
    elif args.sink == "materialise":
        con.execute("CREATE TABLE j AS SELECT * FROM l JOIN r USING (key)")
        out = con.execute("SELECT count(*) FROM j").fetchone()[0]
    else:
        out = con.execute("SELECT count(*) FROM l JOIN r USING (key)").fetchone()[0]
    join_ms = (time.monotonic() - join_start) * 1000

    total_ms = (time.monotonic() - START) * 1000
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    if sys.platform == "darwin":
        peak //= 1 << 20  # bytes on macOS
    else:
        peak //= 1 << 10  # kilobytes on Linux
    threads = args.threads or con.execute("SELECT current_setting('threads')").fetchone()[0]
    print(
        f"engine=duckdb version={duckdb.__version__} rows_left={args.rows} rows_right={right_n} "
        f"threads={threads} cols={args.cols} sink={args.sink} out={out} session_ms={session_ms:.0f} "
        f"gen_ms={gen_ms:.0f} join_ms={join_ms:.0f} total_ms={total_ms:.0f} peak_mib={peak}"
    )


if __name__ == "__main__":
    main()
