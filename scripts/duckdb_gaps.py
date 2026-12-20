"""The DuckDB half of the gaps analysis: the five daily shapes
internal/runner/gaps_test.go runs through the Go runner, over the same Parquet
files, written to Parquet the same way.

Reads the data files of the bench.events and bench.customers tables the Go test
created under ARTIO_GAPS_DIR/lake (the hadoop catalog's layout keeps a table's
files under <namespace>/<table>/data), runs each shape as one statement with a
COPY to Parquet, and prints the time of each. Reading Parquet directly rather
than through an Iceberg catalog gives DuckDB the lighter end of the comparison;
the Go runner resolves the table through its catalog and manifests first.

    .bench-venv/bin/python scripts/duckdb_gaps.py --dir /tmp/gaps --threads 12
"""

from __future__ import annotations

import argparse
import glob
import os
import shutil
import time


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dir", required=True, help="ARTIO_GAPS_DIR of the Go run")
    parser.add_argument("--threads", type=int, default=0)
    args = parser.parse_args()

    import duckdb

    events = sorted(glob.glob(os.path.join(args.dir, "lake", "**", "events", "**", "*.parquet"), recursive=True))
    customers = sorted(glob.glob(os.path.join(args.dir, "lake", "**", "customers", "**", "*.parquet"), recursive=True))
    if not events or not customers:
        raise SystemExit(f"no data files under {args.dir}/lake; run the Go test first")
    out = os.path.join(args.dir, "out-duckdb")
    shutil.rmtree(out, ignore_errors=True)
    os.makedirs(out)

    con = duckdb.connect()
    if args.threads > 0:
        con.execute(f"SET threads = {args.threads}")  # nosemgrep: python.lang.security.audit.formatted-sql-query.formatted-sql-query, python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- benchmark or CI script over its own generated tables
    con.execute(f"CREATE VIEW events AS SELECT * FROM read_parquet({events!r})")  # nosec B608 -- benchmark or CI script over its own generated tables  # nosemgrep: python.lang.security.audit.formatted-sql-query.formatted-sql-query -- benchmark or CI script over its own generated tables
    con.execute(f"CREATE VIEW customers AS SELECT * FROM read_parquet({customers!r})")  # nosec B608 -- benchmark or CI script over its own generated tables  # nosemgrep: python.lang.security.audit.formatted-sql-query.formatted-sql-query -- benchmark or CI script over its own generated tables
    n = con.execute("SELECT count(*) FROM events").fetchone()[0]

    shapes = {
        "copy": f"COPY (SELECT * FROM events) TO '{out}/copy.parquet' (FORMAT PARQUET)",  # nosec B608 -- benchmark or CI script over its own generated tables
        "transforms": (
            "COPY (SELECT event_id, cust_id, abs(amount_cents) AS amount_cents, updated_at, "  # nosec B608 -- benchmark or CI script over its own generated tables
            f"upper(region) AS region, lower(email) AS email FROM events) TO '{out}/transforms.parquet' (FORMAT PARQUET)"
        ),
        "window": (
            "COPY (SELECT * FROM (SELECT *, rank() OVER (PARTITION BY cust_id ORDER BY updated_at DESC NULLS LAST) AS recency_rank "  # nosec B608 -- benchmark or CI script over its own generated tables
            f"FROM events) WHERE recency_rank = 1) TO '{out}/window.parquet' (FORMAT PARQUET)"
        ),
        "quality": [
            f"COPY (SELECT * FROM events WHERE email IS NOT NULL) TO '{out}/quality_clean.parquet' (FORMAT PARQUET)",  # nosec B608 -- benchmark or CI script over its own generated tables
            f"COPY (SELECT * FROM events WHERE email IS NULL) TO '{out}/quality_rejected.parquet' (FORMAT PARQUET)",  # nosec B608 -- benchmark or CI script over its own generated tables
        ],
        "join_agg": (
            "COPY (SELECT home_region, sum(amount_cents) AS total_cents, avg(balance) AS avg_balance, "  # nosec B608 -- benchmark or CI script over its own generated tables
            "count(cust_id) AS events FROM events JOIN customers USING (cust_id) GROUP BY home_region "
            f"HAVING count(cust_id) > 0) TO '{out}/join_agg.parquet' (FORMAT PARQUET)"
        ),
    }
    tsv = open(os.path.join(args.dir, "gaps-duckdb.tsv"), "w")
    tsv.write("shape\trows_in\trows_out\tms\trows_per_s\n")
    for name, sql in shapes.items():
        stmts = sql if isinstance(sql, list) else [sql]
        start = time.monotonic()
        for s in stmts:
            con.execute(s)
        ms = (time.monotonic() - start) * 1000
        files = glob.glob(f"{out}/{name}*.parquet")
        rows_out = con.execute(f"SELECT count(*) FROM read_parquet({files!r})").fetchone()[0]  # nosec B608 -- benchmark or CI script over its own generated tables  # nosemgrep: python.lang.security.audit.formatted-sql-query.formatted-sql-query -- benchmark or CI script over its own generated tables
        line = f"{name}\t{n}\t{rows_out}\t{ms:.0f}\t{n / (ms / 1000):.0f}"
        tsv.write(line + "\n")
        print(f"gap {name:<10} rows_in={n:<9} rows_out={rows_out:<9} {ms:8.0f}ms")
    tsv.close()


if __name__ == "__main__":
    main()
