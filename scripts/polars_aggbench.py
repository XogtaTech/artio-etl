"""The Polars half of the grouped-aggregate benchmark, matching cmd/aggbench.

Same shape as duckdb_aggbench.py. Polars reads its thread count from the
environment before import, so --threads sets POLARS_MAX_THREADS first. The
price column is a Polars Decimal(18,2); its sum is exact there as it is in the
Go engine and DuckDB.

    .bench-venv/bin/python scripts/polars_aggbench.py --rows 20000000 --groups 1000 --threads 12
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
    parser.add_argument("--rows", type=int, default=1_000_000)
    parser.add_argument("--groups", type=int, default=1000)
    parser.add_argument("--threads", type=int, default=0)
    parser.add_argument("--streaming", action="store_true")
    args = parser.parse_args()
    if args.threads > 0:
        os.environ["POLARS_MAX_THREADS"] = str(args.threads)

    import polars as pl

    session_ms = (time.monotonic() - START) * 1000

    gen_start = time.monotonic()
    i = pl.int_range(0, args.rows, eager=True, dtype=pl.Int64)
    t = pl.DataFrame({"i": i}).select(
        ((pl.col("i") * 7919) % args.groups).alias("key"),
        pl.when(pl.col("i") % 20 == 0).then(None).otherwise(pl.col("i") % 1000).cast(pl.Int64).alias("amount"),
        ((pl.col("i") % 10000) + 1).cast(pl.Decimal(18, 2)).truediv(100).alias("price"),
    )
    gen_ms = (time.monotonic() - gen_start) * 1000

    agg_start = time.monotonic()
    q = t.lazy().group_by("key").agg(
        pl.col("amount").count().alias("count_amount"),
        pl.col("amount").sum().alias("sum_amount"),
        pl.col("amount").mean().alias("avg_amount"),
        pl.col("amount").min().alias("min_amount"),
        pl.col("amount").max().alias("max_amount"),
        pl.col("price").sum().alias("sum_price"),
    )
    g = q.collect(engine="streaming" if args.streaming else "auto")
    out = g.height
    check = int(g["sum_amount"].sum())
    agg_ms = (time.monotonic() - agg_start) * 1000

    total_ms = (time.monotonic() - START) * 1000
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    peak //= (1 << 20) if sys.platform == "darwin" else (1 << 10)
    print(
        f"engine=polars version={pl.__version__} rows={args.rows} groups={args.groups} "
        f"threads={pl.thread_pool_size()} streaming={args.streaming} out={out} check={check} "
        f"session_ms={session_ms:.0f} gen_ms={gen_ms:.0f} join_ms={agg_ms:.0f} "
        f"total_ms={total_ms:.0f} peak_mib={peak}"
    )


if __name__ == "__main__":
    main()
