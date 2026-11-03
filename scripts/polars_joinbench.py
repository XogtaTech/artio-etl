"""The Polars half of the join benchmark, matching cmd/joinbench exactly.

Same problem as spark_joinbench.py and duckdb_joinbench.py; see those for the
shape and the 0.95n check. Polars reads its thread count from the environment
before it is imported, so --threads is applied by setting POLARS_MAX_THREADS
here, ahead of the import. The lazy frame is collected through the streaming
engine when --streaming is given, which is the mode that bounds memory and is
the fair comparison with the Go engine's spill; the default in-memory engine is
what most Polars users run.

    .bench-venv/bin/python scripts/polars_joinbench.py --rows 10000000 --threads 12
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
    parser.add_argument("--ratio", type=int, default=5)
    parser.add_argument("--cols", type=int, default=3,
                        help="columns on the left: id, key, amount, then payload, every sixth a string")
    parser.add_argument("--threads", type=int, default=0, help="0 = Polars's default (all cores)")
    parser.add_argument("--sink", choices=("produce", "count", "materialise"), default="produce",
                        help="materialise collects the whole joined frame, as the Go engine does")
    parser.add_argument("--streaming", action="store_true", help="collect with the streaming engine")
    args = parser.parse_args()
    if args.threads > 0:
        os.environ["POLARS_MAX_THREADS"] = str(args.threads)

    import polars as pl

    session_ms = (time.monotonic() - START) * 1000

    right_n = max(args.rows // args.ratio, 1)
    gen_start = time.monotonic()
    # Materialised eagerly, as in the other halves, so the join reads data
    # rather than a generator.
    ids = pl.int_range(0, args.rows, eager=True, dtype=pl.Int64)
    payload = []
    for c in range(3, args.cols):
        if c % 6 == 5:
            payload.append((pl.lit("payload-") + (pl.col("id") % 1024).cast(pl.Utf8)).alias(f"p{c}"))
        else:
            payload.append((pl.col("id") + c).alias(f"p{c}"))
    left = pl.DataFrame({"id": ids}).with_columns(
        pl.when(pl.col("id") % 20 == 0)
        .then(None)
        .otherwise(pl.col("id") % right_n)
        .cast(pl.Int64)
        .alias("key"),
        (pl.col("id") * 7).alias("amount"),
        *payload,
    )
    rk = pl.int_range(0, right_n, eager=True, dtype=pl.Int64)
    right = pl.DataFrame({"key": rk}).with_columns(
        (pl.lit("label-") + pl.col("key").cast(pl.Utf8)).alias("label")
    )
    gen_ms = (time.monotonic() - gen_start) * 1000

    join_start = time.monotonic()
    # Polars drops nulls from an inner join key by default (nulls_equal=False),
    # which matches SQL and the Go engine: a null key matches nothing.
    q = left.lazy().join(right.lazy(), on="key", how="inner")
    engine = "streaming" if args.streaming else "auto"
    if args.sink == "materialise":
        joined = q.collect(engine=engine)
        out = joined.height
    else:
        if args.sink == "produce":
            q = q.select(
                pl.len().alias("n"),
                pl.col("amount").sum(),
                pl.col("label").str.len_bytes().sum(),
            )
        else:
            q = q.select(pl.len().alias("n"))
        out = int(q.collect(engine=engine)["n"][0])
    join_ms = (time.monotonic() - join_start) * 1000

    total_ms = (time.monotonic() - START) * 1000
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    peak //= (1 << 20) if sys.platform == "darwin" else (1 << 10)
    print(
        f"engine=polars version={pl.__version__} rows_left={args.rows} rows_right={right_n} "
        f"threads={pl.thread_pool_size()} cols={args.cols} sink={args.sink} streaming={args.streaming} out={out} "
        f"session_ms={session_ms:.0f} gen_ms={gen_ms:.0f} join_ms={join_ms:.0f} "
        f"total_ms={total_ms:.0f} peak_mib={peak}"
    )


if __name__ == "__main__":
    main()
