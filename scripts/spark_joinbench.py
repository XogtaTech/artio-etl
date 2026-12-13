"""The Spark half of the join benchmark, matching cmd/joinbench exactly.

The comparison is only worth anything if both engines are given the same
problem and the same machine, and the first version of this measurement was not
— it ran a single-threaded Go join against Spark on `local[2]` on a 12-core box
and reported the difference as a property of the two engines. So: same row
counts, same key distribution, same null fraction, same join, `local[12]`, and
wall clock from process start rather than time inside the operator. A run that
computes in 40ms but waits four seconds for a JVM is a four-second run to
whoever scheduled it.

Left side is n rows of (id, key, amount) with every twentieth key null; the
right side is n/5 rows of (key, label) so every non-null key matches exactly
once. Both engines therefore return 0.95n rows, which is the check that the two
are doing the same work.

Run it from the etl-engine virtualenv, which has pyspark and the JDK discovery
(ETL_ENGINE is a checkout of etl-engine):

    PYTHONPATH="$ETL_ENGINE/engine/src" \\
      "$ETL_ENGINE/.venv/bin/python" scripts/spark_joinbench.py --rows 10000000
"""

from __future__ import annotations

import argparse
import time

# Wall clock starts before the JVM does, because the JVM start is the cost being
# measured. Python's own interpreter startup (~50ms) is outside it.
START = time.monotonic()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=1_000_000)
    parser.add_argument("--ratio", type=int, default=5)
    parser.add_argument("--master", default="local[12]")
    parser.add_argument("--driver-memory", default="8g")
    parser.add_argument(
        "--sink",
        choices=("count", "noop"),
        default="count",
        help="count is the cheaper action; noop forces every output row to be produced",
    )
    args = parser.parse_args()

    from etl_engine import spark_env

    spark_env.configure_environment()

    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.master(args.master)
        .appName("joinbench")
        .config("spark.driver.memory", args.driver_memory)
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    session_ms = (time.monotonic() - START) * 1000

    right_n = max(args.rows // args.ratio, 1)
    left = spark.range(0, args.rows).selectExpr(
        "id as id",
        # Every twentieth key is null, so the null-handling path is exercised at
        # scale rather than only in the fixtures. A null key matches nothing.
        f"case when id % 20 = 0 then cast(null as bigint) else id % {right_n} end as key",
        "id * 7 as amount",
    )
    right = spark.range(0, right_n).selectExpr(
        "id as key", "concat('label-', cast(id as string)) as label"
    )
    # `on="key"` is USING semantics: the key column is emitted once, which is
    # what the Go engine does too.
    joined = left.join(right, on="key", how="inner")

    join_start = time.monotonic()
    if args.sink == "noop":
        joined.write.format("noop").mode("overwrite").save()
        out = -1
    else:
        out = joined.count()
    join_ms = (time.monotonic() - join_start) * 1000

    total_ms = (time.monotonic() - START) * 1000
    print(
        f"rows_left={args.rows} rows_right={right_n} master={args.master} "
        f"sink={args.sink} out={out} session_ms={session_ms:.0f} "
        f"join_ms={join_ms:.0f} total_ms={total_ms:.0f}"
    )
    spark.stop()


if __name__ == "__main__":
    main()
