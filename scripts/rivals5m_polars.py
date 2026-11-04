"""The Polars half of the fifth round (docs/COMPARISON-20261104.md).

The six function-heavy shapes Polars expresses idiomatically are
scripts/polars_fnbench.py's plans, unchanged (scalar_extra and everything have
no Polars counterpart, as in the fourth round). The new shapes are written here:
quality_gate, postgres_ingest and postgres_join_agg (through connectorx:
pl.read_database_uri(..., engine="connectorx", partition_on=..., partition_num=8),
the idiomatic Polars path; its WHERE clause is written into the query because
connectorx has no predicate pushdown), and the second half of the ebcdic_ingest
stand-in (Polars has no EBCDIC reader: it loads the Parquet mainframeconv
decoded and does the casts).

One process runs one shape, --reps times; the first is the warm-up. Appends
`shape engine phase rep rows_out ms session_ms peak_rss_kb` to --tsv.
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

PG_URI = "postgresql://bench:bench@localhost:54329/bench"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--shape", required=True)
    ap.add_argument("--lake", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--tsv", required=True)
    ap.add_argument("--threads", type=int, default=12)
    ap.add_argument("--reps", type=int, default=4)
    ap.add_argument("--partitions", type=int, default=8, help="connectorx partition_num")
    ap.add_argument("--decoded", default="")
    args = ap.parse_args()
    os.environ["POLARS_MAX_THREADS"] = str(args.threads)
    import polars as pl
    from polars_fnbench import make_plans

    ev = sorted(glob.glob(os.path.join(args.lake, "lake", "**", "events", "**", "*.parquet"), recursive=True))
    cu = sorted(glob.glob(os.path.join(args.lake, "lake", "**", "customers", "**", "*.parquet"), recursive=True))
    events, customers = pl.scan_parquet(ev), pl.scan_parquet(cu)
    n = 5_000_000
    C = pl.col
    os.makedirs(args.out, exist_ok=True)

    def pg(query: str, partitioned: bool = True) -> pl.DataFrame:
        kw = {"partition_on": "event_id", "partition_num": args.partitions} if partitioned else {}
        return pl.read_database_uri(query, PG_URI, engine="connectorx", **kw)

    def quality_gate():
        df = events.select("event_id", "cust_id", "amount_cents", "updated_at", "region", "email").collect(engine="streaming")
        return {"events_clean": df.filter(C("email").is_not_null()), "events_rejected": df.filter(C("email").is_null())}

    def postgres_ingest():
        return {"pg_events": pg("SELECT event_id, cust_id, amount_cents, updated_at, region, email, qty, price FROM bench.events")}

    def postgres_join_agg():
        # the filter is part of the query: connectorx pushes nothing down by itself
        df = pg("SELECT event_id, cust_id, amount_cents, updated_at, region, qty, price FROM bench.events "
                "WHERE updated_at >= '2026-03-01 00:00:00+00' AND updated_at < '2026-06-01 00:00:00+00' "
                "AND region IN ('US','EU','APAC')")
        out = (
            df.lazy().with_columns(C("updated_at").dt.date().alias("day"))
            .join(customers.select("cust_id", "balance"), on="cust_id", how="inner")
            .group_by("region", "day")
            .agg(C("event_id").count().alias("n_events"), C("cust_id").n_unique().alias("n_cust"),
                 C("amount_cents").sum().alias("sum_amount"), C("price").mean().alias("avg_price"),
                 C("amount_cents").min().alias("min_amount"), C("price").max().alias("max_price"),
                 C("qty").sum().alias("sum_qty"), C("balance").mean().alias("avg_balance"))
            .collect(engine="streaming")
        )
        return {"pg_daily": out}

    def ebcdic_step2():
        d = pl.read_parquet(args.decoded)
        out = d.select(
            "txn_id", "acct_no", "cust_id",
            C("txn_date").cast(pl.String).str.to_date("%Y%m%d").alias("txn_date_d"),
            C("post_date").cast(pl.String).str.to_date("%Y%m%d").alias("post_date_d"),
            "txn_type", "channel",
            C("amount").cast(pl.Decimal(18, 2)).alias("amount_d"), C("balance").cast(pl.Decimal(18, 2)).alias("balance_d"),
            C("fee").cast(pl.Decimal(12, 2)).alias("fee_d"),
            "currency", "merchant_name", "merchant_city", "mcc", "status", "branch_code", "teller_id",
            C("rate").cast(pl.Decimal(10, 4)).alias("rate_d"), "seq_no")
        return {"txn_decoded": out}

    plans = make_plans(pl, events, customers, n)
    runners = {"quality_gate": quality_gate, "postgres_ingest": postgres_ingest, "postgres_join_agg": postgres_join_agg,
               "ebcdic_ingest_step2": ebcdic_step2}
    for name, build in plans.items():
        runners[name] = (lambda b: lambda: {name_: b().collect(engine="streaming") for name_ in [None]})(build)
    if args.shape not in runners:
        sys.exit(f"{args.shape}: no Polars counterpart")
    session_ms = int((time.monotonic() - T0) * 1000)

    fname = args.shape.replace("_step2", "")  # the stand-in's second step is the ebcdic_ingest output
    tsv = open(args.tsv, "a")
    for rep in range(args.reps):
        for stale in glob.glob(os.path.join(args.out, fname + "*")):
            os.remove(stale)
        start = time.monotonic()
        frames = runners[args.shape]()
        rows_out = 0
        for name, df in frames.items():
            df.write_parquet(os.path.join(args.out, f"{fname}.{name or fname}.parquet"))
            rows_out += df.height
        ms = (time.monotonic() - start) * 1000
        del frames
        rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024
        tsv.write(f"{args.shape}\tpolars\t{args.shape}\t{rep}\t{rows_out}\t{ms:.0f}\t{session_ms}\t{rss}\n")
        tsv.flush()
        print(f"{args.shape} rep={rep} rows_out={rows_out} {ms:.0f} ms (session {session_ms} ms) rss={rss // 1024} MB")
    tsv.close()


if __name__ == "__main__":
    main()
