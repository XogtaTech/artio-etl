"""The Polars half of the fourth round (function-heavy shapes), for the shapes
Polars expresses idiomatically: scalar_wide, filter_heavy, window_wide,
aggregate_wide, explode_agg, join_window_agg.

Same Parquet files as the Go runner and DuckDB, written to Parquet the same
way; appends one line per run to <dir>/fn-polars.tsv. Semantic differences from
Spark are handled in the expressions and noted where they occur; what Polars
has no function for (md5, sha2, xxhash64) is excluded from its scalar_wide and
listed in docs/RIVALS.md. Polars has no counterpart for the "everything"
shape's md5, so that shape is not run here.

    .bench-venv/bin/python scripts/polars_fnbench.py --dir /tmp/gaps-fn --threads 12 --reps 4
"""

from __future__ import annotations

import argparse
import glob
import os
import resource
import time


def make_plans(pl, events, customers, n):
    """The Polars plans of the six idiomatic shapes, lazily, over the two scans."""
    custs = max(n // 20, 1)
    C = pl.col

    def scalar_wide() -> pl.LazyFrame:
        up, cr = C("updated_at"), C("created_at")
        return events.select(
            "event_id", "cust_id", "email", "region", "created_at", "discount",
            C("email").str.to_uppercase().alias("s_upper"),
            C("email").str.to_lowercase().alias("s_lower"),
            C("note").str.strip_chars(" ").alias("s_trim"),
            C("email").str.slice(1, 5).alias("s_substring"),
            # Spark's concat_ws skips nulls; the separator is the constant "|"
            pl.concat_str([C("email"), C("region")], separator="|", ignore_nulls=True).alias("s_concat_ws"),
            C("region").str.pad_start(6, "*").alias("s_lpad"),
            C("email").str.replace_all("Example", "Sample", literal=True).alias("s_replace"),
            C("email").str.split("@").list.get(1, null_on_oob=True).alias("s_split_part"),
            C("note").str.replace_all("[0-9]+", "#").alias("s_regexp_replace"),
            C("note").str.extract(r"ref=([A-Z]+-[0-9]+)", 1).alias("s_regexp_extract"),
            # initcap: lower-case, then upper-case the first letter of each space-delimited word
            C("note").str.to_lowercase().str.split(" ")
            .list.eval(pl.element().str.slice(0, 1).str.to_uppercase() + pl.element().str.slice(1))
            .list.join(" ").alias("s_initcap"),
            C("email").str.len_chars().alias("s_length"),
            up.dt.strftime("%Y-%m-%d %H:%M").alias("d_format"),
            up.dt.truncate("1mo").alias("d_trunc"),
            (up.dt.date() - cr.dt.date()).dt.total_days().alias("d_datediff"),
            up.dt.date().dt.offset_by("3mo").alias("d_add_months"),
            up.dt.epoch("s").alias("d_unix"),
            up.dt.year().alias("d_year"),
            up.dt.month().alias("d_month"),
            (up.dt.weekday() % 7 + 1).alias("d_dow"),  # Spark: Sunday = 1; Polars: Monday = 1
            C("ship_date").str.to_date("%Y-%m-%d").alias("d_to_date"),
            up.dt.offset_by("36h").alias("d_tsadd"),
            up.dt.month_end().dt.date().alias("d_last_day"),
            C("price").round(2, mode="half_away_from_zero").alias("m_round"),
            C("price").round(2, mode="half_to_even").alias("m_bround"),
            C("amount_cents").abs().alias("m_abs"),
            (C("amount_cents") % 7).alias("m_pmod"),  # Polars' % is floored, so non-negative here
            pl.max_horizontal("price", "discount").alias("m_greatest"),
            pl.min_horizontal("price", "discount").alias("m_least"),
            C("qty").log().alias("m_ln"),
            C("price").sqrt().alias("m_sqrt"),
            C("amount_cents").fill_null(0).cast(pl.String).alias("c_coalesce"),
            pl.when(C("region") == "US").then(None).otherwise(C("region")).alias("c_nullif"),
            pl.when(C("email").is_not_null()).then(pl.lit("has")).otherwise(pl.lit("none")).alias("c_nvl2"),
            pl.when(C("flag")).then(pl.lit("vip")).otherwise(pl.lit("std")).alias("c_if"),
            C("payload").str.json_path_match("$.k").alias("j_kind"),
            C("payload").str.json_path_match("$.n.d").alias("j_nested"),
            C("tags").list.contains("t3").alias("n_contains"),
            C("tags").list.len().alias("n_array_size"),
            C("tags").list.get(1, null_on_oob=True).alias("n_try_element"),
            C("tags").list.join(",").alias("n_join"),
            C("tags").list.sort().alias("n_sorted"),
            C("code").str.to_integer(strict=False).alias("k_try_int"),
            C("amount_cents").cast(pl.String).alias("k_str"),
        )

    def filter_heavy() -> pl.LazyFrame:
        e = C("email")
        return events.filter(
            (C("event_id") >= 1000) & (C("event_id") < n - 1000),
            (C("amount_cents") > -40000) & (C("amount_cents") <= 45000),
            (C("region") != "MEA") & C("region").is_in(["US", "EU", "APAC", "LATAM", "UK", "CA"]),
            (C("updated_at") >= pl.datetime(2026, 1, 15, time_zone="UTC")) & (C("updated_at") < pl.datetime(2026, 12, 1, time_zone="UTC")),
            C("cust_id").is_between(10, custs - 10),
            C("qty") >= 2,
            (e.str.contains(r"^User.*9@example\.com$") | e.str.ends_with("1@Example.COM") | e.str.ends_with("3@Example.COM")),
            e.str.contains(r"^User[0-9]*[1-8]@"),
            C("qty").is_in([2, 4, 6, 8, 10, 12, 14, 16, 18, 20]),
            C("price").is_between(100, 1100),
            pl.when(C("amount_cents").is_null()).then(0).when(C("amount_cents") < 0).then(1).otherwise(2) != 1,
            C("discount").ne_missing(0.05),
            (C("amount_cents") * C("qty")) % 3 == 0,
        ).select(
            "event_id", "cust_id", "amount_cents", "region", "email", "qty", "price", "discount",
            e.str.to_lowercase().alias("email_lower"),
            C("region").str.to_lowercase().alias("region_lower"),
            C("updated_at").dt.month().alias("month"),
        )

    def window_wide() -> pl.LazyFrame:
        over = dict(partition_by="cust_id", order_by="updated_at")
        a = C("amount_cents")
        cnt = pl.len().over("cust_id")
        rk_min = C("updated_at").rank("min").over(**over)
        pos = C("updated_at").rank("ordinal").over(**over) - 1
        q, rem = cnt // 4, cnt % 4
        big = rem * (q + 1)
        # rows in the frame = position of the last peer (1-based); nulls are peers of each other
        peers = ["cust_id", "updated_at"]
        frame_end = pos + pl.len().over(peers, order_by="updated_at") - pl.int_range(pl.len()).over(peers, order_by="updated_at")
        ntile = pl.when(pos < big).then(pos // (q + 1) + 1).otherwise(rem + (pos - big) // pl.max_horizontal(q, 1) + 1)
        base = events.select(
            "event_id", "cust_id", "amount_cents", "updated_at",
            (pos + 1).alias("w_row_number"),
            rk_min.alias("w_rank"),
            C("updated_at").rank("dense").over(**over).alias("w_dense_rank"),
            pl.when(cnt > 1).then((rk_min - 1) / (cnt - 1)).otherwise(0.0).alias("w_percent_rank"),
            (C("updated_at").rank("max").over(**over) / cnt).alias("w_cume_dist"),
            ntile.alias("w_ntile"),
            a.shift(1).over(**over).alias("w_lag"),
            a.shift(-1, fill_value=0).over(**over).alias("w_lead"),
            a.first().over(**over).alias("w_first"),
            # Spark's default frame (RANGE UNBOUNDED PRECEDING to CURRENT ROW): the frame
            # ends at the last peer, so last_value is the value of the last row sharing
            # this updated_at, and nth_value(2) is null until the frame holds two rows.
            a.last().over(["cust_id", "updated_at"], order_by="updated_at").alias("w_last"),
            pl.when(frame_end >= 2).then(a.get(1, null_on_oob=True).over(**over)).alias("w_nth"),
        )
        return base.filter((C("w_row_number") == 1) | ((C("w_ntile") == 4) & (C("amount_cents") - C("w_lag") > 49000)))

    def aggregate_wide() -> pl.LazyFrame:
        having = n // (8 * 365)
        return (
            events.with_columns(C("updated_at").dt.date().alias("day"))
            .group_by("region", "day")
            .agg(
                C("event_id").count().alias("n_rows"),
                C("amount_cents").count().alias("n_amount"),
                C("cust_id").n_unique().alias("n_cust"),
                C("amount_cents").sum().alias("sum_amount"),
                C("price").mean().alias("avg_price"),
                C("amount_cents").min().alias("min_amount"),
                C("price").max().alias("max_price"),
                C("price").std(ddof=1).alias("sd_price"),
                C("price").var(ddof=0).alias("var_price"),
                C("price").median().alias("med_price"),
                C("price").quantile(0.5, interpolation="lower").alias("p50_price"),
                C("qty").unique().sort().alias("set_qty"),
                C("region").first().alias("any_region"),
                C("price").get(C("event_id").arg_max()).alias("price_at_last"),
                C("cust_id").get(C("updated_at").arg_min()).alias("cust_at_first"),
                C("flag").sum().alias("n_flag"),
                C("code").str.join(",").alias("codes"),
                pl.corr("price", "amount_cents").alias("corr_price_amount"),
                C("flag").all().alias("all_flag"),
                C("flag").any().alias("any_flag"),
                C("cust_id").approx_n_unique().alias("approx_cust"),
                pl.cov("price", "qty", ddof=0).alias("cov_price_qty"),
            )
            .filter(C("n_cust") > having)
        )

    def explode_agg() -> pl.LazyFrame:
        return (
            events.select("event_id", "tags", "price").explode("tags").filter(C("tags").is_not_null())
            .group_by("tags")
            .agg(C("event_id").count().alias("n"), C("event_id").n_unique().alias("n_events"), C("price").sum().alias("sum_price"))
            .rename({"tags": "tag"})
        )

    def join_window_agg() -> pl.LazyFrame:
        rec = events.select("cust_id", "amount_cents", C("updated_at").rank("ordinal", descending=True).over("cust_id").alias("recency"))
        return (
            rec.filter(C("recency") <= 3).join(customers.select("cust_id", "home_region", "balance"), on="cust_id")
            .group_by("home_region")
            .agg(
                C("amount_cents").sum().alias("total_cents"), C("balance").mean().alias("avg_balance"),
                C("cust_id").count().alias("events"), C("cust_id").n_unique().alias("custs"),
                C("amount_cents").min().alias("min_cents"), C("amount_cents").max().alias("max_cents"),
                C("amount_cents").std(ddof=1).alias("sd_cents"), C("balance").max().alias("max_balance"),
            )
        )

    plans = {
        "scalar_wide": scalar_wide, "filter_heavy": filter_heavy, "window_wide": window_wide,
        "aggregate_wide": aggregate_wide, "explode_agg": explode_agg, "join_window_agg": join_window_agg,
    }
    return plans


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", required=True)
    ap.add_argument("--threads", type=int, default=12)
    ap.add_argument("--reps", type=int, default=4)
    ap.add_argument("--shapes", default="")
    args = ap.parse_args()
    os.environ["POLARS_MAX_THREADS"] = str(args.threads)
    import polars as pl

    ev = sorted(glob.glob(os.path.join(args.dir, "lake", "**", "events", "**", "*.parquet"), recursive=True))
    cu = sorted(glob.glob(os.path.join(args.dir, "lake", "**", "customers", "**", "*.parquet"), recursive=True))
    events = pl.scan_parquet(ev)
    customers = pl.scan_parquet(cu)
    n = events.select(pl.len()).collect().item()
    plans = make_plans(pl, events, customers, n)
    want = {s for s in args.shapes.split(",") if s}
    out = os.path.join(args.dir, "out-fn", "polars")
    os.makedirs(out, exist_ok=True)
    tsv = open(os.path.join(args.dir, "fn-polars.tsv"), "a")
    for name, build in plans.items():
        if want and name not in want:
            continue
        path = os.path.join(out, f"{name}.parquet")
        for rep in range(args.reps):
            if os.path.exists(path):
                os.remove(path)
            start = time.monotonic()
            df = build().collect(engine="streaming")
            df.write_parquet(path)
            ms = (time.monotonic() - start) * 1000
            rows_out = df.height
            del df
            rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
            tsv.write(f"{name}\t{rep}\t{n}\t{rows_out}\t{ms:.0f}\t{n / (ms / 1000):.0f}\t{rss}\n")
            tsv.flush()
            print(f"fn {name:<16} rep={rep} rows_out={rows_out:<9} {ms:8.0f}ms rss={rss / 1e6:.0f}MB")
    tsv.close()


if __name__ == "__main__":
    main()
