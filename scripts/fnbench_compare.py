"""The correctness gate of the fourth round: compare an engine's output
Parquet against DuckDB's, shape by shape, before any timing counts.

Both outputs are read by DuckDB. The check is: same columns, same row count,
and after a full outer join on the shape's key, every column equal -- floats to
1e-9 relative, approx_count_distinct to 2%, listagg and collect_set after
sorting, everything else as text. Exits 1 if any shape fails.

    .bench-venv/bin/python scripts/fnbench_compare.py --dir /tmp/gaps-fn --engine go4w
    .bench-venv/bin/python scripts/fnbench_compare.py --dir /tmp/gaps-fn --engine polars
"""

from __future__ import annotations

import argparse
import glob
import os
import sys

KEYS = {
    "scalar_wide": ["event_id"], "scalar_extra": ["event_id"], "filter_heavy": ["event_id"], "window_wide": ["event_id"],
    "aggregate_wide": ["region", "day"], "explode_agg": ["tag"],
    "join_window_agg": ["home_region"], "everything": ["home_region", "mon"],
}
# Column-specific modes. approx: within 2%. gk: percentile_approx (see the branch below). split: a delimited string compared
# as a sorted list. set: a list compared sorted.
MODES = {
    "scalar_extra": {"e_array_distinct": "set"},
    "aggregate_wide": {"approx_cust": "approx:n_cust", "p50_price": "gk", "codes": "split", "set_qty": "set"},
}
FLOATS = ("DOUBLE", "FLOAT")
# Columns an engine has no function for, left out of its output and so out of
# the comparison (listed in docs/RIVALS.md).
EXCLUDED = {"polars": {"scalar_wide": {"s_md5", "s_sha2"}}}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", required=True)
    ap.add_argument("--engine", required=True, help="go4w, go1w or polars")
    ap.add_argument("--shapes", default="")
    ap.add_argument("--rel", type=float, default=1e-9)
    args = ap.parse_args()
    import duckdb

    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    want = {s for s in args.shapes.split(",") if s}
    failed = False
    for shape, keys in KEYS.items():
        if want and shape not in want:
            continue
        if args.engine == "polars" and shape in ("scalar_extra", "everything"):
            print(f"{shape:<16} polars  not run (no Polars counterpart)")
            continue
        if args.engine.startswith("go"):
            files = sorted(glob.glob(os.path.join(args.dir, "out-fn", args.engine.replace("go4w", "go4w"), shape, "**", "*.parquet"), recursive=True))
        else:
            files = sorted(glob.glob(os.path.join(args.dir, "out-fn", args.engine, shape + "*.parquet")))
        ref = os.path.join(args.dir, "out-fn", "duckdb", shape + ".parquet")
        if not files or not os.path.exists(ref):
            print(f"{shape}: MISSING output ({len(files)} engine files, reference {os.path.exists(ref)})")
            failed = True
            continue
        con.execute(f"CREATE OR REPLACE TEMP VIEW g AS SELECT * FROM read_parquet({files!r})")  # nosec B608 -- benchmark or CI script over its own generated tables  # nosemgrep: python.lang.security.audit.formatted-sql-query.formatted-sql-query -- benchmark or CI script over its own generated tables
        con.execute(f"CREATE OR REPLACE TEMP VIEW d AS SELECT * FROM read_parquet('{ref}')")  # nosec B608 -- benchmark or CI script over its own generated tables  # nosemgrep: python.lang.security.audit.formatted-sql-query.formatted-sql-query, python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- benchmark or CI script over its own generated tables
        gt = {r[0]: r[1] for r in con.execute("DESCRIBE g").fetchall()}
        dt = {r[0]: r[1] for r in con.execute("DESCRIBE d").fetchall()}
        ng = con.execute("SELECT count(*) FROM g").fetchone()[0]
        nd = con.execute("SELECT count(*) FROM d").fetchone()[0]
        problems = []
        skipped = EXCLUDED.get(args.engine, {}).get(shape, set())
        for c in skipped:
            dt.pop(c, None)
        if set(gt) != set(dt):
            problems.append(f"columns differ: only engine {sorted(set(gt) - set(dt))}, only duckdb {sorted(set(dt) - set(gt))}")
        if ng != nd:
            problems.append(f"row count {ng} vs {nd}")
        cols = [c for c in dt if c in gt and c not in keys]
        on = " AND ".join(f"g.{k} IS NOT DISTINCT FROM d.{k}" for k in keys)
        bad: dict[str, int] = {}
        if ng == nd and not problems:
            exprs = []
            for c in cols:
                mode = MODES.get(shape, {}).get(c, "")
                a, b = f"g.{c}", f"d.{c}"
                if mode.startswith("approx:"):
                    # The engine's value against DuckDB's exact count of the
                    # same thing, within 2%; DuckDB's own estimate is reported
                    # below against the same exact count.
                    ex = f"d.{mode.split(':')[1]}"
                    e = f"NOT (({a} IS NULL AND {ex} IS NULL) OR abs({a} - {ex}) <= 0.02 * greatest({ex}, 1))"
                elif mode == "gk":
                    # percentile_approx is Spark's Greenwald-Khanna sketch (accuracy 10000),
                    # exact only while a group is under about 5,000 rows; above that it answers
                    # a value within n/10000 ranks of the exact quantile, which DuckDB's
                    # quantile_disc and Polars' quantile are not. Equal below the threshold; above
                    # it within a few rank steps (the value range spread over the group).
                    e = (f"NOT (({a} IS NULL AND {b} IS NULL) OR {a} = {b} OR (d.n_rows >= 5000 AND "
                         f"abs({a} - {b}) <= 4 * (d.n_rows / 10000.0 + 1) * d.max_price / d.n_rows))")
                elif mode == "split":
                    e = f"list_sort(string_split({a}, ',')) IS DISTINCT FROM list_sort(string_split({b}, ','))"
                elif mode == "set":
                    e = f"list_sort({a})::VARCHAR IS DISTINCT FROM list_sort({b})::VARCHAR"
                elif gt[c] in FLOATS or dt[c] in FLOATS:
                    e = (f"NOT (({a} IS NULL AND {b} IS NULL) OR ({a} IS NOT NULL AND {b} IS NOT NULL AND "
                         f"(({a} = {b}) OR abs({a} - {b}) <= {args.rel} * greatest(abs({a}), abs({b})) + 1e-12)))")
                else:
                    e = f"{a}::VARCHAR IS DISTINCT FROM {b}::VARCHAR"
                exprs.append(f"count(*) FILTER (WHERE {e}) AS {c}")
            sel = ", ".join(exprs) if exprs else "0 AS none"
            row = con.execute(f"SELECT count(*) FILTER (WHERE g.{keys[0]} IS NULL) AS only_d, "  # nosec B608 -- benchmark or CI script over its own generated tables
                              f"count(*) FILTER (WHERE d.{keys[0]} IS NULL) AS only_g, {sel} "
                              f"FROM g FULL OUTER JOIN d ON {on}").fetchall()[0]
            only_d, only_g = row[0], row[1]
            if only_d or only_g:
                problems.append(f"keys only in duckdb {only_d}, only in engine {only_g}")
            for c, v in zip(cols, row[2:]):
                if v and c == "approx_cust" and args.engine == "polars":
                    # an estimator against an exact count: reported, not gated
                    print(f"    polars approx_n_unique vs exact: {v} of {ng} groups over 2%")
                elif v:
                    bad[c] = v
            if bad:
                problems.append("mismatched columns " + ", ".join(f"{c}={v}" for c, v in bad.items()))
                c0 = next(iter(bad))
                ex = con.execute(f"SELECT {', '.join('g.' + k for k in keys)}, g.{c0}::VARCHAR, d.{c0}::VARCHAR "  # nosec B608 -- benchmark or CI script over its own generated tables
                                 f"FROM g JOIN d ON {on} WHERE g.{c0}::VARCHAR IS DISTINCT FROM d.{c0}::VARCHAR LIMIT 3").fetchall()
                problems.append(f"e.g. {c0}: {ex}")
        if shape == "aggregate_wide" and "approx_cust" in dt:
            st = con.execute("SELECT avg(abs(approx_cust - n_cust) / n_cust), max(abs(approx_cust - n_cust) / n_cust), "
                             "count(*) FILTER (WHERE abs(approx_cust - n_cust) > 0.02 * n_cust) FROM d").fetchone()
            print(f"    duckdb approx_count_distinct vs exact: mean error {st[0]:.4f}, max {st[1]:.4f}, groups over 2%: {st[2]}")
        status = "MATCH" if not problems else "MISMATCH"
        print(f"{shape:<16} {args.engine:<7} {status}  rows {ng} vs {nd}, {len(cols)} columns compared" + (f", excluded {sorted(skipped)}" if skipped else "") + ("" if not problems else "\n    " + "\n    ".join(problems)))
        failed |= bool(problems)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
