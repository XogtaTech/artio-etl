"""The correctness gate of the fifth round: an engine's output against the
reference, shape by shape, before any timing counts.

The reference is the Go engine's output (docs/COMPARISON-20261104.md) wherever
the Go engine ran the shape; ebcdic_ingest, which the Go engine refuses, is
compared against DuckDB's second step over the mainframeconv decode. Both sides
are read by DuckDB: an Iceberg table written by the Go engine or the PySpark
engine through iceberg_scan on its directory (so deletes and superseded files
are honoured), a DuckDB or Polars output as Parquet. The rule is
scripts/fnbench_compare.py's: same columns, same row count, then after a full
outer join on the shape's key every column equal. Floats to 1e-9 relative,
listagg/collect_set sorted, timestamps by instant, integer width ignored
(values compared as text), decimals at their own scale. approx_count_distinct is
gated against the exact count within --approx (the engine's estimator error is
printed). Exits 1 if any gated comparison fails.

    .bench-venv/bin/python scripts/rivals5m_compare.py --root /tmp/rivals5m --engine spark --reference go
"""

from __future__ import annotations

import argparse
import glob
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from fnbench_compare import FLOATS, KEYS as FN_KEYS, MODES as FN_MODES  # noqa: E402

# shape -> [(output name, table directory under an Iceberg out catalog or None for plain files)]
OUTPUTS = {
    **{s: [(s, "out/fn_" + s)] for s in FN_KEYS},
    "quality_gate": [("events_clean", "out/events_clean"), ("events_rejected", "quarantine/events_rejected")],
    "postgres_ingest": [("pg_events", "out/pg_events")],
    "postgres_join_agg": [("pg_daily", "out/pg_daily")],
    "ebcdic_ingest": [("txn_decoded", "out/txn_decoded")],
    "scd2_merge": [("customer_dim", "out/customer_dim")],
}
KEYS = {
    **FN_KEYS,
    "quality_gate": ["event_id"], "postgres_ingest": ["event_id"], "postgres_join_agg": ["region", "day"],
    "ebcdic_ingest": ["txn_id"], "scd2_merge": ["cust_id", "updated_at"],
}
MODES = {**FN_MODES}
# Columns an engine writes beyond the shape (the Go engine's quarantine carries its failure evidence) or
# that differ by construction (the run's id and clock) are not compared.
VOLATILE = {"_dq_run_id", "_dq_rejected_at"}
# Columns an engine has no function for, left out of its output and so out of the comparison.
EXCLUDED = {"polars": {"scalar_wide": {"s_md5", "s_sha2"}}}
NOT_RUN = {"polars": {"scalar_extra", "everything", "scd2_merge"}, "duckdb": {"scd2_merge"}}


def source(root: str, engine: str, shape: str, name: str, table: str) -> str:
    """The SQL relation holding one output of one engine, or '' when it is missing."""
    base = os.path.join(root, "out", engine)
    if engine in ("go", "spark", "go1r", "go8r", "go-parquet"):
        d = os.path.join(base, table)
        if os.path.isdir(os.path.join(d, "metadata")):
            return f"iceberg_scan('{d}')"
        files = sorted(glob.glob(os.path.join(base, "_landed", table.split("/", 1)[0], table.split("/", 1)[1], "*.parquet")))
        return f"read_parquet({files!r})" if files else ""
    files = sorted(glob.glob(os.path.join(base, f"{shape}.{name}.parquet")))
    return f"read_parquet({files!r})" if files else ""


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--root", default="/tmp/rivals5m")  # nosec B108 -- benchmark or CI script over its own generated tables
    ap.add_argument("--engine", required=True, help="go, spark, duckdb or polars (the directory under <root>/out)")
    ap.add_argument("--reference", default="go")
    ap.add_argument("--shapes", default="")
    ap.add_argument("--rel", type=float, default=1e-9)
    ap.add_argument("--approx", type=float, default=0.15, help="tolerance of an estimator against the exact count")
    ap.add_argument("--result-tsv", default="")
    args = ap.parse_args()
    import duckdb

    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    con.execute("INSTALL iceberg")
    con.execute("LOAD iceberg")
    want = {s for s in args.shapes.split(",") if s}
    failed = False
    results = []
    for shape, outputs in OUTPUTS.items():
        if want and shape not in want:
            continue
        keys = KEYS[shape]
        if shape in NOT_RUN.get(args.engine, ()):
            continue
        for name, table in outputs:
            ref_src = source(args.root, args.reference, shape, name, table)
            eng_src = source(args.root, args.engine, shape, name, table)
            if not eng_src or not ref_src:
                print(f"{shape:<18} {args.engine:<7} {name}: MISSING output (engine {bool(eng_src)}, reference {bool(ref_src)})")
                continue
            con.execute(f"CREATE OR REPLACE TEMP VIEW g AS SELECT * FROM {eng_src}")  # nosec B608 -- benchmark or CI script over its own generated tables  # nosemgrep: python.lang.security.audit.formatted-sql-query.formatted-sql-query, python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- benchmark or CI script over its own generated tables
            con.execute(f"CREATE OR REPLACE TEMP VIEW d AS SELECT * FROM {ref_src}")  # nosec B608 -- benchmark or CI script over its own generated tables  # nosemgrep: python.lang.security.audit.formatted-sql-query.formatted-sql-query, python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- benchmark or CI script over its own generated tables
            gt = {r[0]: r[1] for r in con.execute("DESCRIBE g").fetchall()}
            dt = {r[0]: r[1] for r in con.execute("DESCRIBE d").fetchall()}
            ng = con.execute("SELECT count(*) FROM g").fetchone()[0]
            nd = con.execute("SELECT count(*) FROM d").fetchone()[0]
            problems, notes = [], []
            skipped = set(EXCLUDED.get(args.engine, {}).get(shape, set()))
            for c in skipped:
                dt.pop(c, None)
            extra_g = sorted(c for c in set(gt) - set(dt) if c.startswith("_dq_"))
            extra_d = sorted(c for c in set(dt) - set(gt) if c.startswith("_dq_"))
            for c in extra_g:
                gt.pop(c)
            for c in extra_d:
                dt.pop(c)
            for c in VOLATILE:
                gt.pop(c, None)
                dt.pop(c, None)
            if extra_g or extra_d:
                notes.append(f"evidence columns not compared: engine {extra_g}, reference {extra_d}")
            if set(gt) != set(dt):
                problems.append(f"columns differ: only engine {sorted(set(gt) - set(dt))}, only reference {sorted(set(dt) - set(gt))}")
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
                        ex = f"d.{mode.split(':')[1]}"
                        e = f"NOT (({a} IS NULL AND {ex} IS NULL) OR abs({a} - {ex}) <= {args.approx} * greatest({ex}, 1))"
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
                    elif gt[c].startswith("TIMESTAMP") or dt[c].startswith("TIMESTAMP"):
                        e = f"epoch_us({a}::TIMESTAMPTZ) IS DISTINCT FROM epoch_us({b}::TIMESTAMPTZ)"
                    else:
                        e = f"{a}::VARCHAR IS DISTINCT FROM {b}::VARCHAR"
                    exprs.append(f"count(*) FILTER (WHERE {e}) AS {c}")
                sel = ", ".join(exprs) if exprs else "0 AS none"
                row = con.execute(f"SELECT count(*) FILTER (WHERE g.{keys[0]} IS NULL) AS only_d, "  # nosec B608 -- benchmark or CI script over its own generated tables
                                  f"count(*) FILTER (WHERE d.{keys[0]} IS NULL) AS only_g, {sel} "
                                  f"FROM g FULL OUTER JOIN d ON {on}").fetchall()[0]
                if row[0] or row[1]:
                    problems.append(f"keys only in reference {row[0]}, only in engine {row[1]}")
                for c, v in zip(cols, row[2:]):
                    if v:
                        bad[c] = v
                if bad:
                    problems.append("mismatched columns " + ", ".join(f"{c}={v}" for c, v in bad.items()))
                    c0 = next(iter(bad))
                    ex = con.execute(f"SELECT {', '.join('g.' + k for k in keys)}, g.{c0}::VARCHAR, d.{c0}::VARCHAR "  # nosec B608 -- benchmark or CI script over its own generated tables
                                     f"FROM g JOIN d ON {on} WHERE g.{c0}::VARCHAR IS DISTINCT FROM d.{c0}::VARCHAR LIMIT 3").fetchall()
                    problems.append(f"e.g. {c0} (key, engine, reference): {ex}")
            if shape == "aggregate_wide" and "approx_cust" in gt and not problems:
                st = con.execute("SELECT avg(abs(g.approx_cust - d.n_cust) / d.n_cust), max(abs(g.approx_cust - d.n_cust) / d.n_cust), "  # nosec B608 -- benchmark or CI script over its own generated tables
                                 f"count(*) FILTER (WHERE abs(g.approx_cust - d.n_cust) > 0.02 * d.n_cust) FROM g JOIN d ON {on}").fetchone()
                notes.append(f"approx_count_distinct vs exact: mean error {st[0]:.4f}, max {st[1]:.4f}, groups over 2%: {st[2]}")
            status = "MATCH" if not problems else "MISMATCH"
            line = f"{shape:<18} {args.engine:<7} {name:<16} {status}  rows {ng} vs {nd}, {len(cols)} columns compared"
            if skipped:
                line += f", excluded {sorted(skipped)}"
            print(line + "".join("\n    note: " + n for n in notes) + "".join("\n    " + p for p in problems))
            results.append((shape, args.engine, name, status, ng, nd, len(cols), "; ".join(notes + problems)))
            failed |= bool(problems)
    if args.result_tsv:
        with open(args.result_tsv, "a") as f:
            for r in results:
                f.write("\t".join(str(x) for x in r) + "\n")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
