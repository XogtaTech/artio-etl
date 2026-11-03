"""Turns the fourth round's raw run files into the results table: the median of
the runs after the first (the warm-up), rows in and out, rows per second, and
peak RSS, one line per shape and engine.

    .bench-venv/bin/python scripts/fnbench_report.py --dir /tmp/gaps-fn --out docs/rivals-functions-20261103.tsv
"""

from __future__ import annotations

import argparse
import os
import statistics

ENGINES = [("go4w", "fn-go-4w.tsv", "go4w"), ("go1w", "fn-go-1w.tsv", "go1w"),
           ("duckdb", "fn-duckdb.tsv", "duckdb"), ("polars", "fn-polars.tsv", "polars")]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--match", default="", help="file of 'shape engine MATCH|MISMATCH' lines from fnbench_compare")
    args = ap.parse_args()

    rss: dict[tuple[str, str], int] = {}
    p = os.path.join(args.dir, "fn-rss.tsv")
    if os.path.exists(p):
        for line in open(p):
            shape, eng, kb = line.rstrip("\n").split("\t")
            if kb:
                rss[(shape, eng)] = int(kb)
    match: dict[tuple[str, str], str] = {}
    if args.match and os.path.exists(args.match):
        for line in open(args.match):
            parts = line.split()
            if len(parts) >= 3 and parts[2] in ("MATCH", "MISMATCH"):
                match[(parts[0], parts[1])] = parts[2]

    rows = []
    for eng, fname, key in ENGINES:
        path = os.path.join(args.dir, fname)
        if not os.path.exists(path):
            continue
        runs: dict[str, list[tuple[int, int, int, int]]] = {}
        for line in open(path):
            f = line.rstrip("\n").split("\t")
            if f[0] == "shape":
                continue
            runs.setdefault(f[0], []).append((int(f[1]), int(f[2]), int(f[3]), int(f[4])))
        for shape, rs in runs.items():
            rs.sort()
            timed = [r for r in rs if r[0] > 0] or rs
            ms = statistics.median(r[3] for r in timed)
            n_in, n_out = timed[-1][1], timed[-1][2]
            rows.append((shape, eng, n_in, n_out, ms, n_in / (ms / 1000),
                         rss.get((shape, key), 0) / 1e6, ";".join(str(r[3]) for r in timed),
                         match.get((shape, eng), "")))
    order = ["scalar_wide", "scalar_extra", "filter_heavy", "window_wide", "aggregate_wide", "explode_agg", "join_window_agg", "everything"]
    rows.sort(key=lambda r: (order.index(r[0]) if r[0] in order else 99, [e[0] for e in ENGINES].index(r[1])))
    with open(args.out, "w") as f:
        f.write("shape\tengine\trows_in\trows_out\tmedian_ms\trows_per_s\tpeak_rss_mb\ttimed_runs_ms\tmatches_duckdb\n")
        for r in rows:
            f.write(f"{r[0]}\t{r[1]}\t{r[2]}\t{r[3]}\t{r[4]:.0f}\t{r[5]:.0f}\t{r[6]:.0f}\t{r[7]}\t{r[8] or ('reference' if r[1] == 'duckdb' else '')}\n")
    print(open(args.out).read())


if __name__ == "__main__":
    main()
