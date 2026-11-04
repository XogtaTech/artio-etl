"""Turns the fifth round's raw run files into the results table and the
markdown tables of docs/COMPARISON-20261104.md.

Reads <results>/{go,spark,duckdb,polars}.tsv (one line per run:
shape engine phase rep rows_out ms [session_ms rss_kb]), rss.tsv (shape engine
bytes, from /usr/bin/time -l, for Spark the JVM's sampled peak) and match.tsv
(the correctness gate's lines). The first rep of every group is the warm-up and
is discarded; the median of the rest is reported, with the warm-up kept as
cold_ms (Spark, DuckDB and Polars: plus the session start, which is what a
one-shot job pays).

    .bench-venv/bin/python scripts/rivals5m_report.py --results /tmp/rivals5m/results \\
        --out docs/rivals-5m-20261104.tsv --markdown /tmp/rivals5m/tables.md
"""

from __future__ import annotations

import argparse
import os
import statistics
from collections import defaultdict

ENGINES = ["go", "spark", "duckdb", "polars"]
ORDER = ["scalar_wide", "scalar_extra", "filter_heavy", "window_wide", "aggregate_wide", "explode_agg", "join_window_agg",
         "everything", "quality_gate", "ebcdic_ingest", "postgres_ingest", "postgres_join_agg", "scd2_initial", "scd2_merge"]


def read(path):
    if not os.path.exists(path):
        return []
    return [line.rstrip("\n").split("\t") for line in open(path) if line.strip()]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--results", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--markdown", default="")
    args = ap.parse_args()
    R = args.results

    rss = {}
    for shape, eng, b in read(os.path.join(R, "rss.tsv")):
        rss[(shape, eng)] = int(b) / 1e6
    match = {}
    for f in read(os.path.join(R, "match.tsv")):
        shape, eng, name, status = f[0], f[1], f[2], f[3]
        key = (shape, eng)
        # a shape with two outputs matches only if both do
        match[key] = "MISMATCH" if (status != "MATCH" or match.get(key) == "MISMATCH") else "MATCH"

    runs = defaultdict(list)  # (shape, engine label, phase) -> [(rep, rows, ms, session_ms)]
    for eng in ENGINES:
        for f in read(os.path.join(R, eng + ".tsv")):
            shape, label, phase, rep, rows, ms = f[0], f[1], f[2], int(f[3]), int(f[4]), float(f[5])
            session = float(f[6]) if len(f) > 6 else 0.0
            runs[(shape, label, phase)].append((rep, rows, ms, session))

    rows = []
    for (shape, label, phase), rs in runs.items():
        rs.sort()
        warm = rs[0]
        timed = [r for r in rs if r[0] > 0] or rs
        ms = statistics.median(r[2] for r in timed)
        session = rs[0][3]
        eng = label.split("-")[0].replace("go4w", "go").replace("mfconv1", "mfconv").replace("mfconv12", "mfconv")
        eng = "go" if label.startswith("go4w") or label.startswith("mfconv") else label
        if label.startswith("xengine"):
            eng = "go"  # the engine stage's output is gated under the engine name "go"
        row_shape = phase if shape == "scd2_merge" else shape
        peak = rss.get((shape, label), 0.0)
        verdict = match.get((shape, label), match.get((shape, eng), ""))
        if label.startswith("mfconv") or phase == "extract":
            verdict = ""  # a decode step: the gate is on the final output, not on its intermediate Parquet
        if label.startswith("go4w") and not verdict:
            verdict = "reference"
        rows.append({
            "shape": row_shape, "engine": label, "phase": phase, "rows_out": timed[-1][1], "median_ms": ms,
            "min_ms": min(r[2] for r in timed), "max_ms": max(r[2] for r in timed),
            "timed": ";".join(f"{r[2]:.0f}" for r in timed), "cold_ms": warm[2], "session_ms": session,
            "oneshot_ms": warm[2] + session, "peak_rss_mb": peak, "match": verdict,
        })
    # The Artio EBCDIC pipeline: snook-extract (stage one, labels x1/x12 for the default and 12-way decode,
    # phase "extract") then the engine (stage two, labels xengine1/xengine12). The hand-off today is Parquet
    # files, so the stages run one after the other and the total is their sum ("sequential today"); the
    # designed hand-off is a stream, whose wall time would be bounded by the slower stage, which is not measured.
    byk = {(r["shape"], r["engine"]): r for r in rows}
    for n in ("1", "12"):
        ex, en = byk.get(("ebcdic_ingest", "xextract" + n)) or byk.get(("ebcdic_ingest", "x" + n)), byk.get(("ebcdic_ingest", "xengine" + n))
        if ex is None or en is None:
            continue
        rows.append({
            "shape": "ebcdic_ingest", "engine": "go-extract+engine-" + n, "phase": "sequential_sum", "rows_out": en["rows_out"],
            "median_ms": ex["median_ms"] + en["median_ms"], "min_ms": ex["min_ms"] + en["min_ms"], "max_ms": ex["max_ms"] + en["max_ms"],
            "timed": f"extract {ex['median_ms']:.0f} + engine {en['median_ms']:.0f}", "cold_ms": ex["cold_ms"] + en["cold_ms"],
            "session_ms": 0.0, "oneshot_ms": ex["cold_ms"] + en["cold_ms"], "peak_rss_mb": max(ex["peak_rss_mb"], en["peak_rss_mb"]),
            "match": match.get(("ebcdic_ingest", "go"), ""),
        })
    rows.sort(key=lambda r: (ORDER.index(r["shape"]) if r["shape"] in ORDER else 99, r["engine"]))
    with open(args.out, "w") as f:
        f.write("shape\tengine\tphase\trows_out\tmedian_ms\tmin_ms\tmax_ms\ttimed_runs_ms\tcold_first_run_ms\tsession_ms\toneshot_ms\tpeak_rss_mb\tmatches_go\n")
        for r in rows:
            f.write(f"{r['shape']}\t{r['engine']}\t{r['phase']}\t{r['rows_out']}\t{r['median_ms']:.0f}\t{r['min_ms']:.0f}\t{r['max_ms']:.0f}\t"
                    f"{r['timed']}\t{r['cold_ms']:.0f}\t{r['session_ms']:.0f}\t{r['oneshot_ms']:.0f}\t{r['peak_rss_mb']:.0f}\t{r['match']}\n")
    print(open(args.out).read())

    if args.markdown:
        by = {(r["shape"], r["engine"]): r for r in rows}

        def cell(shape, engine, fastest):
            r = by.get((shape, engine))
            if r is None:
                return "n/a"
            if r["match"] == "MISMATCH":
                return f"{r['median_ms']:,.0f} (does not match)"
            ratio = r["median_ms"] / fastest if fastest else 0
            text = f"{r['median_ms']:,.0f} ({ratio:.1f}x)"
            return f"**{text}**" if abs(ratio - 1) < 1e-9 else text

        def ebcdic_go_cell(spark_ms):
            """Go's cell for ebcdic_ingest: the two measured stage times side by side, their sum as 'sequential today'."""
            parts = []
            for n, name in (("12", "12-way decode"), ("1", "default decode")):
                t = by.get(("ebcdic_ingest", "go-extract+engine-" + n))
                ex = by.get(("ebcdic_ingest", "x" + n))
                en = by.get(("ebcdic_ingest", "xengine" + n))
                if t is None or ex is None or en is None:
                    continue
                ratio = f", {t['median_ms'] / spark_ms:.1f}x Spark" if spark_ms else ""
                parts.append(f"extract {ex['median_ms']:,.0f} ms + engine {en['median_ms']:,.0f} ms = {t['median_ms']:,.0f} sequential today "
                             f"({name}{ratio}; two-stage by design)")
            return "<br>".join(parts) if parts else "n/a"

        head = ["| shape | Go | Spark (local[12]) | DuckDB | Polars |", "|---|---:|---:|---:|---:|"]
        for shape in ORDER:
            engs = {"go": "go4w-r8" if (shape, "go4w-r8") in by else "go4w", "spark": "spark", "duckdb": "duckdb", "polars": "polars"}
            comparable = [by[(shape, e)]["median_ms"] for e in engs.values() if (shape, e) in by and by[(shape, e)]["match"] != "MISMATCH"]
            if not comparable:
                continue
            fastest = min(comparable)
            cells = [cell(shape, e, fastest) for e in engs.values()]
            if shape == "ebcdic_ingest":
                cells[0] = ebcdic_go_cell(by[(shape, "spark")]["median_ms"] if (shape, "spark") in by else 0)
            head.append(f"| {shape} | " + " | ".join(cells) + " |")
        with open(args.markdown, "w") as f:
            f.write("\n".join(head) + "\n")
        print("\n".join(head))


if __name__ == "__main__":
    main()
