"""Generate the window-function oracle: run window queries through Spark over
seeded random datasets and write rows plus Spark's answers to
internal/transforms/testdata/window_spark_oracle.json, which
TestWindowMatchesSparkOracle replays against the Go engine.

    source <env that provides JAVA_HOME / pyspark>
    .bench-venv/bin/python scripts/spark_window_eval.py

Spark's sort is not stable, so a tie in the order column would make row_number,
lag, first_value and the like depend on its internal order. The datasets are
therefore queried in three shapes:
  R  order by o alone, ties and nulls present: rank, dense_rank, percent_rank,
     cume_dist and every aggregate, which do not depend on the order of peers;
  N  order by (o, id): no peers, so row_number, ntile, lag, lead, first, last
     and nth_value (with and without IGNORE NULLS) are fully determined;
  C  order by o alone, over a value column constant within each peer group
     (vc), which pins first/last/nth_value's peer-frame behaviour under ties.
No NULLS clause is written: Spark's own default (ASC nulls first, DESC nulls
last) is what the engine must reproduce, so the default is what is verified.
"""
import json
import os
import random

from pyspark.sql import SparkSession

OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..",
                   "internal", "transforms", "testdata", "window_spark_oracle.json")

spark = (SparkSession.builder.master("local[1]").appName("winoracle")
         .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

# (rows, partitions, order cardinality, null odds (0 = none), seed)
DATASETS = [
    (40, 4, 5, 6, 1), (60, 1, 8, 0, 2), (30, 30, 3, 5, 3), (80, 10, 3, 4, 4),
    (50, 7, 50, 8, 5), (25, 5, 2, 3, 6), (120, 12, 6, 7, 7), (15, 15, 4, 0, 8),
    (70, 3, 4, 2, 9), (90, 45, 6, 5, 10), (10, 2, 3, 4, 11), (200, 8, 10, 9, 12),
]


def make(n, parts, ocard, nullodds, seed):
    r = random.Random(seed)
    rows = []
    for i in range(n):
        def maybe(v):
            return None if nullodds and r.randrange(nullodds) == 0 else v
        o = maybe(r.randrange(ocard))
        g = r.randrange(parts) if r.randrange(15) else None  # an occasional null partition
        rows.append({
            "id": i, "g": g, "o": o,
            "v": maybe(r.randrange(-20, 100)),
            "f": maybe(r.randrange(-40, 400) / 4.0),
            "t": maybe("s%02d" % r.randrange(30)),
        })
    # vc depends on o alone, so it is constant within any peer group, so peer-frame navigation is determined.
    for row in rows:
        row["vc"] = None if row["o"] is None else (row["o"] * 7 + 3) % 11
    return rows


def spec(part, order):
    s = "PARTITION BY g " if part else ""
    if order:
        s += "ORDER BY " + ", ".join(order)
    return "(" + s + ")"


cases = []  # (name, fn, owner, args, part, order(list of [col, desc]), sql)


def add(fn, owner, args, part, order, sql_call):
    ordsql = [f"{c} {'DESC' if d else 'ASC'}" for c, d in order]
    cases.append({
        "fn": fn, "owner": owner, "args": args, "part": ["g"] if part else [], "order": order,
        "sql": f"{sql_call} OVER {spec(part, ordsql)}",
    })


for part in (True, False):
    for desc in (False, True):
        R = [["o", desc]]
        for fn in ("rank", "dense_rank", "percent_rank", "cume_dist"):
            add(fn, "v", [], part, R, f"{fn}()")
        for fn in ("sum", "avg", "count", "min", "max"):
            for col in ("v", "f"):
                add(fn, col, [], part, R, f"{fn}({col})")
        add("min", "t", [], part, R, "min(t)")
        add("max", "t", [], part, R, "max(t)")
        add("count", "t", [], part, R, "count(t)")
        N = [["o", desc], ["id", False]]
        add("row_number", "v", [], part, N, "row_number()")
        add("ntile", "v", [3], part, N, "ntile(3)")
        add("lag", "v", [], part, N, "lag(v)")
        add("lag", "t", [2], part, N, "lag(t, 2)")
        add("lead", "v", [2, -1], part, N, "lead(v, 2, -1)")
        for col in ("v", "t"):
            add("first_value", col, [], part, N, f"first_value({col})")
            add("last_value", col, [], part, N, f"last_value({col})")
            add("nth_value", col, [2], part, N, f"nth_value({col}, 2)")
            add("first_value", col, [True], part, N, f"first_value({col}) IGNORE NULLS")
            add("last_value", col, [True], part, N, f"last_value({col}) IGNORE NULLS")
            add("nth_value", col, [2, True], part, N, f"nth_value({col}, 2) IGNORE NULLS")
        add("sum", "v", [], part, N, "sum(v)")
        add("max", "f", [], part, N, "max(f)")
        add("first_value", "vc", [], part, R, "first_value(vc)")
        add("last_value", "vc", [], part, R, "last_value(vc)")
        add("nth_value", "vc", [2], part, R, "nth_value(vc, 2)")
        add("nth_value", "vc", [3], part, R, "nth_value(vc, 3)")
# aggregates with no ORDER BY: the whole partition
for fn in ("sum", "avg", "count", "min", "max"):
    for col in ("v", "f"):
        add(fn, col, [], True, [], f"{fn}({col})")
        add(fn, col, [], False, [], f"{fn}({col})")

out = []
for ds, (n, parts, ocard, nullodds, seed) in enumerate(DATASETS):
    rows = make(n, parts, ocard, nullodds, seed)
    df = spark.createDataFrame(
        [(x["id"], x["g"], x["o"], x["v"], x["f"], x["t"], x["vc"]) for x in rows],
        "id long, g long, o long, v long, f double, t string, vc long")
    df.createOrReplaceTempView("t")
    exprs = ", ".join(f"{c['sql']} AS c{i}" for i, c in enumerate(cases))
    res = {row["id"]: row for row in spark.sql(f"SELECT id, {exprs} FROM t").collect()}  # nosec B608 -- benchmark or CI script over its own generated tables
    exp = []
    for i, c in enumerate(cases):
        exp.append([res[x["id"]][f"c{i}"] for x in rows])
    out.append({"rows": rows, "expected": exp})
os.makedirs(os.path.dirname(OUT), exist_ok=True)
json.dump({"spark": spark.version, "cases": [{k: v for k, v in c.items() if k != "sql"} | {"sql": c["sql"]} for c in cases],
           "datasets": out}, open(OUT, "w"))
print("wrote", len(DATASETS), "datasets x", len(cases), "cases; spark", spark.version)
