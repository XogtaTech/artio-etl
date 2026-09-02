"""Run the same aggregate queries through Spark and print comparable rows.

The Go side builds each case's dataset in memory and evaluates through
aggregate.Apply; this script materialises the identical rows as a temporary
view, runs the equivalent GROUP BY query, and normalises the answers the way
the scalar harness does. Comparison against the Go output is inline at the
end, so no separate diff script is needed.
"""
import json
import math
import subprocess
import sys

CASES = sys.argv[1]
GO_BIN = sys.argv[2] if len(sys.argv) > 2 else "./aggconform"

cases = json.load(open(CASES))
outcomes = {o["name"]: o for o in json.loads(
    subprocess.check_output([GO_BIN, CASES]))}

from pyspark.sql import SparkSession  # noqa: E402

spark = (
    SparkSession.builder.master("local[1]")
    .appName("aggconform")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")


def canonical(v):
    if v is None:
        return ""
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, int):
        return "%.9g" % float(v)
    if isinstance(v, float):
        if math.isnan(v):
            return "NaN"
        if math.isinf(v):
            return "Infinity" if v > 0 else "-Infinity"
        return "%.9g" % v
    if isinstance(v, list):
        return "[" + ",".join(canonical(x) for x in v) + "]"
    return str(v)


def sql_type(t):
    return {"string": "STRING", "bigint": "BIGINT",
            "double": "DOUBLE", "boolean": "BOOLEAN"}[t]


def spark_fn(fn):
    """This engine's aggregate names map onto Spark's own."""
    return {
        "variance": "var_samp",
        "stddev": "stddev_samp",
        "approx_count_distinct": "approx_count_distinct",
    }.get(fn, fn)


results = []
for c in cases:
    cols = ", ".join(f"{col['name']} {sql_type(col['type'])}" for col in c["columns"])
    values = []
    for row in c["rows"]:
        lits = []
        for raw, col in zip(row, c["columns"]):
            if raw is None:
                lits.append("NULL")
            elif col["type"] == "string":
                esc = raw.replace("'", "\\'")
                lits.append(f"'{esc}'")
            elif col["type"] == "boolean":
                lits.append("TRUE" if raw else "FALSE")
            else:
                cast = "BIGINT" if col["type"] == "bigint" else "DOUBLE"
                lits.append(f"CAST({raw} AS {cast})")
        values.append("(" + ", ".join(lits) + ")")

    view = f"v_{c['name']}"
    # Spark's VALUES clause takes bare column names; the declared types are
    # applied by casting in the view's SELECT.
    bare = ", ".join(col["name"] for col in c["columns"])
    casts = ", ".join(
        f"CAST({col['name']} AS {sql_type(col['type'])}) AS {col['name']}"
        for col in c["columns"])
    spark.sql(f"CREATE OR REPLACE TEMP VIEW {view} AS SELECT {casts} "
              f"FROM VALUES {', '.join(values)} AS ({bare})")

    keys = ", ".join(c["groupBy"])
    exprs = []
    for agg in c["aggs"]:
        args = "".join(", " + repr(a) for a in agg.get("args", []))
        call = f"{spark_fn(agg['fn'])}({agg['column']}{args})"
        exprs.append(f"{call} AS {agg['alias']}" if agg.get("alias") else call)
    order = ", ".join(c["groupBy"])
    q = (f"SELECT {keys}, {', '.join(exprs)} FROM {view} "
         f"GROUP BY {keys} ORDER BY {order}")

    n_out = len(c["groupBy"]) + len(c["aggs"])
    rows = []
    try:
        for r in spark.sql(q).collect():
            rows.append([canonical(r[i]) for i in range(n_out)])
    except Exception as exc:  # noqa: BLE001 — the message is the result
        rows = None
        results.append({"name": c["name"], "error": str(exc).split("\n")[0][:120]})
        continue
    if rows is not None:
        results.append({"name": c["name"], "rows": rows})

print(json.dumps(results, indent=1))
spark.stop()

def as_sets(rows, cols):
    """Re-render the named columns as sorted elements, so an unordered
    aggregate is compared on its members rather than on either engine's
    bucket order."""
    if not rows or not cols:
        return rows
    out = []
    for row in rows:
        row = list(row)
        for c in cols:
            if c < len(row) and isinstance(row[c], str) and row[c].startswith("["):
                inner = row[c][1:-1]
                parts = sorted(inner.split(",")) if inner else []
                row[c] = "[" + ",".join(parts) + "]"
        out.append(row)
    return out


# ---- inline comparison -----------------------------------------------------
print("\n== comparison (Go vs Spark) ==", file=sys.stderr)
agree = differ = errors = 0
for r in results:
    g = outcomes.get(r["name"], {})
    if "error" in r or g.get("error"):
        errors += 1
        print(f"  ERROR  {r['name']}: go={g.get('error')} spark={r.get('error')}", file=sys.stderr)
        continue
    gr, sr = g.get("rows"), r.get("rows")
    # collect_set's element order is unspecified on both sides. Spark collects
    # into an OpenHashSet and hands back bucket order — [500,3,71,12] comes back
    # as [3,500,71,12], which is neither sorted nor insertion order and moves
    # with partitioning and version. This engine returns first-seen order
    # instead, because a rerun that produces a different file is a rerun no diff
    # can be read against. Neither promises an order, so the column is compared
    # as the set it is.
    case = next((c for c in cases if c["name"] == r["name"]), None)
    unordered = [i + len(case["groupBy"]) for i, a in enumerate(case["aggs"])
                 if a["fn"] == "collect_set"] if case else []
    gr, sr = as_sets(gr, unordered), as_sets(sr, unordered)
    if sorted(gr or []) == sorted(sr or []):
        agree += 1
        print(f"  AGREE  {r['name']}", file=sys.stderr)
    else:
        differ += 1
        print(f"  DIFFER {r['name']}\n    go    ={gr}\n    spark ={sr}", file=sys.stderr)
print(f"\naggregates: agree={agree} differ={differ} errors={errors}", file=sys.stderr)
