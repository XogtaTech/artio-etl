"""Run the same aggregate queries through Spark and print comparable rows.

The Go side builds each case's dataset in memory and evaluates through
aggregate.Apply; this script materialises the identical rows as a temporary
view, runs the equivalent GROUP BY query, and normalises the answers the way
the scalar harness does. Comparison against the Go output is inline at the
end, so no separate diff script is needed.
"""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from conform_canonical import canonical
import math
import re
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




def sql_type(t):
    if t.startswith("decimal"):
        return t.upper()
    return {"string": "STRING", "bigint": "BIGINT",
            "double": "DOUBLE", "boolean": "BOOLEAN"}[t]


NULL_MARK = "<NULL>"  # the same mark cmd/aggconform prints for a null cell


def sql_literal(a):
    """Render one declared argument as a Spark SQL fragment. A {"column": c}
    argument names a column; everything else is a literal."""
    if isinstance(a, dict):
        return a["column"]
    if a is None:
        return "NULL"
    if isinstance(a, bool):
        return "TRUE" if a else "FALSE"
    if isinstance(a, str):
        return "'" + a.replace("\\", "\\\\").replace("'", "\\'") + "'"
    return repr(a)


def render_agg(agg):
    """The aggregate as Spark SQL: fn([DISTINCT] column[, args...]) with an
    optional WITHIN GROUP, the two-column forms naming their second column."""
    args = "".join(", " + sql_literal(a) for a in agg.get("args", []))
    distinct = "DISTINCT " if agg.get("distinct") else ""
    call = f"{spark_fn(agg['fn'])}({distinct}{agg['column']}{args})"
    if agg.get("withinGroup"):
        call += f" WITHIN GROUP (ORDER BY {', '.join(agg['withinGroup'])})"
    return call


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
            elif col["type"].startswith("decimal"):
                # Written as text in the case so no digit passes through a
                # double on the way in.
                lits.append(f"CAST('{raw}' AS {sql_type(col['type'])})")
            elif isinstance(raw, str):  # "NaN" in a double column
                lits.append(f"CAST('{raw}' AS DOUBLE)")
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
    spark.sql(f"CREATE OR REPLACE TEMP VIEW {view} AS SELECT {casts} "  # nosec B608 -- benchmark or CI script over its own generated tables
              f"FROM VALUES {', '.join(values)} AS ({bare})")

    keys = ", ".join(c["groupBy"])
    exprs = []
    for agg in c["aggs"]:
        call = render_agg(agg)
        exprs.append(f"{call} AS {agg['alias']}" if agg.get("alias") else call)
    order = ", ".join(c["groupBy"])
    where = f" WHERE {c['notNull']} IS NOT NULL" if c.get("notNull") else ""
    q = (f"SELECT {keys}, {', '.join(exprs)} FROM {view}{where} "  # nosec B608 -- benchmark or CI script over its own generated tables
         f"GROUP BY {keys} ORDER BY {order}")

    n_out = len(c["groupBy"]) + len(c["aggs"])
    rows = []
    try:
        for r in spark.sql(q).collect():
            rows.append([NULL_MARK if r[i] is None else canonical(r[i])
                         for i in range(n_out)])
    except Exception as exc:  # noqa: BLE001 — the message is the result
        rows = None
        results.append({"name": c["name"], "error": str(exc).split("\n")[0][:160],
                        "sql": q})
        continue
    if rows is not None:
        results.append({"name": c["name"], "rows": rows})

print(json.dumps(results, indent=1))
spark.stop()

def as_sets(rows, cols):
    """Re-render the named columns as sorted elements, so an unordered
    aggregate is compared on its members rather than on either engine's
    bucket order. A list is split on its commas; a string, which is what an
    unordered listagg returns, is compared on its sorted characters (the test
    values are single characters, so the delimiter sorts with them)."""
    if not rows or not cols:
        return rows
    out = []
    for row in rows:
        row = list(row)
        for c in cols:
            if c < len(row) and isinstance(row[c], str) and row[c] != NULL_MARK:
                if row[c].startswith("["):
                    inner = row[c][1:-1]
                    parts = sorted(inner.split(",")) if inner else []
                    row[c] = "[" + ",".join(parts) + "]"
                else:
                    row[c] = "".join(sorted(row[c]))
        out.append(row)
    return out


def error_class(msg):
    """The error class of a Spark message ([CLASS.SUB] ...) or of this
    engine's (CLASS: ...)."""
    m = re.match(r"\[([A-Z0-9_.]+)\]", msg or "") or re.match(r"([A-Z0-9_.]+):", msg or "")
    return m.group(1) if m else None


def classes_match(go_msg, spark_msg):
    g, s = error_class(go_msg), error_class(spark_msg)
    if not g or not s:
        return False
    return g == s or g in s.split(".")


# ---- inline comparison -----------------------------------------------------
print("\n== comparison (Go vs Spark) ==", file=sys.stderr)
agree = differ = errors = 0
refused = class_notes = 0
for r in results:
    g = outcomes.get(r["name"], {})
    case = next((c for c in cases if c["name"] == r["name"]), None) or {}
    go_err, sp_err = g.get("error"), r.get("error")
    expect, go_refuses = case.get("expect"), case.get("goRefuses")
    if expect == "error":
        # Spark rejects it, so this engine must too.
        if go_err and sp_err:
            agree += 1
            same = classes_match(go_err, sp_err)
            class_notes += 0 if same else 1
            print(f"  AGREE  {r['name']}  (both reject; go={error_class(go_err)} "
                  f"spark={error_class(sp_err)}{'' if same else ' CLASS-DIFFERS'})", file=sys.stderr)
        else:
            differ += 1
            print(f"  DIFFER {r['name']}: Spark rejects, go={go_err!r} spark={sp_err!r}", file=sys.stderr)
        continue
    if go_refuses:
        # Spark accepts, this engine refuses by choice, with this typed error.
        if sp_err:
            differ += 1
            print(f"  DIFFER {r['name']}: expected Spark to accept, got {sp_err}", file=sys.stderr)
        elif go_err and error_class(go_err) == go_refuses:
            refused += 1
            print(f"  REFUSE {r['name']}  (Spark accepts; go refuses {go_refuses})", file=sys.stderr)
        else:
            differ += 1
            print(f"  DIFFER {r['name']}: go should refuse {go_refuses}, got {go_err!r} / {g.get('rows')}", file=sys.stderr)
        continue
    if sp_err or go_err:
        errors += 1
        print(f"  ERROR  {r['name']}: go={go_err} spark={sp_err}", file=sys.stderr)
        continue
    gr, sr = g.get("rows"), r.get("rows")
    # collect_set's element order is unspecified on both sides. Spark collects
    # into an OpenHashSet and hands back bucket order — [500,3,71,12] comes back
    # as [3,500,71,12], which is neither sorted nor insertion order and moves
    # with partitioning and version. This engine returns first-seen order
    # instead, because a rerun that produces a different file is a rerun no diff
    # can be read against. Neither promises an order, so the column is compared
    # as the set it is. The same goes for any aggregate a case marks
    # "unordered", which is every DISTINCT collector.
    unordered = [i + len(case["groupBy"]) for i, a in enumerate(case["aggs"])
                 if a["fn"] == "collect_set" or a.get("unordered")] if case else []
    gr, sr = as_sets(gr, unordered), as_sets(sr, unordered)
    if sorted(gr or []) == sorted(sr or []):
        agree += 1
        print(f"  AGREE  {r['name']}", file=sys.stderr)
    else:
        differ += 1
        print(f"  DIFFER {r['name']}\n    go    ={gr}\n    spark ={sr}", file=sys.stderr)
print(f"\naggregates: agree={agree} differ={differ} errors={errors} "
      f"go-refuses-where-spark-accepts={refused} error-class-differences={class_notes}",
      file=sys.stderr)
