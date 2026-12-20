"""Run the generator (explode family) cases through Spark and compare them with
cmd/explodeconform's answers, row for row and in order.

usage: spark_explode_eval.py cases.json ./explodeconform

Every case is a temp view of the case's rows and is asked in the forms Spark
offers for the same block: the SELECT-list generator, `LATERAL VIEW fn(...)`,
and `LATERAL VIEW OUTER` for the _outer functions. The SELECT-list form is
only asked where Spark can say the case in it (no filter on a generated
column, which a WHERE cannot see there). Column names are compared too.
"""
import json
import os
import re
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from conform_canonical import canonical  # noqa: E402

CASES, GO_BIN = sys.argv[1], sys.argv[2]
cases = json.load(open(CASES))
outcomes = {o["name"]: o for o in json.loads(subprocess.check_output([GO_BIN, CASES]))}

from pyspark.sql import SparkSession  # noqa: E402

spark = (SparkSession.builder.master("local[1]").appName("explodeconform")
         .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.ansi.enabled", "true").getOrCreate())
spark.sparkContext.setLogLevel("OFF")

NULL_MARK = "<NULL>"


def split_top(s):
    out, depth, cur = [], 0, ""
    for ch in s:
        if ch in "<(":
            depth += 1
        if ch in ">)":
            depth -= 1
        if ch == "," and depth == 0:
            out.append(cur)
            cur = ""
        else:
            cur += ch
    if cur.strip():
        out.append(cur)
    return [p.strip() for p in out]


def sql_type(t):
    t = t.strip()
    if t.startswith("array<"):
        return "ARRAY<%s>" % sql_type(t[6:-1])
    if t.startswith("map<"):
        k, v = split_top(t[4:-1])
        return "MAP<%s, %s>" % (sql_type(k), sql_type(v))
    if t.startswith("struct<"):
        fs = []
        for p in split_top(t[7:-1]):
            n, ft = p.split(None, 1)
            fs.append("%s: %s" % (n, sql_type(ft)))
        return "STRUCT<%s>" % ", ".join(fs)
    return {"string": "STRING", "bigint": "BIGINT", "double": "DOUBLE", "boolean": "BOOLEAN"}[t]


def lit(v, t):
    t = t.strip()
    st = sql_type(t)
    if v is None:
        return "CAST(NULL AS %s)" % st
    if t.startswith("array<"):
        inner = t[6:-1]
        return "CAST(array(%s) AS %s)" % (", ".join(lit(x, inner) for x in v), st)
    if t.startswith("map<"):
        kt, vt = split_top(t[4:-1])
        args = ", ".join("%s, %s" % (lit(k, kt), lit(x, vt)) for k, x in v["$map"])
        return "CAST(map(%s) AS %s)" % (args, st)
    if t.startswith("struct<"):
        parts = []
        for p in split_top(t[7:-1]):
            n, ft = p.split(None, 1)
            parts.append("'%s', %s" % (n, lit(v.get(n), ft)))
        return "CAST(named_struct(%s) AS %s)" % (", ".join(parts), st)
    if t == "string":
        return "'" + v.replace("\\", "\\\\").replace("'", "\\'") + "'"
    if t == "boolean":
        return "TRUE" if v else "FALSE"
    return "CAST(%s AS %s)" % (repr(v), st)


def error_class(msg):
    m = re.match(r"\[([A-Z0-9_.]+)\]", msg or "") or re.match(r"([A-Z0-9_.]+):", msg or "")
    return m.group(1) if m else None


def classes_match(g, s):
    g, s = error_class(g), error_class(s)
    return bool(g and s and (g == s or g in s.split(".")))


def rows_of(df):
    return [[NULL_MARK if r[i] is None else canonical(r[i]) for i in range(len(df.columns))]
            for r in df.collect()]


def queries(c):
    g = c["generator"]
    fn, col = g["fn"], g["column"]
    names = [x["name"] for x in c["columns"]]
    alias = g.get("as")
    keep = [n for n in names if not (g.get("dropInput") and n == col)]
    where = " WHERE " + " AND ".join("(%s)" % f for f in c.get("filters", [])) if c.get("filters") else ""
    limit = " LIMIT %d" % c["limit"] if c.get("limit") else ""
    gen_filter = any(re.search(r"\b(x|pos|key|value|col|a|b)\b", f) for f in c.get("filters", [])) \
        and (alias or fn.split("_")[0] in ("explode", "posexplode", "inline"))
    qs = {}
    cols = ", ".join(keep)
    as_sel = " AS (%s)" % ", ".join(alias) if alias else ""
    # SELECT-list: WHERE cannot see a generated column there.
    if not (c.get("filters") and gen_filter_names(c)):
        qs["select"] = f"SELECT {cols}, {fn}({col}){as_sel} FROM v{where}{limit}"  # nosec B608 -- benchmark or CI script over its own generated tables
    lv_as = " AS " + ", ".join(alias) if alias else ""
    sel = cols + ", " + (", ".join(alias) if alias else "t.*")
    qs["lateral"] = f"SELECT {sel} FROM v LATERAL VIEW {fn}({col}) t{lv_as}{where}{limit}"  # nosec B608 -- benchmark or CI script over its own generated tables
    if fn.endswith("_outer"):
        base = fn[:-6]
        qs["lateral_outer"] = f"SELECT {sel} FROM v LATERAL VIEW OUTER {base}({col}) t{lv_as}{where}{limit}"  # nosec B608 -- benchmark or CI script over its own generated tables
    return qs


def gen_filter_names(c):
    """True when a filter names a generated column (so the SELECT-list form
    cannot express it)."""
    g = c["generator"]
    typ = next(x["type"] for x in c["columns"] if x["name"] == g["column"])
    if g.get("as"):
        gen = set(g["as"])
    elif g["fn"].startswith("inline"):
        gen = {"x", "y"}
    elif typ.startswith("map"):
        gen = {"key", "value"} | ({"pos"} if g["fn"].startswith("pos") else set())
    else:
        gen = {"col"} | ({"pos"} if g["fn"].startswith("pos") else set())
    return any(re.search(r"\b%s\b" % n, f) for f in c.get("filters", []) for n in gen)


agree = differ = refuse_agree = stream_bad = nform = 0
for c in cases:
    cols = ", ".join("CAST(%s AS %s) AS %s" % (x["name"], sql_type(x["type"]), x["name"]) for x in c["columns"])
    bare = ", ".join(x["name"] for x in c["columns"])
    values = ", ".join("(" + ", ".join(lit(v, x["type"]) for v, x in zip(row, c["columns"])) + ")"
                       for row in c["rows"])
    spark.sql(f"CREATE OR REPLACE TEMP VIEW v AS SELECT {cols} FROM VALUES {values} AS ({bare})")  # nosec B608 -- benchmark or CI script over its own generated tables
    go = outcomes[c["name"]]
    if go.get("streamDiffers"):
        stream_bad += 1
        print(f"  STREAM {c['name']}: {go['streamDiffers']}")
    try:
        qs = queries(c)
    except Exception as e:  # noqa: BLE001
        print("  HARNESS", c["name"], e)
        differ += 1
        continue
    for form, q in qs.items():
        nform += 1
        try:
            df = spark.sql(q)
            sp = {"columns": df.columns, "rows": rows_of(df)}
            sp_err = None
        except Exception as e:  # noqa: BLE001
            sp, sp_err = None, str(e).split("\n")[0][:200]
        go_err = go.get("error")
        tag = f"{c['name']} [{form}]"
        if c.get("expect") == "error":
            if sp_err and go_err and classes_match(go_err, sp_err):
                refuse_agree += 1
            else:
                differ += 1
                print(f"  DIFFER {tag}: go={go_err!r} spark={sp_err!r}")
            continue
        if sp_err or go_err:
            differ += 1
            print(f"  DIFFER {tag}: go={go_err!r} spark={sp_err!r}\n    {q}")
            continue
        # Spark's select-list form with no alias names the column by default
        # the same way; names are compared in full.
        if sp["columns"] == go["columns"] and sp["rows"] == go["rows"]:
            agree += 1
        else:
            differ += 1
            print(f"  DIFFER {tag}\n    {q}\n    go    cols={go['columns']} rows={go['rows'][:6]}\n"
                  f"    spark cols={sp['columns']} rows={sp['rows'][:6]}")
print(f"\ncases={len(cases)} spark-queries={nform} agree={agree} both-reject-same-class={refuse_agree} "
      f"differ={differ} stream-differs={stream_bad}")
spark.stop()
