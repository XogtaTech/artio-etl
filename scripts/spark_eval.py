"""Evaluate the same transform cases in Spark and print comparable results.

The Go side renders the SQL for each case, so both engines are driven by one
case list and cannot drift apart in what they are being asked. This script only
runs the expressions and normalises the answers the same way.
"""
import json
import math
import subprocess
import sys

CASES = sys.argv[1]
GO_BIN = sys.argv[2] if len(sys.argv) > 2 else "./conformance"

# Ask the Go binary for the rendered expressions, so there is exactly one place
# that decides what SQL a case means.
outcomes = json.loads(subprocess.check_output([GO_BIN, CASES]))

from pyspark.sql import SparkSession  # noqa: E402

spark = (
    SparkSession.builder.master("local[1]")
    .appName("conformance")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")


def canonical(v):
    """Normalise a Spark value the way the Go side normalises its own."""
    if v is None:
        return "", True
    if isinstance(v, bool):
        return ("true" if v else "false"), False
    if isinstance(v, (int,)):
        return "%.9g" % float(v), False
    if isinstance(v, float):
        if math.isnan(v):
            return "NaN", False
        if math.isinf(v):
            return ("Infinity" if v > 0 else "-Infinity"), False
        return "%.9g" % v, False
    # Decimal, bytes, and anything else render as text.
    if isinstance(v, (bytes, bytearray)):
        return v.decode("utf-8", "replace"), False
    try:
        f = float(v)
        return "%.9g" % f, False
    except (TypeError, ValueError):
        return str(v), False


results = []
for o in outcomes:
    row = {"fn": o["fn"], "expr": o["expr"]}
    try:
        v = spark.sql("select " + o["expr"] + " as r").collect()[0]["r"]
        value, is_null = canonical(v)
        row["value"], row["isNull"] = value, is_null
    except Exception as exc:  # noqa: BLE001 - the message is the result here
        msg = str(exc).split("\n")[0][:120]
        row["error"] = msg
    results.append(row)

print(json.dumps(results, indent=1))
spark.stop()
