"""Evaluate the same transform cases in Spark and print comparable results.

The Go side renders the SQL for each case, so both engines are driven by one
case list and cannot drift apart in what they are being asked. This script only
runs the expressions and normalises the answers the same way.
"""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from conform_canonical import canonical_null, normalise_type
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




results = []
for o in outcomes:
    row = {"fn": o["fn"], "expr": o["expr"]}
    try:
        # typeof() alongside the value: a value-only comparison passes a whole
        # class of divergence, where both engines answer 123.5 and only one of
        # them still calls it a decimal.
        got = spark.sql(
            "select (" + o["expr"] + ") as r, typeof(" + o["expr"] + ") as t"
        ).collect()[0]
        value, is_null = canonical_null(got["r"])
        row["type"] = normalise_type(got["t"])
        row["value"], row["isNull"] = value, is_null
    except Exception as exc:  # noqa: BLE001 - the message is the result here
        msg = str(exc).split("\n")[0][:120]
        row["error"] = msg
    results.append(row)

print(json.dumps(results, indent=1))
spark.stop()
