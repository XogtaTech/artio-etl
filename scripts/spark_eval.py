"""Evaluate the same transform cases in Spark and print comparable results.

The Go side renders the SQL for each case, so both engines are driven by one
case list and cannot drift apart in what they are being asked. This script only
runs the expressions and normalises the answers the same way.
"""
import json
import os
import re
import sys
import time

# The Spark session is pinned to UTC below, but pyspark converts a timestamp
# result to a Python datetime in the *process* zone. Left alone, a timestamp
# answer is shifted by the host's offset and the golden depends on whose laptop
# produced it. Pinned before anything reads a timestamp.
os.environ["TZ"] = "UTC"
time.tzset()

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
        # The first non-empty line: a parse error opens with a blank one, and
        # an empty message is a result that says nothing about what happened.
        lines = [ln for ln in str(exc).split("\n") if ln.strip()]
        msg = (lines[0] if lines else type(exc).__name__)[:120]
        # Py4J names the JVM object in the text ("calling o5249.collectToPython");
        # the id changes on every run, so pinning it would make each refresh noisy.
        msg = re.sub(r"\bo\d+\.", "o<id>.", msg)
        row["error"] = msg
    results.append(row)

print(json.dumps(results, indent=1))
spark.stop()
