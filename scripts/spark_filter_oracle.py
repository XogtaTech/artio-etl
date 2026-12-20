"""Run filter expressions through Spark SQL over the SQL-inventory frame.

The Spark twin of the DuckDB oracle in internal/predicate/sql_inventory_test.go.
Same interchange: a JSON request on stdin, a JSON object on stdout.

  stdin : {"csv": "/path/inv.csv" | "parquet": "/path/inv.parquet",
           "items": [{"key": "<expr as written>", "expr": "<text to run>"}, ...],
           "id_col": "rid",            # optional, default rid
           "schema": "rid BIGINT, ..." # optional DDL, default the inventory's}
  stdout: {"<key>": {"ids": [sorted kept ids]} | {"err": "<message>"}, ...}

Every expression is sent, including ones the engine refuses, so the report
shows what Spark does with them. Spark runs local[1] with a UTC session time
zone, like scripts/spark_eval.py. Needs a JVM and pyspark (see
scripts/refresh_conformance.sh for how the interpreter is located).

ANSI mode is left at Spark's default (on in 4.x), the conformance reference:
1/0, overflow and invalid casts raise, and each raise is recorded as that
expression's error string, never a crash of the batch. Spark 4.2 needs JDK 17
or 21 (not 26): JAVA_HOME=/opt/homebrew/opt/openjdk@17, with the venv python and
PYTHONPATH=<spark>/libexec/python:<spark>/libexec/python/lib/py4j-*-src.zip.
"""
import json
import sys

DEFAULT_SCHEMA = (
    "rid BIGINT, i BIGINT, a BIGINT, c BIGINT, f DOUBLE, d DECIMAL(18,2), "
    "d2 DECIMAL(18,2), amount DECIMAL(18,2), s STRING, s2 STRING, s2x STRING, "
    "s3 STRING, b BOOLEAN, b2 BOOLEAN, dt DATE, t TIMESTAMP, s4 STRING"
)


def first_line(e):
    msg = str(e).strip()
    return " ".join(msg.split("\n")[0].split())[:400] or type(e).__name__


def main():
    req = json.load(sys.stdin)
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.master("local[1]")
        .appName("filter-oracle")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    schema = req.get("schema") or DEFAULT_SCHEMA
    if req.get("parquet"):
        df = spark.read.schema(schema).parquet(req["parquet"])
    else:
        df = (
            spark.read.schema(schema)
            .option("header", "true")
            .option("nullValue", "")
            .option("mode", "FAILFAST")
            # s4 carries newlines, carriage returns and backslashes in quoted
            # fields (RFC 4180), which the default reader would split or unescape
            .option("multiLine", "true")
            .option("escape", '"')
            .csv(req["csv"])
        )
    df.createOrReplaceTempView("t")
    id_col = req.get("id_col", "rid")

    out = {}
    for it in req["items"]:
        try:
            rows = spark.sql(f"SELECT {id_col} FROM t WHERE {it['expr']}").collect()  # nosec B608 -- benchmark or CI script over its own generated tables
            out[it["key"]] = {"ids": sorted(int(r[0]) for r in rows)}
        except Exception as e:  # AnalysisException, ParseException, ArithmeticException...
            out[it["key"]] = {"err": first_line(e)}
    sys.stdout.write(json.dumps(out) + "\n")
    spark.stop()


if __name__ == "__main__":
    main()
