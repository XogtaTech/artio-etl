#!/usr/bin/env python3
"""Read the tables internal/maintain's TestWriteReaderFixture wrote, through
DuckDB's iceberg extension and through Spark with the Iceberg runtime, before
and after compaction, and compare each with what the engine's own reader returned.

    ARTIO_MAINTAIN_FIXTURE_DIR=/tmp/fx go test ./internal/maintain -run TestWriteReaderFixture -v
    source <spark env>   # JAVA_HOME, PYTHONPATH for pyspark
    .bench-venv/bin/python scripts/maintain_readers.py /tmp/fx/fixture.json \
        --iceberg-jar /path/iceberg-spark-runtime-4.1_2.13-1.12.0.jar

Prints one line per (table, reader, snapshot): OK, MISMATCH with the first
differences, or ERROR with the reader's message. Exit status 1 when a reader
fails to read a COMPACTED snapshot (which holds plain data files, so every
reader must read it); a reader that cannot apply the equality deletes of the
uncompacted snapshot is reported, and is the finding, not a failure.
"""
import argparse, json, os, sys, time, datetime

os.environ.setdefault("TZ", "UTC")
try:
    time.tzset()
except AttributeError:
    pass


def norm(v):
    if v is None:
        return "NULL"
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, datetime.datetime):
        if v.tzinfo is not None:
            v = v.astimezone(datetime.timezone.utc).replace(tzinfo=None)
        return v.strftime("%Y-%m-%dT%H:%M:%S.%f")
    return str(v)


def rows_of(raw):
    out = [[norm(x) for x in r] for r in raw]
    out.sort(key=lambda r: "\x00".join(r))
    return out


def compare(got, want):
    if got == want:
        return "OK", ""
    gs, ws = {tuple(r) for r in got}, {tuple(r) for r in want}
    extra, missing = sorted(gs - ws), sorted(ws - gs)
    return "MISMATCH", f"{len(got)} rows vs {len(want)} expected; {len(extra)} unexpected e.g. {extra[:2]}; {len(missing)} missing e.g. {missing[:2]}"


def summarize(got_count, got_sum, t):
    if got_count == t["count"] and got_sum == t["sumScore"]:
        return "OK", ""
    return "MISMATCH", f"count {got_count} vs {t['count']}, sum(score) {got_sum} vs {t['sumScore']}"


def run_duckdb(fx):
    import duckdb
    res = []
    con = duckdb.connect()
    con.execute("INSTALL iceberg; LOAD iceberg;")
    con.execute("SET TimeZone='UTC'")
    ver = duckdb.__version__
    ext = con.execute("select extension_version from duckdb_extensions() where extension_name='iceberg'").fetchone()[0]
    for t in fx:
        cols = ", ".join(f'"{c}"' for c in t["columns"])
        for which, snap in (("pre", t["preSnapshot"]), ("post", t["postSnapshot"])):
            q = f"FROM iceberg_scan('{os.path.dirname(os.path.dirname(t['metadata']))}', snapshot_from_id={snap}, allow_moved_paths=true)"
            start = time.time()
            try:
                if "pre" in t and t.get("pre") is None and which and t["name"] == "perf":
                    pass
                if t["name"] == "perf":
                    c, s = con.execute(f"SELECT count(*), sum(score) {q}").fetchone()  # nosemgrep: python.lang.security.audit.formatted-sql-query.formatted-sql-query, python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- benchmark or CI script over its own generated tables
                    status, detail = summarize(c, int(s or 0), t)
                else:
                    raw = con.execute(f"SELECT {cols} {q}").fetchall()  # nosemgrep: python.lang.security.audit.formatted-sql-query.formatted-sql-query, python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- benchmark or CI script over its own generated tables
                    status, detail = compare(rows_of(raw), t["pre" if which == "pre" else "post"] if which == "pre" else t["post"])
                    # the expected rows are identical before and after compaction
            except Exception as e:
                status, detail = "ERROR", str(e).splitlines()[0][:300]
            res.append(dict(reader=f"duckdb {ver} iceberg ext {ext}", table=t["name"], snapshot=which,
                            status=status, detail=detail, ms=int((time.time() - start) * 1000)))
    return res


def run_spark(fx, jar):
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.master("local[4]").appName("maintain-readers")
             .config("spark.jars", jar).config("spark.sql.session.timeZone", "UTC")
             .config("spark.ui.enabled", "false").config("spark.driver.memory", "4g").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    res = []
    ver = spark.version
    for t in fx:
        loc = os.path.dirname(os.path.dirname(t["metadata"]))
        cols = ", ".join(f"`{c}`" for c in t["columns"])
        for which, snap in (("pre", t["preSnapshot"]), ("post", t["postSnapshot"])):
            start = time.time()
            try:
                df = spark.read.format("iceberg").option("versionAsOf", str(snap)).load(loc)
                if t["name"] == "perf":
                    r = df.selectExpr("count(*) c", "sum(score) s").collect()[0]
                    status, detail = summarize(r["c"], int(r["s"] or 0), t)
                else:
                    raw = [tuple(r) for r in df.selectExpr(*[f"`{c}`" for c in t["columns"]]).collect()]
                    status, detail = compare(rows_of(raw), t[which])
            except Exception as e:
                msg = [l for l in str(e).splitlines() if "Exception" in l or "Error" in l or "Caused" in l]
                status, detail = "ERROR", " | ".join(m.strip() for m in msg[:3])[:400] or str(e)[:300]
            res.append(dict(reader=f"spark {ver} + iceberg-spark-runtime", table=t["name"], snapshot=which,
                            status=status, detail=detail, ms=int((time.time() - start) * 1000)))
    spark.stop()
    return res


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("fixture")
    ap.add_argument("--iceberg-jar")
    ap.add_argument("--engines", default="duckdb,spark")
    a = ap.parse_args()
    fx = json.load(open(a.fixture))
    results = []
    if "duckdb" in a.engines:
        results += run_duckdb(fx)
    if "spark" in a.engines and a.iceberg_jar:
        results += run_spark(fx, a.iceberg_jar)
    bad = False
    for r in results:
        print(f"{r['reader']:55s} {r['table']:11s} {r['snapshot']:5s} {r['status']:9s} {r['ms']:6d}ms  {r['detail']}")
        if r["snapshot"] == "post" and r["status"] != "OK":
            bad = True
    for t in fx:
        print(f"engine {t['name']:11s} files {t['dataFilesBefore']}d/{t['deleteFilesBefore']}del -> {t['dataFilesAfter']}d/{t['deleteFilesAfter']}del  read {t['engineReadPreMs']}ms -> {t['engineReadPostMs']}ms  compact {t['compactMs']}ms")
    json.dump(results, open(a.fixture.replace(".json", ".readers.json"), "w"), indent=1)
    sys.exit(1 if bad else 0)


main()
