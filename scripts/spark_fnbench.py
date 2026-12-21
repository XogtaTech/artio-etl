#!/usr/bin/env python3
"""The PySpark engine's half of the fifth round's measurement
(docs/COMPARISON-20261104.md, scripts/rivals5m_run.sh).

It runs a pipeline document, unchanged, through the PySpark engine's own path:
structural validation, parse, semantic validation, plan, execute, with the
engine's own source readers (Iceberg through a catalog, Cobrix for EBCDIC, JDBC)
and target writers (Iceberg, scd2). Nothing in the document is rewritten except
what a deployment legitimately varies: the catalogs and connections it names.

One process runs one shape: it starts a Spark session (timed, with a first
trivial action so the JVM, the Iceberg extensions and the catalogs are really
up), runs the documents --reps times, and appends one line per run to --tsv:

    shape  engine  phase  rep  rows_out  ms  session_ms  jvm_peak_rss_kb

`ms` is the engine path only: validate, plan, execute, commit. `session_ms` is
the cost of getting to a running session. A shape with several documents (scd2:
the initial load, then the change batch) runs them in order against one target
and times each as its own phase; the target of a scd2 shape is created first by
the governed DDL the PySpark engine requires (targets/README.md), which is not
timed. The first rep is the warm-up the report discards.

    pyspark/.venv/bin/python scripts/spark_fnbench.py --shape scalar_wide \\
        --docs bench/rivals5m/docs/scalar_wide.pipeline.json --lake /tmp/rivals5m/lake \\
        --out /tmp/rivals5m/out/spark --tsv /tmp/rivals5m/spark.tsv
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "pyspark" / "engine" / "src"))

os.environ.setdefault("TZ", "UTC")
if hasattr(time, "tzset"):
    time.tzset()


class RssSampler(threading.Thread):
    """Peak resident set size of the JVM, sampled from outside it."""

    def __init__(self, pid: int) -> None:
        super().__init__(daemon=True)
        self.pid, self.peak, self._stop_event = pid, 0, threading.Event()

    def run(self) -> None:
        while not self._stop_event.is_set():
            try:
                out = subprocess.run(["ps", "-o", "rss=", "-p", str(self.pid)], capture_output=True, text=True).stdout.strip()
                if out:
                    self.peak = max(self.peak, int(out))
            except Exception:  # noqa: BLE001 - a missed sample is not an error
                pass
            self._stop_event.wait(0.25)

    def stop(self) -> int:
        self._stop_event.set()
        return self.peak


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--shape", required=True)
    ap.add_argument("--docs", required=True, help="comma-separated documents, run in order")
    ap.add_argument("--lake", default="", help="warehouse of the input catalog 'lake'")
    ap.add_argument("--out", required=True, help="warehouse of the output catalog 'out' (emptied before each rep)")
    ap.add_argument("--connections", default="", help="connections file: {connections: {name: {url, driver, properties}}}")
    ap.add_argument("--artifacts", default="", help="directory holding the layouts a document names (layouts/x.cpy)")
    ap.add_argument("--tsv", required=True)
    ap.add_argument("--reps", type=int, default=4)
    ap.add_argument("--engine", default="spark")
    ap.add_argument("--master", default="local[12]")
    ap.add_argument("--driver-memory", default="12g")
    ap.add_argument("--shuffle-partitions", default="24")
    ap.add_argument("--jars", default="", help="comma-separated jars (the Iceberg 4.2 runtime first)")
    ap.add_argument("--export", default="", help="after the last rep, write each target table here as Parquet (untimed)")
    ap.add_argument("--params", default="", help="name=value,name=value document parameters")
    args = ap.parse_args()

    jars = args.jars or os.environ.get("ETL_ENGINE_ICEBERG_JAR", "")
    if not jars:
        sys.exit("no Iceberg runtime: pass --jars or set ETL_ENGINE_ICEBERG_JAR")
    os.environ.pop("ETL_ENGINE_ICEBERG_JAR", None)  # the jar list below is the session's, in full

    started = time.monotonic()
    from etl_engine.catalogs import spark_configuration
    from etl_engine.session import build_session

    catalogs = {"out": {"kind": "iceberg-hadoop", "warehouse": args.out, "options": {"cache-enabled": "false"}}}
    if args.lake:
        catalogs["lake"] = {"kind": "iceberg-hadoop", "warehouse": args.lake, "options": {"cache-enabled": "false"}}
    configuration = {
        "spark.driver.memory": args.driver_memory,
        "spark.sql.shuffle.partitions": args.shuffle_partitions,
        "spark.jars": jars,
        "spark.ui.showConsoleProgress": "false",
        "spark.sql.warehouse.dir": str(Path(args.out).parent / "spark-warehouse"),
    }
    spark = build_session(master=args.master, application="rivals5m-" + args.shape,
                          catalogs=spark_configuration(catalogs), configuration=configuration)
    spark.range(1).count()
    session_ms = int((time.monotonic() - started) * 1000)
    pid = int(spark._jvm.ProcessHandle.current().pid())  # noqa: SLF001 - the JVM's own pid
    sampler = RssSampler(pid)
    sampler.start()
    print("session up in %d ms (%s, driver %s, shuffle partitions %s)" % (session_ms, args.master, args.driver_memory, args.shuffle_partitions),
          file=sys.stderr)

    from etl_engine.errors import EtlEngineError
    from etl_engine.interpreter.execute import execute_plan
    from etl_engine.interpreter.plan import build_plan
    from etl_engine.models import parse_pipeline
    from etl_engine.parameters import parse_parameters
    from etl_engine.quality import build_evaluator
    from etl_engine.repository import load_default_registry
    from etl_engine.sources import MappingConnectionResolver, build_source_registry
    from etl_engine.sources.connections import parse_connections
    from etl_engine.targets import build_target_writer
    from etl_engine.targets.append import qualified_name
    from etl_engine.validation.schema import structural_errors
    from etl_engine.validation.semantic import validate_semantics

    connections = {}
    if args.connections:
        connections = parse_connections(json.loads(Path(args.connections).read_text()))
    resolver = MappingConnectionResolver(connections)
    artifacts = {}
    if args.artifacts:
        for path in Path(args.artifacts).rglob("*"):
            if path.is_file():
                artifacts[str(path.relative_to(args.artifacts))] = path.read_bytes()
    supplied = dict(p.split("=", 1) for p in args.params.split(",") if p)
    registry = load_default_registry()
    docs = [Path(p) for p in args.docs.split(",")]
    documents = [json.loads(p.read_text()) for p in docs]

    out = Path(args.out)
    written = {}
    for rep in range(args.reps):
        shutil.rmtree(out, ignore_errors=True)
        out.mkdir(parents=True)
        for path, document in zip(docs, documents):
            document = json.loads(json.dumps(document))
            phase = path.name.replace(".pipeline.json", "")
            for target in document["pipeline"]["targets"]:
                load = target["load"]
                if load["mode"] == "scd2" and rep >= 0:
                    ensure_scd2_target(spark, target, document)
            tick = time.monotonic()  # everything from here is the engine: validation, plan, read, compute, write, commit
            errors = structural_errors(document)
            if errors:
                sys.exit("structural: " + "; ".join("%s %s" % (e.path, e.message) for e in errors[:3]))
            pipeline = parse_pipeline(document)
            parameters = parse_parameters(pipeline.parameters, supplied)
            report = validate_semantics(pipeline, registry=registry, runtime_parameters=supplied)
            if not report.ok:
                sys.exit("semantic: " + "; ".join("%s %s" % (e.code, e.message) for e in report.errors[:3]))
            writer = build_target_writer(spark, create_missing=True, parameters=parameters,
                                         staging_root=str(out.parent / "staging"))
            tick = time.monotonic()
            try:
                execute_plan(
                    build_plan(pipeline, parameters), pipeline,
                    build_source_registry(spark, resolver, parameters), RecordingWriter(writer, written, qualified_name),
                    registry, artifacts=artifacts, parameters=parameters, quality=build_evaluator(spark, "native"),
                    run_id="01924f1e-6d7b-7c3a-9f21-6b1f2c3d4e5f",
                )
            except EtlEngineError as failure:
                first = failure.errors[0] if getattr(failure, "errors", None) else None
                sys.exit("%s: %s" % (first.code, first.message[:600]) if first else str(failure)[:600])
            ms = int((time.monotonic() - tick) * 1000)
            rows = 0
            for table in {t["table"] for t in document["pipeline"]["targets"]}:
                rows += spark.table("`out`.`%s`.`%s`" % tuple(table.split(".", 1))).count()
            with open(args.tsv, "a") as f:
                f.write("%s\t%s\t%s\t%d\t%d\t%d\t%d\t%d\n" % (args.shape, args.engine, phase, rep, rows, ms, session_ms, sampler.peak))
            print("%s %s rep=%d rows_out=%d %d ms" % (args.shape, phase, rep, rows, ms), file=sys.stderr)
    if args.export:
        export = Path(args.export)
        shutil.rmtree(export, ignore_errors=True)
        for table in sorted({t["table"] for d in documents for t in d["pipeline"]["targets"]}):
            spark.table("`out`.`%s`.`%s`" % tuple(table.split(".", 1))).write.parquet(str(export / table))
    with open(args.tsv + ".rss", "a") as f:
        f.write("%s\t%s\t%d\n" % (args.shape, args.engine, sampler.stop()))
    spark.stop()
    return 0


class RecordingWriter:
    """The engine's own writers, noting which table each target landed in."""

    def __init__(self, registry, written, qualified_name) -> None:
        self.registry, self.written, self.qualified_name = registry, written, qualified_name

    def write(self, frame, target, index: int = 0):
        result = self.registry.write(frame, target, index)
        self.written[target.table] = self.qualified_name(target, index)
        return result


def ensure_scd2_target(spark, target, document) -> None:
    """The governed DDL a scd2 target needs before its first batch (targets/README.md); not timed."""
    catalog = target["catalog"]
    namespace, _, table = target["table"].partition(".")
    qualified = "`%s`.`%s`.`%s`" % (catalog, namespace, table)
    if spark.catalog.tableExists(qualified):
        return
    block = next(b for b in document["pipeline"]["blocks"] if b["name"] == target["block"])
    load = target["load"]
    columns = [(c.get("alias") or c["name"], c["type"]) for c in block["columns"] if c.get("keep", True)]
    columns += [(load.get("effectiveTo", "effective_to"), "timestamp"), (load.get("currentFlag", "is_current"), "boolean"),
                (load.get("deletedFlag", "is_deleted"), "boolean")]
    spark.sql("CREATE NAMESPACE IF NOT EXISTS `%s`.`%s`" % (catalog, namespace))
    spark.sql("CREATE TABLE %s (%s) USING iceberg TBLPROPERTIES ('format-version'='2')" % (
        qualified, ", ".join("`%s` %s" % c for c in columns)))


if __name__ == "__main__":
    sys.exit(main())
