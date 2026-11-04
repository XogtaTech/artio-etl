#!/usr/bin/env python3
"""One document, two engines, the same rows.

The repository holds one pipeline schema and two engines that execute it: the Go
engine (`snook-etl`, the verified subset) and the PySpark engine (`pyspark/`,
the reference for what Spark means). This runs a document through both over the
same small generated lake and compares the output tables row for row after
sorting, canonicalised the way scripts/conform_canonical.py canonicalises a
cross-engine answer: exact types render exactly, floats to 9 significant digits
and then compared within 1e-9.

    pyspark/.venv/bin/python scripts/engine_diff.py                 # everything
    pyspark/.venv/bin/python scripts/engine_diff.py --shapes copy,window
    pyspark/.venv/bin/python scripts/engine_diff.py --rows 100000 --keep

What is run
-----------
* The five daily shapes (internal/runner/gaps_test.go) and the eight
  function-heavy shapes (gaps_functions_test.go), as documents, over the lakes
  those tests generate. A Go test (TestDumpDiffCorpus) writes the documents and
  the lakes, so the generators are the benchmarks' own and not a second copy.
* The shared examples (examples/*.pipeline.json) that both engines can run once
  their sources are real tables: a JDBC source or an EBCDIC file is replaced by
  an Iceberg table of the declared columns (cmd/difflake writes it), filled from
  the example's fixture rows and topped up with seeded synthetic rows. An scd2,
  cdc or Delta target is replaced by an overwrite: this checks the blocks, joins
  and aggregates of the document, not the merge, which the two engines do into
  different stores.

How each side runs
------------------
snook-etl runs the document as written: Iceberg sources from a hadoop catalog,
targets written as Iceberg tables into a second hadoop catalog (`out`). The
PySpark engine runs the same document in-process (parse, structural and semantic
validation, plan, execute) with two substitutions, both because no Iceberg
runtime exists for Spark 4.2 on this machine: an `iceberg` source is read from
its table's Parquet data files (every table is written by one append, so the
data directory is the table), and a target is captured to Parquet instead of
being written through a catalog. Everything between the source and the target is
the engine under test.

The result is a table per document: rows, match or not, and for a divergence the
exact columns and values. scripts/engine_diff_known.json lists the divergences
that have been looked at and why; the run fails when one appears that is not
listed, and when a listed one has gone (so a fix is noticed and the entry
removed), like docs/CONFORMANCE.md's pinned answers.
"""

from __future__ import annotations

import argparse
import datetime
import json
import math
import os
import random
import re
import shutil
import subprocess
import sys
import time
from decimal import Decimal
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT / "pyspark" / "engine" / "src"))

os.environ.setdefault("TZ", "UTC")
if hasattr(time, "tzset"):
    time.tzset()

from conform_canonical import canonical, normalise_type  # noqa: E402

FLOAT_TOLERANCE = 1e-9
KNOWN_PATH = ROOT / "scripts" / "engine_diff_known.json"


# ---------------------------------------------------------------------------
# corpus
# ---------------------------------------------------------------------------


def run(cmd: Sequence[str], **kwargs) -> subprocess.CompletedProcess:
    return subprocess.run(list(cmd), cwd=ROOT, text=True, capture_output=True, **kwargs)


def build_go(work: Path, binary: Optional[str]) -> Tuple[str, str]:
    if binary:
        return binary, str(work / "difflake")
    work.mkdir(parents=True, exist_ok=True)
    snook = work / "snook-etl"
    lake = work / "difflake"
    for out, pkg in ((snook, "./cmd/snook-etl"), (lake, "./cmd/difflake")):
        result = run(["go", "build", "-o", str(out), pkg])
        if result.returncode != 0:
            sys.exit("go build %s failed:\n%s" % (pkg, result.stderr))
    return str(snook), str(lake)


def ensure_corpus(work: Path, rows: int, regenerate: bool) -> Dict[str, Any]:
    corpus = work / "corpus"
    index = corpus / "corpus.json"
    if regenerate or not index.exists() or json.loads(index.read_text()).get("rows") != rows:
        env = dict(os.environ, SNOOK_DIFF_DIR=str(corpus), SNOOK_DIFF_ROWS=str(rows))
        result = subprocess.run(
            ["go", "test", "./internal/runner/", "-run", "TestDumpDiffCorpus", "-count=1"],
            cwd=ROOT, env=env, text=True, capture_output=True,
        )
        if result.returncode != 0:
            sys.exit("could not write the corpus:\n%s%s" % (result.stdout, result.stderr))
    return json.loads(index.read_text())


# ---------------------------------------------------------------------------
# examples: tables for the sources neither engine can reach
# ---------------------------------------------------------------------------

VOCAB = {
    "status": ["settled", "pending", "void"],
    "acct_status": ["A", "A", "C"],
    "acct_type": ["CHK", "SAV", "LOAN"],
    "region": ["north", "south", "east", "west"],
    "email": ["Ada@Example.COM", "bob@EXAMPLE.org", "Cy.D@mail.example.com", None],
}


def java_pattern_to_strftime(pattern: str) -> Optional[str]:
    """Just enough of Java's date pattern to write a string the example parses."""
    out = pattern.replace("'T'", "T")
    for java, c in (("yyyy", "%Y"), ("MM", "%m"), ("dd", "%d"), ("HH", "%H"), ("mm", "%M"), ("ss", "%S")):
        out = out.replace(java, c)
    return None if re.search(r"[A-Za-z]", out.replace("%Y", "").replace("%m", "").replace("%d", "")
                             .replace("%H", "").replace("%M", "").replace("%S", "").replace("T", "")) else out


def parseable_string(column: Dict[str, Any], rnd: random.Random):
    """A string the column's own to_date / to_timestamp can parse, if it has one."""
    transform = column.get("transform") or {}
    if transform.get("fn") not in ("to_date", "to_timestamp", "unix_timestamp"):
        return None
    args = transform.get("args") or []
    pattern = args[0]["value"] if args and args[0].get("kind") == "literal" else "yyyy-MM-dd"
    layout = java_pattern_to_strftime(pattern)
    if layout is None:
        return None
    moment = datetime.datetime(2026, 1, 1) + datetime.timedelta(seconds=rnd.randint(0, 220 * 86400))
    return moment.strftime(layout)


def synth_value(name: str, type_: str, rnd: random.Random):
    t = type_.lower().strip()
    key = name.lower()
    is_key = key == "id" or key.endswith("_id") or key.endswith("_key") or key.endswith("_cd")
    if rnd.random() < 0.03 and not is_key:
        return None
    if t in ("bigint", "long", "int", "integer"):
        return rnd.randint(1, 40) if is_key else rnd.randint(-1000, 1000)
    if t == "double":
        return round(rnd.uniform(-1000, 1000), 4)
    if t == "boolean":
        return rnd.random() < 0.5
    if t == "date":
        return (datetime.date(2026, 1, 1) + datetime.timedelta(days=rnd.randint(0, 220))).isoformat()
    if t == "timestamp":
        base = datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc)
        return (base + datetime.timedelta(seconds=rnd.randint(0, 220 * 86400))).isoformat().replace("+00:00", "Z")
    m = re.match(r"decimal\((\d+)\s*,\s*(\d+)\)", t)
    if m:
        precision, scale = int(m.group(1)), int(m.group(2))
        digits = min(precision, 9)
        return str(Decimal(rnd.randint(0, 10 ** digits - 1)).scaleb(-scale).quantize(Decimal(1).scaleb(-scale)))
    if key in VOCAB:
        return rnd.choice(VOCAB[key])
    return "%s%d" % (key[:4], rnd.randint(1, 12)) if not is_key else "K%d" % rnd.randint(1, 40)


def fixture_rows(example: str, block: str, columns: List[Dict[str, str]]) -> List[List[Any]]:
    path = ROOT / "examples" / "fixtures" / example / (block + ".rows.json")
    if not path.exists():
        return []
    return [[row.get(c["name"]) for c in columns] for row in json.loads(path.read_text())]


def example_parameters(document: Dict[str, Any]) -> Dict[str, str]:
    defaults = {"timestamp": "2026-01-01T00:00:00Z", "date": "2026-08-01", "string": "x", "bigint": "1",
                "int": "1", "boolean": "true", "decimal": "1.0"}
    return {p["name"]: defaults.get(p["type"], "x") for p in document["pipeline"].get("parameters", [])}


def prepare_example(path: Path, work: Path, difflake: str, extra_rows: int) -> Optional[Dict[str, Any]]:
    """An example as a document both engines can run, with the lake it reads."""
    document = json.loads(path.read_text())
    name = path.name[: -len(".pipeline.json")]
    root = work / "examples" / name
    shutil.rmtree(root, ignore_errors=True)
    (root / "lake").mkdir(parents=True)
    rnd = random.Random("examples/" + name)
    tables = []
    notes = []
    for block in document["pipeline"]["blocks"]:
        source = block["source"]
        declared = [{"name": c["name"], "type": c["type"]} for c in block.get("columns", [])]
        shapes = {c["name"]: c for c in block.get("columns", [])}
        if not declared:
            return None
        table = "ex." + block["name"]
        rows = fixture_rows(name, block["name"], declared)
        rows += [
            [parseable_string(shapes[c["name"]], rnd) or synth_value(c["name"], c["type"], rnd) for c in declared]
            for _ in range(extra_rows)
        ]
        tables.append({"name": table, "columns": declared, "rows": rows})
        if source["kind"] != "iceberg" or source.get("table") != table:
            notes.append("%s: %s source -> table %s" % (block["name"], source["kind"], table))
        block["source"] = {"kind": "iceberg", "catalog": "lake", "table": table}
    for target in document["pipeline"]["targets"]:
        if target["load"]["mode"] != "overwrite" or target["format"] != "iceberg":
            notes.append("%s: %s/%s target -> overwrite" % (target["block"], target["format"], target["load"]["mode"]))
        target["format"], target["catalog"] = "iceberg", "out"
        target["load"] = {"mode": "overwrite", "strategy": "table"}
    document["version"] = max(document["version"], "1.4")
    spec = root / "spec.json"
    spec.write_text(json.dumps({"warehouse": str(root / "lake"), "tables": tables}))
    built = run([difflake, "-spec", str(spec)])
    if built.returncode != 0:
        return {"name": name, "error": "difflake: " + built.stderr.strip()[:400]}
    doc_path = root / (name + ".pipeline.json")
    doc_path.write_text(json.dumps(document, indent=2) + "\n")
    return {
        "name": name, "group": "examples", "document": str(doc_path), "lake": str(root / "lake"),
        "params": example_parameters(document), "rows": extra_rows, "notes": notes,
    }


# ---------------------------------------------------------------------------
# running a document on each engine
# ---------------------------------------------------------------------------


def complete_document(document: Dict[str, Any], dead_letter: bool) -> Dict[str, Any]:
    """The target envelope the shared schema requires, which snook-etl documents omit.

    A dead-letter table takes its envelope only for the PySpark side: snook-etl
    lands a quarantine as files beside the run (with a declared format it would
    land a file with that extension, not a table), so the Go copy of the
    document leaves it as written.
    """
    for target in document["pipeline"]["targets"]:
        target.setdefault("format", "iceberg")
        target.setdefault("catalog", "out")
        if target["load"]["mode"] == "overwrite":
            target["load"].setdefault("strategy", "table")
    for block in document["pipeline"]["blocks"]:
        dead = (block.get("quality") or {}).get("deadLetter")
        if dead and dead_letter:
            dead.setdefault("format", "iceberg")
            dead.setdefault("catalog", "out")
    return document


def run_go(snook: str, entry: Dict[str, Any], document: Dict[str, Any], work: Path) -> Dict[str, Any]:
    shape_dir = work / "go" / entry["name"]
    shutil.rmtree(shape_dir, ignore_errors=True)
    shape_dir.mkdir(parents=True)
    out_lake = shape_dir / "out-lake"
    out_lake.mkdir()
    catalogs = {
        "lake": {"kind": "hadoop", "warehouse": entry["lake"], "access": "readwrite"},
        "out": {"kind": "hadoop", "warehouse": str(out_lake), "access": "readwrite"},
    }
    (shape_dir / "catalogs.json").write_text(json.dumps(catalogs))
    (shape_dir / "connections.json").write_text('{"connections": {}}')
    doc_path = shape_dir / "document.json"
    doc_path.write_text(json.dumps(document))
    command = [snook, "run", "--file", str(doc_path), "--connections-file", str(shape_dir / "connections.json"),
               "--catalogs-file", str(shape_dir / "catalogs.json"), "--warehouse", str(shape_dir / "landed"),
               "--format", "parquet"]
    for name, value in (entry.get("params") or {}).items():
        command += ["--param", "%s=%s" % (name, value)]
    started = time.time()
    result = run(command)
    took = time.time() - started
    try:
        body = json.loads(result.stdout)
    except json.JSONDecodeError:
        return {"ok": False, "error": (result.stderr or result.stdout).strip()[:600], "seconds": took}
    if body.get("status") != "succeeded":
        failure = body.get("error") or body.get("failure") or {}
        return {"ok": False, "error": "%s: %s" % (failure.get("code"), str(failure.get("message"))[:500]),
                "seconds": took}
    tables, counts = {}, {}
    for target in (body.get("targets") or []) + (body.get("deadLetter") or []):
        tables[target["table"]] = locate_table(out_lake, shape_dir / "landed", target)
        counts[target["table"]] = target.get("rowCount")
    return {"ok": True, "tables": tables, "counts": counts, "seconds": took, "result": body}


def locate_table(out_lake: Path, landed: Path, target: Dict[str, Any]) -> Optional[str]:
    namespace, _, name = target["table"].partition(".")
    for candidate in (out_lake / namespace / name / "data", landed / namespace / name):
        if candidate.is_dir() and any(candidate.glob("*.parquet")):
            return str(candidate)
    for f in target.get("files") or []:
        return str(Path(f).parent)
    return None


class CaptureWriter:
    """Stands in for the Iceberg writer: each target frame goes to Parquet."""

    def __init__(self, base: Path) -> None:
        self.base = base
        self.written: Dict[str, str] = {}

    def write(self, frame, target):
        from etl_engine.interpreter.execute import WriteResult

        namespace, _, name = target.table.partition(".")
        destination = self.base / namespace / name
        frame.write.mode("overwrite").parquet(str(destination))
        self.written[target.table] = str(destination)
        return WriteResult()


def run_pyspark(spark, entry: Dict[str, Any], document: Dict[str, Any], work: Path) -> Dict[str, Any]:
    from etl_engine.errors import EtlEngineError
    from etl_engine.interpreter.execute import execute_plan
    from etl_engine.interpreter.plan import build_plan
    from etl_engine.models import parse_pipeline
    from etl_engine.parameters import parse_parameters
    from etl_engine.quality import build_evaluator
    from etl_engine.repository import load_default_registry
    from etl_engine.sources import MappingConnectionResolver, build_source_registry
    from etl_engine.sources.connections import Connection
    from etl_engine.validation.schema import structural_errors
    from etl_engine.validation.semantic import validate_semantics

    document = json.loads(json.dumps(document))
    lake = Path(entry["lake"])
    for block in document["pipeline"]["blocks"]:
        source = block["source"]
        if source["kind"] == "iceberg":
            namespace, _, table = source["table"].partition(".")
            block["source"] = {"kind": "file", "connection": "lake", "format": "parquet",
                               "path": "%s/%s/data" % (namespace, table)}
    errors = structural_errors(document)
    if errors:
        return {"ok": False, "error": "structural: " + "; ".join("%s %s" % (e.path, e.message) for e in errors[:3])}
    pipeline = parse_pipeline(document)
    registry = load_default_registry()
    supplied = dict(entry.get("params") or {})
    parameters = parse_parameters(pipeline.parameters, supplied)
    report = validate_semantics(pipeline, registry=registry, runtime_parameters=supplied)
    if not report.ok:
        return {"ok": False, "error": "semantic: " + "; ".join("%s %s" % (e.code, e.message) for e in report.errors[:3])}
    base = work / "pyspark" / entry["name"]
    shutil.rmtree(base, ignore_errors=True)
    writer = CaptureWriter(base)
    connections = MappingConnectionResolver({"lake": Connection("lake", "file://" + str(lake))})
    started = time.time()
    try:
        execute_plan(
            build_plan(pipeline, parameters), pipeline,
            build_source_registry(spark, connections, parameters), writer, registry,
            parameters=parameters, quality=build_evaluator(spark, "native"),
            run_id="01924f1e-6d7b-7c3a-9f21-6b1f2c3d4e5f",
        )
    except EtlEngineError as failure:
        first = failure.errors[0] if getattr(failure, "errors", None) else None
        return {"ok": False, "seconds": time.time() - started,
                "error": "%s: %s" % (first.code, first.message[:500]) if first else str(failure)[:500]}
    except Exception as failure:  # noqa: BLE001 - reported as the engine's failure
        return {"ok": False, "seconds": time.time() - started,
                "error": "%s: %s" % (type(failure).__name__, str(failure).splitlines()[0][:500])}
    return {"ok": True, "tables": writer.written, "seconds": time.time() - started}


# ---------------------------------------------------------------------------
# comparison
# ---------------------------------------------------------------------------


def is_float_type(dtype: str) -> bool:
    return dtype in ("double", "float")


def load_table(spark, path: str):
    frame = spark.read.parquet(path)
    return frame


INTEGERS = ("tinyint", "smallint", "int", "integer", "bigint", "long")


def integer_width_only(a: str, b: str) -> bool:
    return a in INTEGERS and b in INTEGERS


def float_like(text: str) -> Optional[float]:
    try:
        return float(text)
    except ValueError:
        return None


def cells_equal(a: str, b: str) -> bool:
    if a == b:
        return True
    fa, fb = float_like(a), float_like(b)
    if fa is None or fb is None:
        return False
    if math.isnan(fa) and math.isnan(fb):
        return True
    return abs(fa - fb) <= FLOAT_TOLERANCE * max(1.0, abs(fa), abs(fb))


#: Written by the engine at run time and so different between any two runs.
VOLATILE_COLUMNS = ("_dq_run_id", "_dq_rejected_at")


def apply_mode(value: Any, mode: str) -> Any:
    """Normalise a cell whose order or exactness the aggregate itself leaves open."""
    if value is None:
        return None
    if mode == "unordered":  # collect_set, collect_list: Spark promises no order
        return sorted(value, key=canonical)
    if mode.startswith("unordered-split:"):  # listagg: no order either
        delimiter = mode.split(":", 1)[1]
        return delimiter.join(sorted(str(value).split(delimiter)))
    return value


def modes_equal(a: str, b: str, mode: str) -> bool:
    if mode.startswith("approx:"):  # approx_count_distinct: a sketch, not a count
        tolerance = float(mode.split(":", 1)[1])
        fa, fb = float_like(a), float_like(b)
        return fa is not None and fb is not None and abs(fa - fb) <= tolerance * max(1.0, abs(fa), abs(fb))
    return cells_equal(a, b)


def raw_equal(a: Any, b: Any, ca: str, cb: str) -> bool:
    """Floats compare within 1e-9 on the values themselves, not on their 9-digit text."""
    if isinstance(a, float) and isinstance(b, float):
        if math.isnan(a) and math.isnan(b):
            return True
        return abs(a - b) <= FLOAT_TOLERANCE * max(1.0, abs(a), abs(b))
    return cells_equal(ca, cb)


def compare_tables(
    spark, go_path: str, spark_path: str, limit: int = 5, volatile: Sequence[str] = (),
    modes: Optional[Dict[str, str]] = None,
) -> Dict[str, Any]:
    modes = modes or {}
    left, right = load_table(spark, go_path), load_table(spark, spark_path)
    lcols, rcols = list(left.columns), list(right.columns)
    out: Dict[str, Any] = {"go_rows": None, "pyspark_rows": None, "match": False, "divergences": []}
    if set(lcols) != set(rcols):
        only_go, only_spark = sorted(set(lcols) - set(rcols)), sorted(set(rcols) - set(lcols))
        out["divergences"].append("columns differ: only in snook-etl %s; only in pyspark %s" % (only_go, only_spark))
    # A volatile column must be present on both sides; its values are not compared.
    cols = [c for c in lcols if c in set(rcols) and c not in volatile]
    if lcols != rcols and not out["divergences"]:
        out["divergences"].append("column order differs: snook-etl %s; pyspark %s" % (lcols, rcols))
    ltypes, rtypes = dict(left.dtypes), dict(right.dtypes)
    out["notes"] = []
    for c in cols:
        if normalise_type(ltypes[c]) != normalise_type(rtypes[c]):
            if integer_width_only(ltypes[c], rtypes[c]):
                # Go has one integer width where Spark has four (docs/CONFORMANCE.md,
                # "integer-width"): the same exact integers under another name.
                out["notes"].append("integer width of %s: snook-etl %s, pyspark %s" % (c, ltypes[c], rtypes[c]))
            else:
                out["divergences"].append("type of %s: snook-etl %s, pyspark %s" % (c, ltypes[c], rtypes[c]))
    def fetch(frame):
        rows = []
        for row in frame.select(*cols).collect():
            rows.append(tuple(apply_mode(v, modes[c]) if c in modes else v for c, v in zip(cols, row)))
        return rows

    lrows = fetch(left) if cols else []
    rrows = fetch(right) if cols else []
    out["go_rows"], out["pyspark_rows"] = len(lrows), len(rrows)
    if len(lrows) != len(rrows):
        out["divergences"].append("row count: snook-etl %d, pyspark %d" % (len(lrows), len(rrows)))

    def canon(rows):
        return [tuple(canonical(v) for v in row) for row in rows]

    ordering = [i for i, c in enumerate(cols) if c not in modes]

    def sort_key(row):
        # Floats are rounded for the sort only, so two engines that differ in the
        # last digit still put the row in the same place. A column with a mode
        # (unordered, approximate) is left out of the key: it is the one thing
        # the two engines are not expected to agree on exactly.
        return tuple(
            ("%.6g" % float(row[i])) if (float_like(row[i]) is not None and "." in row[i]) else row[i]
            for i in ordering
        )

    lc, rc = canon(lrows), canon(rrows)
    lorder = sorted(range(len(lc)), key=lambda i: sort_key(lc[i]))
    rorder = sorted(range(len(rc)), key=lambda i: sort_key(rc[i]))
    if len(lc) == len(rc):
        bad = 0
        per_column: Dict[str, int] = {}
        examples: List[str] = []
        for index, (li, ri) in enumerate(zip(lorder, rorder)):
            a, b = lc[li], rc[ri]
            if a == b:
                continue
            differing = [
                i for i in range(len(cols))
                if not (
                    modes_equal(a[i], b[i], modes[cols[i]]) if cols[i] in modes
                    else raw_equal(lrows[li][i], rrows[ri][i], a[i], b[i])
                )
            ]
            if not differing:
                continue
            bad += 1
            for i in differing:
                per_column[cols[i]] = per_column.get(cols[i], 0) + 1
            if len(examples) < limit:
                examples.append("sorted row %d: " % index + "; ".join(
                    "%s snook-etl=%r pyspark=%r" % (cols[i], a[i][:80], b[i][:80]) for i in differing[:4]))
        if bad:
            out["divergences"].append("%d of %d rows differ, by column %s" % (bad, len(lc), dict(sorted(per_column.items()))))
            out["divergences"].extend(examples)
    out["match"] = not out["divergences"]
    return out


# ---------------------------------------------------------------------------
# the run
# ---------------------------------------------------------------------------


def make_spark(work: Path):
    from etl_engine.spark_env import configure_environment

    configure_environment()
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.master("local[4]").appName("engine-diff")
        .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC").config("spark.driver.memory", "4g")
        .config("spark.sql.warehouse.dir", str(work / "spark-warehouse")).getOrCreate()
    )


def diff_one(
    spark, snook: str, entry: Dict[str, Any], work: Path, column_modes: Dict[str, Dict[str, str]]
) -> Dict[str, Any]:
    base = json.loads(Path(entry["document"]).read_text())
    result: Dict[str, Any] = {"name": entry["name"], "group": entry["group"], "notes": entry.get("notes", [])}
    go = run_go(snook, entry, complete_document(json.loads(json.dumps(base)), False), work)
    inprocess = entry.get("inprocess") or {}
    if not go["ok"] and inprocess.get("ok"):
        # `snook-etl run` read the document back from JSON, where every number is a
        # float64, and failed; the same document run with its literals as Go
        # values (the way the benchmarks run it) succeeded. Compare against that
        # and carry the CLI failure as a finding.
        result["go_cli_failure"] = go["error"]
        go = {"ok": True, "seconds": go.get("seconds"), "tables": dict(inprocess["tables"]), "result": None}
    ps = run_pyspark(spark, entry, complete_document(json.loads(json.dumps(base)), True), work)
    result["go_seconds"], result["pyspark_seconds"] = go.get("seconds"), ps.get("seconds")
    if not go["ok"] or not ps["ok"]:
        result["match"] = False
        result["rows"] = None
        result["divergences"] = []
        if not go["ok"]:
            result["divergences"].append("snook-etl refused or failed: " + go["error"])
        if not ps["ok"]:
            result["divergences"].append("pyspark refused or failed: " + ps["error"])
        if not go["ok"] and not ps["ok"]:
            # Both engines saying no to a document is agreement of a kind, but not
            # the one this run proves; it is listed, not counted as a match.
            result["divergences"].insert(0, "both engines failed")
        return result
    tables = {}
    divergences: List[str] = []
    rows = 0
    dead_letters = {
        (block.get("quality") or {}).get("deadLetter", {}).get("table")
        for block in base["pipeline"]["blocks"]
    }
    for table, go_path in go["tables"].items():
        spark_path = ps["tables"].get(table)
        if go_path is None and spark_path is not None and (go.get("counts") or {}).get(table) == 0:
            # An empty table has no data file to read; the other side must be empty too.
            count = load_table(spark, spark_path).count()
            tables[table] = {"go_rows": 0, "pyspark_rows": count, "match": count == 0, "divergences": [] if count == 0
                             else ["row count: snook-etl 0, pyspark %d" % count], "notes": []}
            divergences.extend("%s: %s" % (table, d) for d in tables[table]["divergences"])
            continue
        if go_path is None or spark_path is None:
            divergences.append("table %s: written by %s only" % (
                table, "snook-etl" if spark_path is None else "pyspark"))
            continue
        compared = compare_tables(
            spark, go_path, spark_path, volatile=VOLATILE_COLUMNS if table in dead_letters else (),
            modes=column_modes.get(entry["name"]))
        tables[table] = compared
        result.setdefault("type_notes", []).extend(compared["notes"])
        rows += compared["go_rows"] or 0
        for line in compared["divergences"]:
            divergences.append("%s: %s" % (table, line))
    for table in ps["tables"]:
        if table not in go["tables"]:
            divergences.append("table %s: written by pyspark only" % table)
    if "go_cli_failure" in result:
        divergences.insert(0, "snook-etl run fails on the JSON document (%s); its in-process run, "
                              "with the same literals as Go values, was compared instead" % result["go_cli_failure"][:200])
    result.update(rows=rows, tables=tables, divergences=divergences, match=not divergences)
    return result


def render(results: List[Dict[str, Any]]) -> str:
    lines = ["| document | group | rows | match | go s | pyspark s | divergence |", "|---|---|---:|---|---:|---:|---|"]
    for r in results:
        lines.append("| %s | %s | %s | %s | %s | %s | %s |" % (
            r["name"], r["group"], r["rows"] if r["rows"] is not None else "-",
            "yes" if r["match"] else "NO",
            "%.1f" % r["go_seconds"] if r.get("go_seconds") is not None else "-",
            "%.1f" % r["pyspark_seconds"] if r.get("pyspark_seconds") is not None else "-",
            "" if r["match"] else (r["divergences"][0] if r["divergences"] else "")[:160].replace("|", "/")))
    return "\n".join(lines)


def judge(results: List[Dict[str, Any]], known: Dict[str, Any]) -> Tuple[List[str], List[str]]:
    """New divergences (not listed) and listed ones that no longer happen."""
    new, fixed = [], []
    ran = {r["name"]: r for r in results}
    for name, r in ran.items():
        if not r["match"] and name not in known:
            new.append(name)
    for name in known:
        if name in ran and ran[name]["match"]:
            fixed.append(name)
    return new, fixed


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--work", default=os.environ.get("ENGINE_DIFF_DIR", str(ROOT / ".engine-diff")),
                        help="where the lakes, outputs and report go (default .engine-diff, untracked)")
    parser.add_argument("--rows", type=int, default=100000, help="events rows in the generated lakes")
    parser.add_argument("--shapes", default="", help="comma-separated document names; default all")
    parser.add_argument("--no-examples", action="store_true", help="skip examples/*.pipeline.json")
    parser.add_argument("--example-rows", type=int, default=500, help="synthetic rows added per example source")
    parser.add_argument("--snook-etl", default="", help="a built snook-etl; default builds one")
    parser.add_argument("--regenerate", action="store_true", help="rewrite the corpus even if present")
    parser.add_argument("--json", default="", help="also write the full result here")
    parser.add_argument("--keep", action="store_true", help="keep the outputs (always kept; for symmetry)")
    args = parser.parse_args(argv)

    work = Path(args.work).resolve()
    work.mkdir(parents=True, exist_ok=True)
    wanted = {s.strip() for s in args.shapes.split(",") if s.strip()}
    snook, difflake = build_go(work / "bin", args.snook_etl or None)
    corpus = ensure_corpus(work, args.rows, args.regenerate)
    entries: List[Dict[str, Any]] = []
    for shape in corpus["shapes"]:
        entries.append({
            "name": shape["name"], "group": shape["group"], "document": shape["document"],
            "lake": str(Path(shape["catalogs"]).parent / "lake"), "rows": shape["rows"],
            "inprocess": shape.get("inProcess"),
        })
    if not args.no_examples:
        for path in sorted((ROOT / "examples").glob("*.pipeline.json")):
            prepared = prepare_example(path, work, difflake, args.example_rows)
            if prepared is None:
                continue
            if "error" in prepared:
                print("example %s: %s" % (prepared["name"], prepared["error"]), file=sys.stderr)
                continue
            entries.append(prepared)
    if wanted:
        entries = [e for e in entries if e["name"] in wanted]
    known_file = json.loads(KNOWN_PATH.read_text()) if KNOWN_PATH.exists() else {}
    spark = make_spark(work)
    spark.sparkContext.setLogLevel("OFF")
    results = []
    for entry in entries:
        print("== %s/%s" % (entry["group"], entry["name"]), flush=True)
        result = diff_one(spark, snook, entry, work, known_file.get("column_modes", {}))
        print("   %s" % ("match" if result["match"] else "DIVERGES: " + "; ".join(result["divergences"][:2])), flush=True)
        results.append(result)
    spark.stop()

    print("\n" + render(results))
    known = known_file.get("divergences", {})
    new, fixed = judge(results, known)
    if args.json:
        Path(args.json).write_text(json.dumps(results, indent=2, default=str) + "\n")
    (work / "report.json").write_text(json.dumps(results, indent=2, default=str) + "\n")
    matched = sum(1 for r in results if r["match"])
    listed = sum(1 for r in results if not r["match"] and r["name"] in known)
    print("\n%d of %d documents match; %d diverge and are listed in scripts/engine_diff_known.json."
          % (matched, len(results), listed))
    for name in new:
        print("NEW DIVERGENCE (not in scripts/engine_diff_known.json): %s" % name)
        for line in next(r for r in results if r["name"] == name)["divergences"][:6]:
            print("    " + line)
    for name in fixed:
        print("FIXED: %s now matches; remove it from scripts/engine_diff_known.json" % name)
    return 1 if new or fixed else 0


if __name__ == "__main__":
    sys.exit(main())
