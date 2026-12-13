#!/usr/bin/env python3
"""One document, two engines, the same rows.

The repository holds one pipeline schema and two engines that execute it: the Go
engine (`artio-etl`, the verified subset) and the PySpark engine (`pyspark/`,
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
* The decimal documents (scripts/engine_diff_docs/*.pipeline.json): decimals
  wider than 18 digits through arithmetic, casts, rounding, joins on a wide key
  and grouped totals, prepared the same way as the examples below, with their
  fixture rows in scripts/engine_diff_docs/fixtures.
* The shared examples (examples/*.pipeline.json) that both engines can run once
  their sources are real tables: a JDBC source or an EBCDIC file is replaced by
  an Iceberg table of the declared columns (cmd/difflake writes it), filled from
  the example's fixture rows and topped up with seeded synthetic rows. An scd2,
  cdc or Delta target is replaced by an overwrite: this checks the blocks, joins
  and aggregates of the document, not the merge, which the two engines do into
  different stores.

How each side runs
------------------
artio-etl runs the document as written: Iceberg sources from a hadoop catalog,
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
import glob
import hashlib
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


def version_key(version):
    """A dotted document version as a tuple of ints, so "1.11" sorts after "1.4"."""
    return tuple(int(part) for part in str(version).split("."))


# ---------------------------------------------------------------------------
# corpus
# ---------------------------------------------------------------------------


def run(cmd: Sequence[str], **kwargs) -> subprocess.CompletedProcess:
    return subprocess.run(list(cmd), cwd=ROOT, text=True, capture_output=True, **kwargs)


def build_go(work: Path, binary: Optional[str]) -> Tuple[str, str]:
    if binary:
        return binary, str(work / "difflake")
    work.mkdir(parents=True, exist_ok=True)
    artio = work / "artio-etl"
    lake = work / "difflake"
    for out, pkg in ((artio, "./cmd/artio-etl"), (lake, "./cmd/difflake")):
        result = run(["go", "build", "-o", str(out), pkg])
        if result.returncode != 0:
            sys.exit("go build %s failed:\n%s" % (pkg, result.stderr))
    return str(artio), str(lake)


def ensure_corpus(work: Path, rows: int, regenerate: bool) -> Dict[str, Any]:
    corpus = work / "corpus"
    index = corpus / "corpus.json"
    if (regenerate or not index.exists() or not (corpus / "merge" / "corpus.json").exists()
            or json.loads(index.read_text()).get("rows") != rows):
        env = dict(os.environ, ARTIO_DIFF_DIR=str(corpus), ARTIO_DIFF_ROWS=str(rows))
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
        if precision > 18:
            # Every digit a wide decimal carries, less enough headroom that
            # a grouped total over the generated rows stays inside its type;
            # rendered as text, since Python's decimal context stops at 28.
            text = str(rnd.randint(0, 10 ** (precision - 8) - 1)).rjust(scale + 1, "0")
            sign = "-" if rnd.random() < 0.3 else ""
            return sign + (text[:-scale] + "." + text[-scale:] if scale else text)
        return str(Decimal(rnd.randint(0, 10 ** digits - 1)).scaleb(-scale).quantize(Decimal(1).scaleb(-scale)))
    if key in VOCAB:
        return rnd.choice(VOCAB[key])
    return "%s%d" % (key[:4], rnd.randint(1, 12)) if not is_key else "K%d" % rnd.randint(1, 40)


def fixture_rows(example: str, block: str, columns: List[Dict[str, str]],
                 fixtures: Optional[Path] = None) -> List[List[Any]]:
    path = (fixtures or ROOT / "examples" / "fixtures") / example / (block + ".rows.json")
    if not path.exists():
        return []
    return [[row.get(c["name"]) for c in columns] for row in json.loads(path.read_text())]


def example_parameters(document: Dict[str, Any]) -> Dict[str, str]:
    defaults = {"timestamp": "2026-01-01T00:00:00Z", "date": "2026-08-01", "string": "x", "bigint": "1",
                "int": "1", "boolean": "true", "decimal": "1.0"}
    return {p["name"]: defaults.get(p["type"], "x") for p in document["pipeline"].get("parameters", [])}


DOCS_DIR = ROOT / "scripts" / "engine_diff_docs"


def prepare_example(path: Path, work: Path, difflake: str, extra_rows: int,
                    fixtures: Optional[Path] = None, group: str = "examples") -> Optional[Dict[str, Any]]:
    """An example as a document both engines can run, with the lake it reads."""
    document = json.loads(path.read_text())
    name = path.name[: -len(".pipeline.json")]
    root = work / group / name
    shutil.rmtree(root, ignore_errors=True)
    (root / "lake").mkdir(parents=True)
    rnd = random.Random(group + "/" + name)
    tables = []
    notes = []
    for block in document["pipeline"]["blocks"]:
        source = block["source"]
        declared = []
        for c in block.get("columns", []):
            # A column declared again under an alias (a derived column) is
            # one column of the source table.
            if all(d["name"] != c["name"] for d in declared):
                declared.append({"name": c["name"], "type": c["type"]})
        shapes = {c["name"]: c for c in block.get("columns", [])}
        if not declared:
            return None
        table = "ex." + block["name"]
        rows = fixture_rows(name, block["name"], declared, fixtures)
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
    document["version"] = max(document["version"], "1.4", key=version_key)
    spec = root / "spec.json"
    spec.write_text(json.dumps({"warehouse": str(root / "lake"), "tables": tables}))
    built = run([difflake, "-spec", str(spec)])
    if built.returncode != 0:
        return {"name": name, "error": "difflake: " + built.stderr.strip()[:400]}
    doc_path = root / (name + ".pipeline.json")
    doc_path.write_text(json.dumps(document, indent=2) + "\n")
    return {
        "name": name, "group": group, "document": str(doc_path), "lake": str(root / "lake"),
        "params": example_parameters(document), "rows": extra_rows, "notes": notes,
    }


# ---------------------------------------------------------------------------
# running a document on each engine
# ---------------------------------------------------------------------------


def complete_document(document: Dict[str, Any]) -> Dict[str, Any]:
    """The target envelope the shared schema requires, which artio-etl documents omit.

    A dead-letter table takes the same envelope on both engines: artio-etl
    writes a dead letter declared format iceberg as a table in its catalog.
    """
    for target in document["pipeline"]["targets"]:
        target.setdefault("format", "iceberg")
        target.setdefault("catalog", "out")
        if target["load"]["mode"] == "overwrite":
            target["load"].setdefault("strategy", "table")
    for block in document["pipeline"]["blocks"]:
        dead = (block.get("quality") or {}).get("deadLetter")
        if dead:
            dead.setdefault("format", "iceberg")
            dead.setdefault("catalog", "out")
    return document


def run_go(artio: str, entry: Dict[str, Any], document: Dict[str, Any], work: Path) -> Dict[str, Any]:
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
    command = [artio, "run", "--file", str(doc_path), "--connections-file", str(shape_dir / "connections.json"),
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
    """Stands in for the Iceberg writer when there is no runtime: each target frame goes to Parquet."""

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


class RecordingWriter:
    """The engine's own target writers, noting which table each target landed in."""

    def __init__(self, registry) -> None:
        self.registry = registry
        self.written: Dict[str, str] = {}

    def write(self, frame, target, index: int = 0):
        from etl_engine.targets.append import qualified_name

        result = self.registry.write(frame, target, index)
        self.written[target.table] = "table:" + qualified_name(target, index)
        return result


def slug(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "_", text.lower()).strip("_")


def register_catalogs(spark, catalogs: Dict[str, str]) -> None:
    """Add Iceberg hadoop catalogs to a running session, name -> warehouse directory.

    The SQL extensions are fixed when the session starts (make_spark); a catalog
    is only configuration and Spark builds it on first use, so each document and
    each merge scenario gets catalogs of its own and none is ever repointed.
    """
    from etl_engine.catalogs import spark_configuration

    definitions = {name: {"kind": "iceberg-hadoop", "warehouse": warehouse} for name, warehouse in catalogs.items()}
    for key, value in spark_configuration(definitions).items():
        if key != "spark.sql.extensions":
            spark.conf.set(key, value)


def rename_catalogs(document: Dict[str, Any], names: Dict[str, str]) -> Dict[str, Any]:
    """The document as the PySpark engine runs it: its catalogs under the names registered for it."""
    document = json.loads(json.dumps(document))
    for block in document["pipeline"]["blocks"]:
        source = block["source"]
        if source.get("catalog") in names:
            source["catalog"] = names[source["catalog"]]
        dead = (block.get("quality") or {}).get("deadLetter")
        if dead and dead.get("catalog") in names:
            dead["catalog"] = names[dead["catalog"]]
    for target in document["pipeline"]["targets"]:
        if target.get("catalog") in names:
            target["catalog"] = names[target["catalog"]]
    return document


def run_pyspark(spark, entry: Dict[str, Any], document: Dict[str, Any], work: Path,
                runtime: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """Run a document on the PySpark engine: parse, validate, plan, execute.

    With an Iceberg runtime (`runtime` is the session's settings) the document runs
    as written: Iceberg sources are read as Iceberg tables and every target goes
    through the engine's own writers into a hadoop catalog. Without one, an
    `iceberg` source is read from its table's Parquet data files and a target is
    captured to Parquet (the documented fallback; scd2 and cdc cannot run).
    """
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
    base = work / "pyspark" / entry["name"]
    if runtime is None:
        for block in document["pipeline"]["blocks"]:
            source = block["source"]
            if source["kind"] == "iceberg":
                namespace, _, table = source["table"].partition(".")
                block["source"] = {"kind": "file", "connection": "lake", "format": "parquet",
                                   "path": "%s/%s/data" % (namespace, table)}
    else:
        document = rename_catalogs(document, runtime["catalogs"])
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
    if runtime is None:
        shutil.rmtree(base, ignore_errors=True)
        writer = CaptureWriter(base)
    else:
        from etl_engine.targets import build_target_writer

        writer = RecordingWriter(build_target_writer(
            spark, create_missing=True, watermarks=runtime.get("watermarks"), parameters=parameters,
            staging_root=str(work / "staging")))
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


def load_table(spark, ref: str):
    """A table to compare: `table:<qualified name>` through its catalog, else Parquet at a path."""
    if ref.startswith("table:"):
        return spark.table(ref[len("table:"):])
    return spark.read.parquet(ref)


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
    left, right = load_table(spark, go_path), load_table(spark, spark_path)
    return compare_rows(
        list(left.columns), dict(left.dtypes), [tuple(r) for r in left.collect()],
        list(right.columns), dict(right.dtypes), [tuple(r) for r in right.collect()],
        limit=limit, volatile=volatile, modes=modes,
    )


def compare_rows(
    lcols: List[str], ltypes: Dict[str, str], lall: List[Tuple[Any, ...]],
    rcols: List[str], rtypes: Dict[str, str], rall: List[Tuple[Any, ...]],
    limit: int = 5, volatile: Sequence[str] = (), modes: Optional[Dict[str, str]] = None,
    order: Sequence[str] = (), ignore: Sequence[str] = (),
) -> Dict[str, Any]:
    """Two tables as columns, types and Python rows: every row, every column.

    `order` leads the sort key (a scd2 table is ordered by key and effectiveFrom
    so a wrong version is reported against the right neighbour); `ignore` names
    columns left out on both sides, listed in scripts/engine_diff_known.json
    with the reason.
    """
    modes = modes or {}
    out: Dict[str, Any] = {"go_rows": None, "pyspark_rows": None, "match": False, "divergences": []}
    if ignore:
        lcols_all, rcols_all = lcols, rcols
        lkeep = [i for i, c in enumerate(lcols_all) if c not in ignore]
        rkeep = [i for i, c in enumerate(rcols_all) if c not in ignore]
        lall = [tuple(row[i] for i in lkeep) for row in lall]
        rall = [tuple(row[i] for i in rkeep) for row in rall]
        lcols = [lcols_all[i] for i in lkeep]
        rcols = [rcols_all[i] for i in rkeep]
    if set(lcols) != set(rcols):
        only_go, only_spark = sorted(set(lcols) - set(rcols)), sorted(set(rcols) - set(lcols))
        out["divergences"].append("columns differ: only in artio-etl %s; only in pyspark %s" % (only_go, only_spark))
    # A volatile column must be present on both sides; its values are not compared.
    cols = [c for c in lcols if c in set(rcols) and c not in volatile]
    if lcols != rcols and not out["divergences"]:
        out["divergences"].append("column order differs: artio-etl %s; pyspark %s" % (lcols, rcols))
    out["notes"] = []
    for c in cols:
        if normalise_type(ltypes[c]) != normalise_type(rtypes[c]):
            if integer_width_only(ltypes[c], rtypes[c]):
                # Go has one integer width where Spark has four (docs/CONFORMANCE.md,
                # "integer-width"): the same exact integers under another name.
                out["notes"].append("integer width of %s: artio-etl %s, pyspark %s" % (c, ltypes[c], rtypes[c]))
            else:
                out["divergences"].append("type of %s: artio-etl %s, pyspark %s" % (c, ltypes[c], rtypes[c]))

    def fetch(all_rows, names):
        index = [names.index(c) for c in cols]
        return [tuple(apply_mode(row[i], modes[c]) if c in modes else row[i] for c, i in zip(cols, index)) for row in all_rows]

    lrows = fetch(lall, lcols) if cols else []
    rrows = fetch(rall, rcols) if cols else []
    out["go_rows"], out["pyspark_rows"] = len(lrows), len(rrows)
    if len(lrows) != len(rrows):
        out["divergences"].append("row count: artio-etl %d, pyspark %d" % (len(lrows), len(rrows)))

    def canon(rows):
        return [tuple(canonical(v) for v in row) for row in rows]

    # The leading sort columns, then the rest in declared order.
    ordering = [cols.index(c) for c in order if c in cols and c not in modes]
    ordering += [i for i, c in enumerate(cols) if c not in modes and i not in ordering]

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
                lead = " ".join("%s=%s" % (cols[i], a[i][:30]) for i in ordering[:len(order)]) if order else "sorted row %d" % index
                examples.append("%s: " % lead + "; ".join(
                    "%s artio-etl=%r pyspark=%r" % (cols[i], a[i][:80], b[i][:80]) for i in differing[:4]))
        if bad:
            out["divergences"].append("%d of %d rows differ, by column %s" % (bad, len(lc), dict(sorted(per_column.items()))))
            out["divergences"].extend(examples)
    out["match"] = not out["divergences"]
    return out


# ---------------------------------------------------------------------------
# the run
# ---------------------------------------------------------------------------


JAR_GLOB = "iceberg-spark-runtime-4.2_2.13-*.jar"
#: Where pyspark/setup/build-iceberg-spark42.sh is documented to put the runtime.
DEFAULT_JAR_DIRECTORY = ROOT / "pyspark" / ".jars"


def find_iceberg_jar(explicit: str = "") -> Tuple[str, str]:
    """The Iceberg Spark runtime to use, and where it was named; ("", reason) when there is none.

    Order: --iceberg-jar, ETL_ENGINE_ICEBERG_JAR, then the documented default
    directory. A jar that is named and missing is an error and not a silent
    fallback: a differential that quietly went back to Parquet stand-ins would
    still print "match".
    """
    named = explicit or os.environ.get("ETL_ENGINE_ICEBERG_JAR", "")
    if named:
        if not Path(named).is_file():
            sys.exit("the Iceberg runtime %s does not exist" % named)
        return named, "named"
    found = sorted(glob.glob(str(DEFAULT_JAR_DIRECTORY / JAR_GLOB)))
    if found:
        return found[-1], "default path"
    return "", "no jar: set ETL_ENGINE_ICEBERG_JAR or build one with pyspark/setup/build-iceberg-spark42.sh into %s" % DEFAULT_JAR_DIRECTORY


def make_spark(work: Path, jar: str = ""):
    """The comparison's Spark session, built by the engine's own session code.

    With a runtime the session carries spark.jars and the Iceberg SQL extensions
    (etl_engine.session, from ETL_ENGINE_ICEBERG_JAR); catalogs are added per
    document with register_catalogs.
    """
    from etl_engine.spark_env import configure_environment

    configure_environment()
    if not jar:
        from pyspark.sql import SparkSession

        return (
            SparkSession.builder.master("local[4]").appName("engine-diff")
            .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "8")
            .config("spark.sql.session.timeZone", "UTC").config("spark.driver.memory", "4g")
            .config("spark.sql.warehouse.dir", str(work / "spark-warehouse")).getOrCreate()
        )
    from etl_engine.catalogs import spark_configuration
    from etl_engine.session import build_session

    os.environ["ETL_ENGINE_ICEBERG_JAR"] = jar
    # One catalog at start-up is what brings the Iceberg extensions in.
    startup = spark_configuration({"diff_startup": {"kind": "iceberg-hadoop", "warehouse": str(work / "startup-warehouse")}})
    return build_session(
        master="local[4]", application="engine-diff", catalogs=startup,
        configuration={"spark.sql.shuffle.partitions": "8", "spark.driver.memory": "4g",
                       "spark.sql.warehouse.dir": str(work / "spark-warehouse")},
    )


def diff_one(
    spark, artio: str, entry: Dict[str, Any], work: Path, column_modes: Dict[str, Dict[str, str]],
    iceberg: bool = False,
) -> Dict[str, Any]:
    base = json.loads(Path(entry["document"]).read_text())
    result: Dict[str, Any] = {"name": entry["name"], "group": entry["group"], "notes": entry.get("notes", [])}
    go = run_go(artio, entry, complete_document(json.loads(json.dumps(base))), work)
    inprocess = entry.get("inprocess") or {}
    if not go["ok"] and inprocess.get("ok"):
        # `artio-etl run` read the document back from JSON, where every number is a
        # float64, and failed; the same document run with its literals as Go
        # values (the way the benchmarks run it) succeeded. Compare against that
        # and carry the CLI failure as a finding.
        result["go_cli_failure"] = go["error"]
        go = {"ok": True, "seconds": go.get("seconds"), "tables": dict(inprocess["tables"]), "result": None}
    runtime = None
    if iceberg:
        names = {"lake": "lk_" + slug(entry["name"]), "out": "out_" + slug(entry["name"])}
        out_root = work / "pyspark" / entry["name"]
        shutil.rmtree(out_root, ignore_errors=True)
        out_root.mkdir(parents=True)
        register_catalogs(spark, {names["lake"]: entry["lake"], names["out"]: str(out_root)})
        runtime = {"catalogs": names}
    ps = run_pyspark(spark, entry, complete_document(json.loads(json.dumps(base))), work, runtime)
    result["go_seconds"], result["pyspark_seconds"] = go.get("seconds"), ps.get("seconds")
    if not go["ok"] or not ps["ok"]:
        result["match"] = False
        result["rows"] = None
        result["divergences"] = []
        if not go["ok"]:
            result["divergences"].append("artio-etl refused or failed: " + go["error"])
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
                             else ["row count: artio-etl 0, pyspark %d" % count], "notes": []}
            divergences.extend("%s: %s" % (table, d) for d in tables[table]["divergences"])
            continue
        if go_path is None or spark_path is None:
            divergences.append("table %s: written by %s only" % (
                table, "artio-etl" if spark_path is None else "pyspark"))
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
        divergences.insert(0, "artio-etl run fails on the JSON document (%s); its in-process run, "
                              "with the same literals as Go values, was compared instead" % result["go_cli_failure"][:200])
    result.update(rows=rows, tables=tables, divergences=divergences, match=not divergences)
    return result


# ---------------------------------------------------------------------------
# merges: several batches against one target, the whole table compared after each
# ---------------------------------------------------------------------------


def py_value(value: Any, type_: str) -> Any:
    """A cell of `difflake -dump` as the Python value Spark would hand back for the type."""
    if value is None:
        return None
    if type_ == "bigint":
        return int(value)
    if type_ == "double":
        return float(value)
    if type_.startswith("decimal("):
        return Decimal(value)
    if type_ == "date":
        return datetime.date.fromisoformat(value)
    if type_ == "timestamp":
        text = value.rstrip("Z")
        return datetime.datetime.strptime(text, "%Y-%m-%dT%H:%M:%S.%f" if "." in text else "%Y-%m-%dT%H:%M:%S")
    return value


def go_state(difflake: str, warehouse: Path, table: str) -> Dict[str, Any]:
    """A table artio-etl wrote, read back by artio-etl's own reader (deletes applied)."""
    result = run([difflake, "-dump", "-warehouse", str(warehouse), "-table", table])
    if result.returncode != 0:
        return {"error": "artio-etl could not read %s back: %s" % (table, result.stderr.strip()[:300])}
    dumped = json.loads(result.stdout)
    names = [c["name"] for c in dumped["columns"]]
    types = {c["name"]: c["type"] for c in dumped["columns"]}
    rows = [tuple(py_value(v, types[n]) for n, v in zip(names, row)) for row in dumped["rows"]]
    return {"columns": names, "types": types, "rows": rows}


def spark_state(spark, qualified: str) -> Dict[str, Any]:
    """A table the PySpark engine wrote, read back through Spark."""
    frame = spark.table(qualified)
    return {"columns": list(frame.columns), "types": dict(frame.dtypes), "rows": [tuple(r) for r in frame.collect()]}


def run_go_batch(artio: str, difflake: str, sc: Dict[str, Any], batch: Dict[str, Any], root: Path) -> Dict[str, Any]:
    """One batch on artio-etl: `artio-etl run`, or for a cdc load the cdc sink (see diffmerge_test.go)."""
    started = time.time()
    if sc["driver"] == "sink":
        result = run([difflake, "-apply", "-document", batch["document"], "-in-warehouse", sc["lake"],
                      "-in-table", batch["table"], "-warehouse", str(root / "go-out"), "-batch", str(batch["n"])])
        ok = result.returncode == 0
        return {"ok": ok, "seconds": time.time() - started, "error": "" if ok else result.stderr.strip()[:500]}
    work = root / "go-run"
    work.mkdir(parents=True, exist_ok=True)
    (work / "catalogs.json").write_text(json.dumps({
        "lake": {"kind": "hadoop", "warehouse": sc["lake"], "access": "readwrite"},
        "out": {"kind": "hadoop", "warehouse": str(root / "go-out"), "access": "readwrite"},
    }))
    (work / "connections.json").write_text('{"connections": {}}')
    command = [artio, "run", "--file", batch["document"], "--connections-file", str(work / "connections.json"),
               "--catalogs-file", str(work / "catalogs.json"), "--warehouse", str(work / "landed"), "--format", "parquet"]
    for name, value in (batch.get("params") or {}).items():
        command += ["--param", "%s=%s" % (name, value)]
    result = run(command)
    try:
        body = json.loads(result.stdout)
    except json.JSONDecodeError:
        return {"ok": False, "seconds": time.time() - started, "error": (result.stderr or result.stdout).strip()[:500]}
    if body.get("status") != "succeeded":
        failure = body.get("error") or body.get("failure") or {}
        return {"ok": False, "seconds": time.time() - started, "error": "%s: %s" % (failure.get("code"), str(failure.get("message"))[:400])}
    return {"ok": True, "seconds": time.time() - started, "error": ""}


def create_spark_target(spark, qualified_namespace: str, qualified_table: str, columns: List[Dict[str, str]]) -> None:
    """The governed DDL a scd2 or cdc target needs before its first batch (targets/README.md)."""
    spark.sql("CREATE NAMESPACE IF NOT EXISTS %s" % qualified_namespace)
    spark.sql("CREATE TABLE %s (%s) USING iceberg TBLPROPERTIES ('format-version'='2')" % (
        qualified_table, ", ".join("`%s` %s" % (c["name"], c["type"]) for c in columns)))


def diff_merge(
    spark, artio: str, difflake: str, sc: Dict[str, Any], work: Path, merge_known: Dict[str, Any]
) -> Dict[str, Any]:
    """Every batch of one scenario through both engines, comparing the full table after each."""
    root = work / "merge" / sc["name"]
    shutil.rmtree(root, ignore_errors=True)
    root.mkdir(parents=True)
    out: Dict[str, Any] = {"name": sc["name"], "kind": sc["kind"], "planned": len(sc["batches"]),
                           "batches": [], "match": True, "divergences": []}
    # The inputs: every batch's table, written once, read by both engines.
    shutil.rmtree(sc["lake"], ignore_errors=True)
    built = run([difflake, "-spec", sc["spec"]])
    if built.returncode != 0:
        out.update(match=False, divergences=["difflake: " + built.stderr.strip()[:300]])
        return out
    names = {"lake": "lk_" + slug(sc["name"]), "out": "out_" + slug(sc["name"])}
    spark_out = root / "spark-out"
    spark_out.mkdir()
    (root / "go-out").mkdir()
    register_catalogs(spark, {names["lake"]: sc["lake"], names["out"]: str(spark_out)})
    namespace, _, table = sc["target"].partition(".")
    qualified = "`%s`.`%s`.`%s`" % (names["out"], namespace, table)
    if sc.get("pysparkTable"):
        create_spark_target(spark, "`%s`.`%s`" % (names["out"], namespace), qualified, sc["pysparkTable"])
    from etl_engine.targets.cdc import MemoryWatermarkStore

    runtime = {"catalogs": names, "watermarks": MemoryWatermarkStore()}
    ignore = (merge_known.get("ignore_columns") or {}).get(sc["name"], {})
    for batch in sc["batches"]:
        record: Dict[str, Any] = {"n": batch["n"], "input_rows": batch["rows"]}
        go = run_go_batch(artio, difflake, sc, batch, root)
        entry = {"name": sc["name"], "lake": sc["lake"], "params": batch.get("params") or {}}
        document = json.loads(Path(batch["document"]).read_text())
        ps = run_pyspark(spark, entry, document, work, runtime)
        record["go_seconds"], record["pyspark_seconds"] = go.get("seconds"), ps.get("seconds")
        problems = []
        if not go["ok"]:
            problems.append("artio-etl refused or failed: " + go["error"])
        if not ps["ok"]:
            problems.append("pyspark refused or failed: " + ps["error"])
        if problems:
            record.update(match=False, divergences=problems)
            out["batches"].append(record)
            out["divergences"].extend("batch %d: %s" % (batch["n"], p) for p in problems)
            out["match"] = False
            break  # the tables no longer correspond; later batches would only repeat this
        left = go_state(difflake, root / "go-out", sc["target"])
        if "error" in left:
            record.update(match=False, divergences=[left["error"]])
            out["batches"].append(record)
            out["divergences"].append("batch %d: %s" % (batch["n"], left["error"]))
            out["match"] = False
            break
        right = spark_state(spark, qualified)
        compared = compare_rows(
            left["columns"], left["types"], left["rows"], right["columns"], right["types"], right["rows"],
            order=sc.get("order", ()), ignore=tuple(ignore))
        record.update(match=compared["match"], rows=compared["go_rows"], pyspark_rows=compared["pyspark_rows"],
                      divergences=compared["divergences"], notes=compared["notes"])
        if sc["kind"] == "scd2":
            keys = sc["order"][0]
            index = left["columns"].index(keys)
            record["keys"] = len({row[index] for row in left["rows"]})
        out["batches"].append(record)
        if not compared["match"]:
            out["match"] = False
            out["divergences"].extend("batch %d: %s" % (batch["n"], d) for d in compared["divergences"])
    return out


def render_merge(results: List[Dict[str, Any]]) -> str:
    lines = ["| scenario | batches | rows after last batch | versions | match | divergence |", "|---|---:|---:|---:|---|---|"]
    for r in results:
        done = [b for b in r["batches"] if "rows" in b]
        last = done[-1] if done else {}
        versions = "%s over %s keys" % (last.get("rows"), last.get("keys")) if last.get("keys") else "-"
        lines.append("| %s | %d of %d | %s | %s | %s | %s |" % (
            r["name"], len(done), r.get("planned", len(r["batches"])), last.get("rows", "-"), versions,
            "yes" if r["match"] else "NO",
            "" if r["match"] else (r["divergences"][0] if r["divergences"] else "")[:200].replace("|", "/")))
    return "\n".join(lines)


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
    parser.add_argument("--no-merge", action="store_true", help="skip the multi-batch merge scenarios")
    parser.add_argument("--merge-only", action="store_true", help="run only the merge scenarios")
    parser.add_argument("--iceberg-jar", default="",
                        help="the Iceberg Spark 4.2 runtime (default: ETL_ENGINE_ICEBERG_JAR, then pyspark/.jars/)")
    parser.add_argument("--require-iceberg", action="store_true", help="fail rather than fall back to Parquet stand-ins")
    parser.add_argument("--example-rows", type=int, default=500, help="synthetic rows added per example source")
    parser.add_argument("--artio-etl", default="", help="a built artio-etl; default builds one")
    parser.add_argument("--regenerate", action="store_true", help="rewrite the corpus even if present")
    parser.add_argument("--json", default="", help="also write the full result here")
    parser.add_argument("--keep", action="store_true", help="keep the outputs (always kept; for symmetry)")
    args = parser.parse_args(argv)

    work = Path(args.work).resolve()
    work.mkdir(parents=True, exist_ok=True)
    wanted = {s.strip() for s in args.shapes.split(",") if s.strip()}
    jar, jar_note = find_iceberg_jar(args.iceberg_jar)
    if not jar and args.require_iceberg:
        sys.exit("--require-iceberg: " + jar_note)
    if jar:
        print("Iceberg runtime: %s (%s); sources are read as Iceberg tables and targets written through the engine's writers"
              % (jar, jar_note))
    else:
        print("NO ICEBERG RUNTIME (%s):\n  Iceberg sources are read as their Parquet data files and targets are captured to "
              "Parquet;\n  the multi-batch merge documents (scd2, cdc, append, overwrite) are SKIPPED." % jar_note)
    artio, difflake = build_go(work / "bin", args.artio_etl or None)
    corpus = ensure_corpus(work, args.rows, args.regenerate)
    entries: List[Dict[str, Any]] = []
    if not args.merge_only:
        for shape in corpus["shapes"]:
            entries.append({
                "name": shape["name"], "group": shape["group"], "document": shape["document"],
                "lake": str(Path(shape["catalogs"]).parent / "lake"), "rows": shape["rows"],
                "inprocess": shape.get("inProcess"),
            })
        for path in sorted(DOCS_DIR.glob("*.pipeline.json")):
            prepared = prepare_example(path, work, difflake, args.example_rows,
                                       fixtures=DOCS_DIR / "fixtures", group="decimal")
            if prepared is None:
                continue
            if "error" in prepared:
                print("document %s: %s" % (prepared["name"], prepared["error"]), file=sys.stderr)
                continue
            entries.append(prepared)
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
    spark = make_spark(work, jar)
    spark.sparkContext.setLogLevel("OFF")
    results = []
    for entry in entries:
        print("== %s/%s" % (entry["group"], entry["name"]), flush=True)
        result = diff_one(spark, artio, entry, work, known_file.get("column_modes", {}), iceberg=bool(jar))
        print("   %s" % ("match" if result["match"] else "DIVERGES: " + "; ".join(result["divergences"][:2])), flush=True)
        results.append(result)

    merge_results: List[Dict[str, Any]] = []
    merge_known = known_file.get("merge", {})
    scenarios = []
    if not args.no_merge:
        scenarios = json.loads((work / "corpus" / "merge" / "corpus.json").read_text())["scenarios"]
        if wanted:
            scenarios = [sc for sc in scenarios if sc["name"] in wanted]
    if scenarios and not jar:
        print("\nmerge documents SKIPPED (%d scenarios: %s): they need a real Iceberg table to merge into."
              % (len(scenarios), ", ".join(sc["name"] for sc in scenarios)))
    elif scenarios:
        for sc in scenarios:
            print("== merge/%s (%d batches)" % (sc["name"], len(sc["batches"])), flush=True)
            result = diff_merge(spark, artio, difflake, sc, work, merge_known)
            for b in result["batches"]:
                print("   batch %d: %s rows=%s %s" % (
                    b["n"], "match" if b["match"] else "DIVERGES", b.get("rows", "-"),
                    "" if b["match"] else "; ".join(b["divergences"][:2])), flush=True)
            merge_results.append(result)
    spark.stop()

    if results:
        print("\n" + render(results))
    if merge_results:
        print("\nmerge scenarios: the whole table compared after every batch\n\n" + render_merge(merge_results))
    known = known_file.get("divergences", {})
    new, fixed = judge(results, known)
    known_merge = merge_known.get("divergences", {})
    merge_new, merge_fixed = judge(merge_results, known_merge)
    report = {"iceberg_jar": jar or None, "documents": results, "merge": merge_results}
    if args.json:
        Path(args.json).write_text(json.dumps(report, indent=2, default=str) + "\n")
    (work / "report.json").write_text(json.dumps(report, indent=2, default=str) + "\n")
    matched = sum(1 for r in results if r["match"])
    listed = sum(1 for r in results if not r["match"] and r["name"] in known)
    if results:
        print("\n%d of %d documents match%s; %d diverge and are listed in scripts/engine_diff_known.json."
              % (matched, len(results), " (Iceberg sources read as Iceberg tables)" if jar else " (Parquet stand-ins)", listed))
    if merge_results:
        print("%d of %d merge scenarios match after every batch; %d diverge and are listed."
              % (sum(1 for r in merge_results if r["match"]), len(merge_results),
                 sum(1 for r in merge_results if not r["match"] and r["name"] in known_merge)))
    for name in new:
        print("NEW DIVERGENCE (not in scripts/engine_diff_known.json): %s" % name)
        for line in next(r for r in results if r["name"] == name)["divergences"][:6]:
            print("    " + line)
    for name in merge_new:
        print("NEW MERGE DIVERGENCE (not in scripts/engine_diff_known.json): %s" % name)
        for line in next(r for r in merge_results if r["name"] == name)["divergences"][:8]:
            print("    " + line)
    for name in fixed:
        print("FIXED: %s now matches; remove it from scripts/engine_diff_known.json" % name)
    for name in merge_fixed:
        print("FIXED: merge scenario %s now matches; remove it from scripts/engine_diff_known.json" % name)
    return 1 if new or fixed or merge_new or merge_fixed else 0


if __name__ == "__main__":
    sys.exit(main())
