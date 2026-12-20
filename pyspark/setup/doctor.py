"""Environment check (blueprint row 32).

Answers one question per line: can this machine run a pipeline, and if not,
which piece is missing. It reports rather than fixes — an installer that
silently repairs a half-configured machine hides the drift that caused it.

    python setup/doctor.py            # human-readable
    python setup/doctor.py --json     # for a health endpoint or CI

Exit code 0 when every required check passes, 1 otherwise. Optional checks
(Iceberg, Cobrix, a reachable control plane) report their state without failing
the run: a design workstation needs none of them.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional

ROOT = Path(__file__).resolve().parents[1]  # pyspark/
REPO = ROOT.parent  # the repository: schemas/ and examples/ are shared with artio-etl
sys.path.insert(0, str(ROOT / "engine" / "src"))

OK = "ok"
MISSING = "missing"
DEGRADED = "degraded"


@dataclass
class Check:
    name: str
    status: str
    detail: str
    required: bool = True
    data: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict:
        return {
            "check": self.name,
            "status": self.status,
            "detail": self.detail,
            "required": self.required,
            **({"data": self.data} if self.data else {}),
        }


def check_python() -> Check:
    version = ".".join(str(part) for part in sys.version_info[:3])
    supported = sys.version_info >= (3, 11)
    return Check(
        "python",
        OK if supported else MISSING,
        "{} ({})".format(version, sys.executable),
        data={"version": version},
    )


def check_java() -> Check:
    from etl_engine.spark_env import discover_java_home

    java_home = discover_java_home()
    if not java_home:
        return Check("java", MISSING, "no JDK found; Spark cannot start")
    return Check("java", OK, java_home, data={"javaHome": java_home})


def check_pyspark() -> Check:
    try:
        import pyspark
    except ImportError:
        return Check("pyspark", MISSING, "pyspark is not installed")
    return Check("pyspark", OK, pyspark.__version__, data={"version": pyspark.__version__})


def check_contracts() -> Check:
    """The schemas and the registry both sides validate against."""
    required = [
        REPO / "schemas/pipeline.schema.json",
        REPO / "schemas/transform-registry.spark.json",
        REPO / "schemas/transform-registry.json",
        REPO / "schemas/run-manifest.schema.json",
    ]
    missing = [path.name for path in required if not path.exists()]
    if missing:
        return Check("contracts", MISSING, "absent: {}".format(", ".join(missing)))
    from etl_engine.repository import load_default_registry

    registry = load_default_registry()
    schema = json.loads((REPO / "schemas/pipeline.schema.json").read_text())
    return Check(
        "contracts",
        OK,
        "{} transforms, {} aggregates, {}".format(
            len(registry["functions"]), len(registry["aggregates"]),
            schema["properties"]["version"]["pattern"],
        ),
        data={"transforms": len(registry["functions"])},
    )


def check_packages() -> Check:
    """Jar coordinates the session builder will apply."""
    from etl_engine.session import PACKAGES_VARIABLE, configured_packages

    packages = configured_packages()
    if not packages:
        return Check(
            "packages",
            DEGRADED,
            "{} is unset; mainframe reads and table-format writes need jars".format(
                PACKAGES_VARIABLE
            ),
            required=False,
        )
    return Check("packages", OK, ", ".join(packages), required=False, data={"packages": packages})


def check_cobrix() -> Check:
    from etl_engine.session import configured_packages

    coordinates = [entry for entry in configured_packages() if "cobrix" in entry]
    if not coordinates:
        return Check("cobrix", DEGRADED, "no spark-cobol package; EBCDIC reads will fail", required=False)
    return Check("cobrix", OK, coordinates[0], required=False)


def check_iceberg() -> Check:
    from etl_engine.session import configured_packages

    coordinates = [entry for entry in configured_packages() if "iceberg" in entry]
    if not coordinates:
        return Check(
            "iceberg",
            DEGRADED,
            "no iceberg runtime; SCD2 and CDC targets cannot commit",
            required=False,
        )
    return Check("iceberg", OK, coordinates[0], required=False)


def check_examples() -> Check:
    """The shipped examples still validate against the current schema."""
    from etl_engine.models import parse_pipeline
    from etl_engine.validation.schema import structural_errors
    from etl_engine.validation.semantic import validate_semantics

    from etl_engine.repository import load_default_registry

    registry = load_default_registry()
    failures: List[str] = []
    for path in sorted((REPO / "examples").glob("*.pipeline.json")):
        document = json.loads(path.read_text())
        problems = structural_errors(document)
        if not problems:
            problems = validate_semantics(parse_pipeline(document), registry=registry).errors
        if problems:
            failures.append("{}: {}".format(path.name, problems[0].code))
    if failures:
        return Check("examples", MISSING, "; ".join(failures))
    return Check("examples", OK, "all example pipelines validate")


def check_control_plane(base_url: Optional[str]) -> Check:
    if not base_url:
        return Check("control-plane", DEGRADED, "not checked (pass --api URL)", required=False)
    try:
        import urllib.request

        with urllib.request.urlopen("{}/health".format(base_url.rstrip("/")), timeout=5) as response:  # nosec B310 -- probes the configured control-plane base URL  # nosemgrep: python.lang.security.audit.dynamic-urllib-use-detected.dynamic-urllib-use-detected -- probes the configured control-plane base URL
            payload = json.loads(response.read())
        return Check("control-plane", OK, "{} v{}".format(base_url, payload.get("apiVersion")), required=False)
    except Exception as failure:  # noqa: BLE001 - reported, not raised
        return Check(
            "control-plane", DEGRADED, "{}: {}".format(base_url, type(failure).__name__), required=False
        )


def run(base_url: Optional[str] = None) -> List[Check]:
    checks = [check_python(), check_java(), check_pyspark(), check_contracts()]
    if checks[2].status == OK:
        checks.append(check_examples())
    checks.extend([check_packages(), check_cobrix(), check_iceberg(), check_control_plane(base_url)])
    return checks


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(prog="doctor", description="Check this machine can run pipelines")
    parser.add_argument("--json", action="store_true", dest="as_json")
    parser.add_argument("--api", help="control-plane base URL to probe, e.g. http://127.0.0.1:8000")
    arguments = parser.parse_args(argv)

    checks = run(arguments.api)
    failed = [check for check in checks if check.required and check.status != OK]

    if arguments.as_json:
        print(json.dumps({"ok": not failed, "checks": [check.to_dict() for check in checks]}, indent=2))
        return 1 if failed else 0

    symbols = {OK: "✓", DEGRADED: "–", MISSING: "✗"}
    for check in checks:
        print("{} {:<15} {}".format(symbols[check.status], check.name, check.detail))
    if failed:
        print("\n{} required check(s) failed.".format(len(failed)))
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
