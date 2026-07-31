"""`validate` and `plan` commands (blueprint row 14).

These are the CI gate for pipeline pull requests, so exit codes are part of the
contract, not an afterthought:

* **0** — the pipeline is valid; warnings may still have been printed.
* **1** — the pipeline is invalid. Every error found is reported, not just the
  first, because a gate that reveals one problem per push wastes a round trip.
* **2** — the command could not run at all: a missing file, unreadable JSON on
  the command line, bad usage. Distinguishing this from 1 lets CI tell "your
  pipeline is wrong" apart from "the check is broken".

Neither command needs Spark or network access, which is what allows them to run
on every pull request.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, List, Mapping, Optional, Sequence, TextIO

from etl_engine.errors import ParseError, PipelineValidationError, ValidationError
from etl_engine.fetcher.bitbucket import parse_json_strict
from etl_engine.interpreter.plan import build_plan
from etl_engine.interpreter.render import render_plan_json, render_plan_text
from etl_engine.models import parse_pipeline
from etl_engine.parameters import ParameterError, parse_parameters
from etl_engine.validation.schema import structural_errors
from etl_engine.validation.semantic import validate_semantics

EXIT_OK = 0
EXIT_INVALID = 1
EXIT_USAGE = 2

DEFAULT_REGISTRY = Path(__file__).resolve().parents[3] / "schemas/transform-registry.json"


def _read_json(path: Path, stream: TextIO) -> Mapping[str, Any]:
    """Read and parse a JSON file, reporting IO problems as usage failures."""
    try:
        payload = path.read_bytes()
    except OSError as error:
        print("cannot read {}: {}".format(path, error), file=stream)
        raise SystemExit(EXIT_USAGE)
    return parse_json_strict(payload, str(path))


def _report(errors: Sequence[ValidationError], as_json: bool, stream: TextIO, label: str) -> None:
    if as_json:
        print(json.dumps([error.to_dict() for error in errors], indent=2, sort_keys=True), file=stream)
        return
    print("{} ({}):".format(label, len(errors)), file=stream)
    for error in errors:
        print("  {} {} {}".format(error.code, error.path or "/", error.message), file=stream)


def _load_and_validate(arguments, out: TextIO, err: TextIO):
    """Shared front half of both commands.

    Returns (pipeline, warnings) or None when validation failed; the caller maps
    that to an exit code.
    """
    document = _read_json(Path(arguments.file), err)

    structural = structural_errors(document)
    if structural:
        _report(structural, arguments.as_json, err, "structural errors")
        return None

    pipeline = parse_pipeline(document)

    registry = None
    registry_path = Path(arguments.registry) if arguments.registry else DEFAULT_REGISTRY
    if registry_path.exists():
        registry = json.loads(registry_path.read_text(encoding="utf-8"))

    runtime_parameters = None
    if getattr(arguments, "parameters_file", None):
        supplied = _read_json(Path(arguments.parameters_file), err)
        try:
            # Parsing enforces the type rules; validate_semantics then checks the
            # declaration set matches.
            parse_parameters(pipeline.parameters, supplied)
        except ParameterError as failure:
            _report(failure.errors, arguments.as_json, err, "parameter errors")
            return None
        runtime_parameters = supplied

    report = validate_semantics(pipeline, registry=registry, runtime_parameters=runtime_parameters)
    if not report.ok:
        _report(report.errors, arguments.as_json, err, "semantic errors")
        return None

    if report.warnings and not arguments.as_json:
        print("warnings ({}):".format(len(report.warnings)), file=err)
        for warning in report.warnings:
            print("  {} {}".format(warning.path or "/", warning.message), file=err)

    return pipeline, report.warnings


def command_validate(arguments, out: TextIO, err: TextIO) -> int:
    result = _load_and_validate(arguments, out, err)
    if result is None:
        return EXIT_INVALID
    pipeline, _ = result
    if arguments.as_json:
        print(json.dumps({"valid": True, "pipeline": pipeline.name}, indent=2, sort_keys=True), file=out)
    else:
        print("{} is valid".format(pipeline.name), file=out)
    return EXIT_OK


def command_plan(arguments, out: TextIO, err: TextIO) -> int:
    result = _load_and_validate(arguments, out, err)
    if result is None:
        return EXIT_INVALID
    pipeline, warnings = result

    try:
        plan = build_plan(pipeline)
    except PipelineValidationError as failure:
        _report(failure.errors, arguments.as_json, err, "plan errors")
        return EXIT_INVALID

    render = render_plan_json if arguments.as_json else render_plan_text
    print(
        render(plan, pipeline.version, arguments.commit, warnings).rstrip("\n"),
        file=out,
    )
    return EXIT_OK


def command_dry_run(arguments, out: TextIO, err: TextIO) -> int:
    """Analyse a pipeline against a fixture bundle. Needs Spark; writes nothing."""
    result = _load_and_validate(arguments, out, err)
    if result is None:
        return EXIT_INVALID
    pipeline, _ = result

    fixtures = Path(arguments.fixtures)
    if not fixtures.is_dir():
        print("fixtures directory not found: {}".format(fixtures), file=err)
        return EXIT_USAGE

    from etl_engine.dry_run import build_local_session, dry_run

    registry_path = Path(arguments.registry) if arguments.registry else DEFAULT_REGISTRY
    registry = json.loads(registry_path.read_text(encoding="utf-8"))

    parameters = {}
    if getattr(arguments, "parameters_file", None):
        supplied = _read_json(Path(arguments.parameters_file), err)
        parameters = parse_parameters(pipeline.parameters, supplied)

    spark = build_local_session(arguments.master)
    try:
        report = dry_run(spark, pipeline, fixtures, registry, parameters)
    except PipelineValidationError as failure:
        _report(failure.errors, arguments.as_json, err, "dry-run errors")
        return EXIT_INVALID
    finally:
        spark.stop()

    if arguments.as_json:
        print(json.dumps(report.to_dict(), indent=2, sort_keys=True), file=out)
    else:
        print("{} dry-run succeeded".format(report.pipeline_name), file=out)
        for stage in report.execution.stages:
            print("  {} ({})".format(stage.name, stage.kind), file=out)
    return EXIT_OK


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="etl-engine", description="Validate and plan pipelines")
    commands = parser.add_subparsers(dest="command", required=True)

    def common(subparser) -> None:
        subparser.add_argument("--file", required=True, help="pipeline JSON to read")
        subparser.add_argument("--registry", help="transform registry (defaults to the repository copy)")
        subparser.add_argument("--json", action="store_true", dest="as_json")

    validate = commands.add_parser("validate", help="Structural, semantic and registry checks")
    common(validate)
    validate.add_argument("--parameters-file", help="runtime parameter values as a JSON object")

    plan = commands.add_parser("plan", help="Validate, then print the execution plan")
    common(plan)
    plan.add_argument("--parameters-file", help="runtime parameter values as a JSON object")
    plan.add_argument("--commit", help="commit SHA to record in the plan")

    dry = commands.add_parser("dry-run", help="Analyse against a fixture bundle; writes nothing")
    common(dry)
    dry.add_argument("--fixtures", required=True, help="fixture bundle directory")
    dry.add_argument("--parameters-file", help="runtime parameter values as a JSON object")
    dry.add_argument("--master", default="local[*]", help="Spark master (default local[*])")
    return parser


def main(
    argv: Optional[Sequence[str]] = None,
    out: Optional[TextIO] = None,
    err: Optional[TextIO] = None,
) -> int:
    out = out or sys.stdout
    err = err or sys.stderr
    parser = build_parser()
    arguments = parser.parse_args(argv)

    handlers = {
        "validate": command_validate,
        "plan": command_plan,
        "dry-run": command_dry_run,
    }
    try:
        return handlers[arguments.command](arguments, out, err)
    except SystemExit as exit_request:
        # Raised by _read_json for IO problems, which are usage failures.
        return int(exit_request.code or EXIT_USAGE)
    except ParseError as failure:
        _report(failure.errors, arguments.as_json, err, "parse errors")
        return EXIT_INVALID


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
