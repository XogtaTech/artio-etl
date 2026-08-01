"""The engine's commands (blueprint rows 14, 21 and 24).

* `validate` and `plan` — the CI gate for pipeline pull requests. Neither needs
  Spark or network access, which is what lets them run on every push.
* `dry-run` — analysis against a fixture bundle. Needs Spark; writes nothing.
* `lineage` — OpenLineage extract. Needs neither Spark nor a run, because the
  lineage of a pipeline is a property of its definition.
* `run` — the full lifecycle: fetch, validate, plan, execute, manifest.

Exit codes are part of the contract, not an afterthought:

* **0** — the pipeline is valid, or the run succeeded; warnings may still have
  been printed.
* **1** — the pipeline is invalid, or the run failed. Every error found is
  reported, not just the first, because a gate that reveals one problem per push
  wastes a round trip.
* **2** — the command could not run at all: a missing file, unreadable JSON on
  the command line, bad usage. Distinguishing this from 1 lets CI tell "your
  pipeline is wrong" apart from "the check is broken".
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
from etl_engine.lineage_sinks import DEFAULT_MUTATION as DEFAULT_LINEAGE_MUTATION
from etl_engine.validation.schema import structural_errors
from etl_engine.validation.semantic import validate_semantics

EXIT_OK = 0
EXIT_INVALID = 1
EXIT_USAGE = 2

DEFAULT_REGISTRY = Path(__file__).resolve().parents[3] / "schemas/transform-registry.json"

#: Bearer token for a lineage endpoint. From the environment, never a flag: a
#: credential on a command line lands in shell history and process listings.
LINEAGE_TOKEN_VARIABLE = "ETL_ENGINE_LINEAGE_TOKEN"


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

    # With values, guards resolve here and the plan shows the branch this run
    # would take; without them a guarded node is reported as conditional
    # (ADR 0006). Both are useful, so neither is required.
    parameters = None
    if getattr(arguments, "parameters_file", None):
        supplied = _read_json(Path(arguments.parameters_file), err)
        try:
            parameters = parse_parameters(pipeline.parameters, supplied)
        except ParameterError as failure:
            _report(failure.errors, arguments.as_json, err, "parameter errors")
            return EXIT_INVALID

    try:
        plan = build_plan(pipeline, parameters)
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
            # A skipped stage printed like a completed one would report a guard
            # decision as work that happened (ADR 0006).
            note = " SKIPPED: {}".format(stage.skip_reason) if stage.skip_reason else ""
            print("  {} ({}){}".format(stage.name, stage.kind, note), file=out)
    return EXIT_OK


def command_lineage(arguments, out: TextIO, err: TextIO) -> int:
    """Emit the pipeline's lineage as an OpenLineage JobEvent.

    Static by design: the lineage of a pipeline is a property of the document,
    not of any run, so this needs neither Spark nor a completed execution — it
    can gate a pull request the same way `validate` does.
    """
    result = _load_and_validate(arguments, out, err)
    if result is None:
        return EXIT_INVALID
    pipeline, _ = result

    from etl_engine.lineage import LineageContext, job_event
    from etl_engine.sources import parse_connections

    connections = (
        parse_connections(_read_json(Path(arguments.connections_file), err))
        if arguments.connections_file else {}
    )
    context = LineageContext(
        namespace=arguments.namespace,
        repository=arguments.repository,
        path=arguments.file,
        commit_sha=arguments.commit,
        connections=connections,
    )
    print(json.dumps(job_event(pipeline, context), indent=2, sort_keys=True), file=out)
    return EXIT_OK


def _lineage_emitters(arguments, err: TextIO):
    """Whatever destinations were configured, in the order they were given."""
    from etl_engine.lineage_sinks import (
        FileLineageEmitter,
        GraphQLLineageEmitter,
        HttpLineageEmitter,
    )

    emitters = []
    if getattr(arguments, "lineage_dir", None):
        emitters.append(FileLineageEmitter(Path(arguments.lineage_dir)))
    if getattr(arguments, "lineage_url", None):
        import os

        # Marquez and DataHub both accept the events unmodified; the
        # integration is the URL.
        emitters.append(HttpLineageEmitter(
            arguments.lineage_url, token=os.environ.get(LINEAGE_TOKEN_VARIABLE)
        ))
    if getattr(arguments, "lineage_graphql", None):
        import os

        emitters.append(GraphQLLineageEmitter(
            arguments.lineage_graphql,
            token=os.environ.get(LINEAGE_TOKEN_VARIABLE),
            mutation=(
                Path(arguments.lineage_mutation).read_text(encoding="utf-8")
                if getattr(arguments, "lineage_mutation", None) else DEFAULT_LINEAGE_MUTATION
            ),
        ))
    return emitters


def _load_document(arguments, err: TextIO):
    """Read the pipeline document, from a file or from Bitbucket at a ref.

    Returns `(document, commit_sha)`. A local file has no commit, and the
    manifest records `local` rather than inventing one — a run against a working
    copy must not look like a run against a commit.
    """
    if getattr(arguments, "file", None):
        return _read_json(Path(arguments.file), err), "local"

    from etl_engine.fetcher.bitbucket import HttpError, layout_refs
    from etl_engine.fetcher.http import fetcher_from_environment

    try:
        fetcher = fetcher_from_environment()
        commit_sha = fetcher.resolve_commit(arguments.ref)
        document = parse_json_strict(
            fetcher.read_file(commit_sha, arguments.pipeline), arguments.pipeline
        )
        # Layout artifacts are read at the same SHA (§6.1 step 5).
        arguments.artifacts = {
            ref: fetcher.read_file(commit_sha, ref) for ref in layout_refs(document)
        }
    except HttpError as failure:
        print("fetch failed: {}".format(failure), file=err)
        raise SystemExit(EXIT_USAGE)
    return document, commit_sha


def command_run(arguments, out: TextIO, err: TextIO) -> int:
    """Fetch, validate, plan, execute, and emit a manifest.

    Composition happens here and nowhere else: readers, the writer, the manifest
    sink and the Spark session are assembled, handed to the executor, and torn
    down. The executor itself knows only the ports.
    """
    from etl_engine.interpreter.execute import execute_plan
    from etl_engine.manifest import FileManifestSink, RunContext, RunRecorder
    from etl_engine.sources import build_source_registry, parse_connections
    from etl_engine.sources.connections import MappingConnectionResolver
    from etl_engine.session import build_session, load_catalogs
    from etl_engine.targets import build_target_writer
    from etl_engine.targets.cdc import FileWatermarkStore

    raaga_context = _load_raaga_context(arguments, err)
    if getattr(arguments, "evidence_out", None) and raaga_context is None:
        print("--evidence-out requires --raaga-context", file=err)
        return EXIT_USAGE

    document, commit_sha = _load_document(arguments, err)
    artifacts = getattr(arguments, "artifacts", {})

    structural = structural_errors(document)
    if structural:
        _report(structural, arguments.as_json, err, "structural errors")
        return EXIT_INVALID

    pipeline = parse_pipeline(document)
    registry_path = Path(arguments.registry) if arguments.registry else DEFAULT_REGISTRY
    registry = json.loads(registry_path.read_text(encoding="utf-8"))

    supplied = _read_json(Path(arguments.parameters_file), err) if arguments.parameters_file else {}
    try:
        parameters = parse_parameters(pipeline.parameters, supplied)
    except ParameterError as failure:
        _report(failure.errors, arguments.as_json, err, "parameter errors")
        return EXIT_INVALID

    report = validate_semantics(pipeline, registry=registry, runtime_parameters=supplied)
    if not report.ok:
        _report(report.errors, arguments.as_json, err, "semantic errors")
        return EXIT_INVALID

    resolved_connections = (
        parse_connections(_read_json(Path(arguments.connections_file), err))
        if arguments.connections_file else {}
    )
    connections = MappingConnectionResolver(resolved_connections)
    sink = FileManifestSink(Path(arguments.manifest_dir)) if arguments.manifest_dir else None
    recorder = RunRecorder(
        RunContext(
            pipeline_name=pipeline.name,
            commit_sha=commit_sha,
            path=getattr(arguments, "pipeline", None) or arguments.file,
            ref=getattr(arguments, "ref", None),
        ),
        pipeline,
        sink=sink,
        parameters=parameters,
    )
    recorder.start()

    # Stages are collected as they settle, so a failed run's manifest still
    # shows how far it got.
    progress: List[Any] = []
    # Parameter guards resolve now, so a skipped branch is never allocated for,
    # never read, and never appears in this run's lineage (ADR 0006).
    plan = build_plan(pipeline, parameters)

    # Sizing happens before the session exists, because executor settings
    # cannot be changed once a JVM is running. Explicit --conf always wins: an
    # operator overriding the allocator has a reason the allocator cannot see.
    allocation = _allocate(arguments, plan, pipeline, err)
    settings = dict(allocation.settings) if allocation else {}
    settings.update(_conf_overrides(getattr(arguments, "conf", None) or [], err))

    # Catalogs and jars are applied at session build: a jar cannot join a
    # running JVM, and a catalog configured late would not exist at write time.
    spark = build_session(
        master=arguments.master,
        application="etl-engine-run",
        catalogs=load_catalogs(getattr(arguments, "catalogs_file", None)),
        configuration=settings,
    )
    try:
        execution = execute_plan(
            plan,
            pipeline,
            build_source_registry(spark, connections, parameters),
            build_target_writer(
                spark,
                create_missing=arguments.create_missing_tables,
                merge_strategy=arguments.merge_strategy,
                # CDC watermarks live beside the manifests: both are run state
                # the engine owns and the control plane reads.
                watermarks=(
                    FileWatermarkStore(Path(arguments.manifest_dir) / "watermarks.json")
                    if arguments.manifest_dir else None
                ),
            ),
            registry,
            artifacts=artifacts,
            parameters=parameters,
            on_stage=progress.append,
            quality=_quality_evaluator(arguments, spark, parameters),
            run_id=recorder.run_id,
        )
    except PipelineValidationError as failure:
        manifest = recorder.failed(failure, _partial(pipeline, progress))
        _run_lineage(arguments, pipeline, manifest, err, resolved_connections)
        _write_raaga_evidence(
            arguments, raaga_context, pipeline, manifest, resolved_connections, err
        )
        _report(failure.errors, arguments.as_json, err, "run errors")
        _print_run_id(manifest, arguments.as_json, err)
        return EXIT_INVALID
    except Exception as failure:  # noqa: BLE001 - recorded, then reported as exit 1
        manifest = recorder.failed(failure, _partial(pipeline, progress))
        _run_lineage(arguments, pipeline, manifest, err, resolved_connections)
        _write_raaga_evidence(
            arguments, raaga_context, pipeline, manifest, resolved_connections, err
        )
        print("run failed: {}".format(manifest["error"]["message"]), file=err)
        _print_run_id(manifest, arguments.as_json, err)
        return EXIT_INVALID
    finally:
        spark.stop()

    manifest = recorder.succeeded(execution)
    _run_lineage(arguments, pipeline, manifest, err, resolved_connections)
    if not _write_raaga_evidence(
        arguments, raaga_context, pipeline, manifest, resolved_connections, err
    ):
        return EXIT_INVALID
    if arguments.as_json:
        print(json.dumps(manifest, indent=2, sort_keys=True), file=out)
    else:
        print("{} run {} succeeded".format(pipeline.name, manifest["runId"]), file=out)
        for stage in execution.stages:
            print("  {} ({})".format(stage.name, stage.kind), file=out)
    return EXIT_OK


def _run_lineage(
    arguments,
    pipeline,
    manifest: Mapping[str, Any],
    err: TextIO,
    connections: Optional[Mapping[str, Any]] = None,
) -> None:
    """Publish lineage for a finished run, if a destination was configured.

    Derived from the manifest so the lineage agrees with the record of what
    happened — including for a failed run, where knowing which targets were
    *not* written is the useful part.

    By default only a *changed* pipeline publishes: the lineage of an unchanged
    definition is the same graph every night, and republishing it makes a
    consumer dedupe work the engine already knows how to avoid.
    """
    emitters = _lineage_emitters(arguments, err)
    if not emitters:
        return

    from etl_engine.lineage import LineageContext, events_for_manifest
    from etl_engine.lineage_sinks import FileLineageState, publish

    context = LineageContext(
        namespace=getattr(arguments, "namespace", "etl-engine"),
        repository=getattr(arguments, "repository", None),
        connections=connections or {},
    )
    events = events_for_manifest(pipeline, manifest, context)
    state = (
        FileLineageState(Path(arguments.lineage_state))
        if getattr(arguments, "lineage_state", None) else None
    )
    result = publish(events, emitters, state, getattr(arguments, "lineage_when", "new-version"))

    if not result.emitted:
        # Never fatal: a collector being down is not a data problem.
        print("lineage not published ({})".format(result.reason), file=err)


def _load_raaga_context(arguments, err: TextIO):
    path = getattr(arguments, "raaga_context", None)
    if not path:
        return None

    from etl_engine.governance import load_context

    try:
        return load_context(Path(path))
    except ValueError as failure:
        print(str(failure), file=err)
        raise SystemExit(EXIT_USAGE)


def _write_raaga_evidence(
    arguments,
    context,
    pipeline,
    manifest: Mapping[str, Any],
    connections: Mapping[str, Any],
    err: TextIO,
) -> bool:
    if context is None:
        return True

    from etl_engine.governance import write_evidence
    from etl_engine.lineage import LineageContext

    output = getattr(arguments, "evidence_out", None)
    if output:
        evidence_path = Path(output)
    else:
        directory = Path(arguments.manifest_dir) if arguments.manifest_dir else Path.cwd()
        evidence_path = directory / "{}.raaga-evidence.json".format(manifest["runId"])

    manifest_path = (
        Path(arguments.manifest_dir) / "{}.json".format(manifest["runId"])
        if arguments.manifest_dir else None
    )
    try:
        write_evidence(
            evidence_path,
            context,
            pipeline,
            manifest,
            LineageContext(
                repository=getattr(arguments, "repository", None),
                connections=connections,
            ),
            manifest_path=manifest_path,
        )
    except (OSError, ValueError) as failure:
        print("Raaga evidence not written: {}".format(failure), file=err)
        return False
    return True


def _allocate(arguments, plan, pipeline, err: TextIO):
    """Size the run from its plan and its history, unless told not to.

    Reported rather than applied silently: an allocator whose numbers cannot be
    interrogated is one an operator switches off the first time it is wrong.
    """
    if getattr(arguments, "allocate", "auto") != "auto":
        return None

    from etl_engine.allocation import ClusterBudget, allocate, history_from_manifests

    budget = ClusterBudget()
    if getattr(arguments, "cluster_budget", None):
        budget = ClusterBudget.parse(_read_json(Path(arguments.cluster_budget), err))

    history = history_from_manifests(
        Path(arguments.manifest_dir) if getattr(arguments, "manifest_dir", None) else None,
        pipeline.name,
    )
    allocation = allocate(plan, pipeline, budget, history)

    if not getattr(arguments, "as_json", False):
        print("allocation (from {}):".format(allocation.to_dict()["basedOn"]), file=err)
        for decision in allocation.decisions:
            print("  {} = {}  — {}".format(decision.key, decision.value, decision.reason), file=err)
        for note in allocation.recommendations:
            print("  note: {}".format(note), file=err)
    return allocation


def _quality_evaluator(arguments, spark, parameters):
    """The evaluator a run's quality rules are judged by.

    Built whether or not the pipeline declares rules: constructing it is cheap,
    and the executor refuses a pipeline with rules and no evaluator rather than
    running as though they had passed.
    """
    from etl_engine.quality import build_evaluator

    return build_evaluator(spark, getattr(arguments, "quality_evaluator", "native"), parameters)


def _conf_overrides(entries: Sequence[str], err: TextIO) -> Mapping[str, str]:
    """Parse repeated `--conf key=value` into Spark settings.

    An escape hatch for the settings a deployment needs and the pipeline has no
    business knowing — a local Hive metastore, executor sizing, an S3 endpoint.
    """
    overrides = {}
    for entry in entries:
        key, separator, value = entry.partition("=")
        if not separator or not key.strip():
            print("--conf expects key=value, got {!r}".format(entry), file=err)
            raise SystemExit(EXIT_USAGE)
        overrides[key.strip()] = value
    return overrides


def _partial(pipeline, stages: Sequence[Any]):
    """The stages a failed run completed, shaped like a normal result."""
    from etl_engine.interpreter.execute import ExecutionResult

    return ExecutionResult(pipeline_name=pipeline.name, status="failed", stages=tuple(stages))


def _print_run_id(manifest: Mapping[str, Any], as_json: bool, err: TextIO) -> None:
    if as_json:
        print(json.dumps(manifest, indent=2, sort_keys=True), file=err)
    else:
        print("run {} failed".format(manifest["runId"]), file=err)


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

    lineage = commands.add_parser(
        "lineage", help="Emit OpenLineage for a pipeline; needs neither Spark nor a run"
    )
    common(lineage)
    lineage.add_argument("--parameters-file", help="runtime parameter values as a JSON object")
    lineage.add_argument(
        "--connections-file",
        help="resolves dataset namespaces; without it they read connection://<name>",
    )
    lineage.add_argument("--namespace", default="etl-engine", help="OpenLineage job namespace")
    lineage.add_argument("--repository", help="repository URL for the source-code facet")
    lineage.add_argument("--commit", help="commit SHA the document was read at")

    run = commands.add_parser("run", help="Fetch, validate, plan, execute and emit a manifest")
    source = run.add_mutually_exclusive_group(required=True)
    source.add_argument("--file", help="pipeline JSON to read from disk")
    source.add_argument("--pipeline", help="pipeline path in the Bitbucket repository")
    run.add_argument("--ref", default="main", help="git ref to resolve to a commit (default main)")
    run.add_argument("--registry", help="transform registry (defaults to the repository copy)")
    run.add_argument("--json", action="store_true", dest="as_json")
    run.add_argument("--parameters-file", help="runtime parameter values as a JSON object")
    run.add_argument("--connections-file", help="connection definitions; mount as a secret")
    run.add_argument("--catalogs-file", help="catalog definitions wired into the session")
    run.add_argument("--manifest-dir", help="directory to write run manifests to")
    run.add_argument("--raaga-context", help="non-secret Raaga execution context JSON")
    run.add_argument(
        "--evidence-out",
        help="Raaga evidence bundle path (default: <runId>.raaga-evidence.json)",
    )
    run.add_argument("--lineage-dir", help="directory to write OpenLineage events to")
    run.add_argument(
        "--lineage-url",
        metavar="URL",
        help=(
            "OpenLineage collector, e.g. http://marquez:5000/api/v1/lineage or "
            "http://datahub-gms:8080/openapi/openlineage/api/v1/lineage"
        ),
    )
    run.add_argument("--lineage-graphql", metavar="URL", help="GraphQL endpoint to upsert edges into")
    run.add_argument("--lineage-mutation", help="file holding the GraphQL mutation to use")
    run.add_argument(
        "--lineage-state",
        help="file recording the last published lineage per job; enables new-version emission",
    )
    run.add_argument(
        "--lineage-when",
        choices=["new-version", "always"],
        default="new-version",
        help="publish only when the lineage graph changed (default), or on every run",
    )
    run.add_argument("--namespace", default="etl-engine", help="OpenLineage job namespace")
    run.add_argument("--repository", help="repository URL for the source-code facet")
    run.add_argument("--master", default="local[*]", help="Spark master (default local[*])")
    run.add_argument(
        "--create-missing-tables",
        action="store_true",
        help="create a target table that does not exist (development only)",
    )
    run.add_argument(
        "--conf",
        action="append",
        metavar="KEY=VALUE",
        help="Spark configuration entry; repeatable",
    )
    run.add_argument(
        "--allocate",
        choices=["auto", "off"],
        default="auto",
        help="size executors from the plan and past runs (default), or leave Spark's defaults",
    )
    run.add_argument(
        "--cluster-budget",
        help="JSON ceiling for the allocator: max executors, cores, memory",
    )
    run.add_argument(
        "--quality-evaluator",
        choices=["native", "deequ"],
        default="native",
        help="how quality rules are evaluated: native (no jar) or deequ",
    )
    run.add_argument(
        "--merge-strategy",
        choices=["merge", "rewrite"],
        default="merge",
        help=(
            "how SCD2 and CDC apply a batch: merge (atomic, needs row-level writes) "
            "or rewrite (portable, replaces the whole table)"
        ),
    )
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
        "lineage": command_lineage,
        "run": command_run,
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
