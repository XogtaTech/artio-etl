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

from etl_engine.errors import ParseError, PipelineValidationError, SemanticValidationError, ValidationError
from etl_engine.fetcher.bitbucket import parse_json_strict
from etl_engine.interpreter.plan import build_plan
from etl_engine.interpreter.render import render_plan_json, render_plan_text
from etl_engine.models import parse_pipeline
from etl_engine.parameters import ParameterError, parse_parameters
from etl_engine.lineage_sinks import DEFAULT_MUTATION as DEFAULT_LINEAGE_MUTATION
from etl_engine.repository import load_default_registry
from etl_engine.validation.schema import structural_errors
from etl_engine.validation.semantic import validate_semantics

EXIT_OK = 0
EXIT_INVALID = 1
EXIT_USAGE = 2


#: Bearer token for a lineage endpoint. From the environment, never a flag: a
#: credential on a command line lands in shell history and process listings.
LINEAGE_TOKEN_VARIABLE = "ETL_ENGINE_LINEAGE_TOKEN"


def _load_registry(explicit: Optional[str]) -> Mapping[str, Any]:
    """The `--registry` file, else the repository's Spark registry (see repository.py)."""
    if explicit:
        return json.loads(Path(explicit).read_text(encoding="utf-8"))
    return load_default_registry()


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

    registry = _load_registry(arguments.registry)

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


_NO_CATALOGS = object()


def _read_catalogs(arguments, err: TextIO):
    """The catalogs file's entries, checked strictly (etl_engine.catalogs), {}
    when none is given, or _NO_CATALOGS when the file is refused. A file that
    cannot be read or parsed is an error, never taken for no catalogs."""
    from etl_engine import catalogs

    path = getattr(arguments, "catalogs_file", None)
    if not path:
        return {}
    document = _read_json(Path(path), err)
    try:
        return catalogs.entries(document)
    except SemanticValidationError as invalid:
        _report(_in_file(invalid.errors, path), arguments.as_json, err, "catalogs")
        return _NO_CATALOGS


def _in_file(errors: Sequence[ValidationError], path: str) -> List[ValidationError]:
    """The errors, each naming the file it was found in."""
    return [
        ValidationError(error.code, error.path, "{}: {}".format(path, error.message),
                        dict(error.details, file=path))
        for error in errors
    ]


_NO_CONNECTIONS = object()


def _read_connections(arguments, err: TextIO):
    """The connections file's entries, read strictly
    (etl_engine.sources.connections), {} when none is given, or
    _NO_CONNECTIONS when the file is refused, naming the file and the key."""
    from etl_engine.sources import parse_connections

    path = getattr(arguments, "connections_file", None)
    if not path:
        return {}
    try:
        return parse_connections(_read_json(Path(path), err), source=str(path))
    except SemanticValidationError as invalid:
        _report(invalid.errors, arguments.as_json, err, "connections")
        return _NO_CONNECTIONS


def _check_egress(arguments, pipeline, catalog_entries, err: TextIO):
    """Egress in reverse (etl_engine.egress): the decisions, or None when refused.

    Read from the catalogs file as written; nothing is resolved and no session
    exists yet, so a refusal comes before any vault is asked for anything.
    """
    from etl_engine import egress

    if not egress.reveals(pipeline):
        return []
    try:
        return egress.check(pipeline, catalog_entries, egress.run_egress(getattr(arguments, "egress", None)))
    except egress.EgressError as refused:
        _report([refused.as_validation_error()], arguments.as_json, err, "egress")
        return None


def command_validate(arguments, out: TextIO, err: TextIO) -> int:
    result = _load_and_validate(arguments, out, err)
    if result is None:
        return EXIT_INVALID
    pipeline, _ = result
    catalog_entries = _read_catalogs(arguments, err)
    if catalog_entries is _NO_CATALOGS:
        return EXIT_INVALID
    decisions = _check_egress(arguments, pipeline, catalog_entries, err)
    if decisions is None:
        return EXIT_INVALID
    if arguments.as_json:
        report = {"valid": True, "pipeline": pipeline.name}
        if decisions:
            report["egress"] = [
                dict({"path": d.path, "destination": d.destination, "policy": d.policy, "source": d.source},
                     **({"decidedBy": [str(u) for u in d.decided_by]} if d.decided_by else {}))
                for d in decisions
            ]
        print(json.dumps(report, indent=2, sort_keys=True), file=out)
    else:
        print("{} is valid".format(pipeline.name), file=out)
        for decision in decisions:
            print("  egress: {}: {} ({})".format(decision.destination, decision.policy, decision.source), file=out)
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


def _build_cost_report(arguments, out: TextIO, err: TextIO):
    result = _load_and_validate(arguments, out, err)
    if result is None:
        return None
    pipeline, _ = result

    try:
        plan = build_plan(pipeline)
    except PipelineValidationError as failure:
        _report(failure.errors, arguments.as_json, err, "plan errors")
        return None

    from etl_engine.allocation import ClusterBudget, allocate, history_from_manifests
    from etl_engine.cost import estimate_cost, pricing_from_document

    budget = ClusterBudget()
    if arguments.cluster_budget:
        budget = ClusterBudget.parse(_read_json(Path(arguments.cluster_budget), err))
    history = history_from_manifests(
        Path(arguments.history_dir) if arguments.history_dir else None,
        pipeline.name,
    )
    allocation = allocate(plan, pipeline, budget, history)
    try:
        pricing = pricing_from_document(_read_json(Path(arguments.pricing_file), err))
        return estimate_cost(plan, pipeline, allocation, pricing, history)
    except ValueError as failure:
        print("invalid cost configuration: {}".format(failure), file=err)
        raise SystemExit(EXIT_USAGE)


def command_cost_estimate(arguments, out: TextIO, err: TextIO) -> int:
    """Estimate scan, shuffle, runtime, and cost before execution."""
    report = _build_cost_report(arguments, out, err)
    if report is None:
        return EXIT_INVALID
    if arguments.as_json:
        print(json.dumps(report.to_dict(), indent=2, sort_keys=True), file=out)
    else:
        print("{} cost estimate ({}, {} bytes scanned, {} bytes shuffled):".format(
            report.pipeline, report.confidence.lower(), report.bytes_scanned, report.shuffle_bytes
        ), file=out)
        for estimate in report.environments:
            print("  {}: ${:.2f}/run".format(
                estimate.environment, estimate.estimated_usd
            ), file=out)
        for assumption in report.assumptions:
            print("  assumption: {}".format(assumption), file=out)
    return EXIT_OK


def command_cost_gate(arguments, out: TextIO, err: TextIO) -> int:
    """Fail CI when estimated run cost violates preventive policy."""
    report = _build_cost_report(arguments, out, err)
    if report is None:
        return EXIT_INVALID

    from etl_engine.cost import CostGatePolicy, evaluate_cost_gate

    gate = evaluate_cost_gate(
        report,
        arguments.environment,
        CostGatePolicy(
            max_cost_per_run_usd=arguments.max_cost_per_run,
            max_increase_percent=arguments.max_increase_percent,
            max_increase_usd=arguments.max_increase_usd,
        ),
        baseline_usd=arguments.baseline_cost,
    )
    if arguments.as_json:
        print(json.dumps(gate.to_dict(), indent=2, sort_keys=True), file=out)
    elif gate.passed:
        print("cost gate passed: {} estimated at ${:.2f}/run".format(
            gate.environment, gate.proposed_usd
        ), file=out)
    else:
        print("cost gate failed:", file=err)
        for reason in gate.reasons:
            print("  {}".format(reason), file=err)
    return EXIT_OK if gate.passed else EXIT_INVALID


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

    registry = _load_registry(arguments.registry)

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


def command_scaffold_fixtures(arguments, out: TextIO, err: TextIO) -> int:
    """Generate a local fixture skeleton without Spark or network access."""
    result = _load_and_validate(arguments, out, err)
    if result is None:
        return EXIT_INVALID
    pipeline, _ = result

    from etl_engine.fixture_scaffold import FixtureScaffoldError, scaffold_fixtures

    try:
        written = scaffold_fixtures(
            pipeline,
            Path(arguments.output_dir),
            force=arguments.force,
        )
    except (FixtureScaffoldError, OSError) as failure:
        print("fixtures not scaffolded: {}".format(failure), file=err)
        return EXIT_USAGE
    if arguments.as_json:
        print(json.dumps({"pipeline": pipeline.name, "files": [str(path) for path in written]}, indent=2, sort_keys=True), file=out)
    else:
        print("{} fixture files written to {}".format(len(written), arguments.output_dir), file=out)
        print(
            "next: etl-engine dry-run --file {} --fixtures {}".format(
                arguments.file, arguments.output_dir
            ),
            file=out,
        )
    return EXIT_OK


def command_skew_report(arguments, out: TextIO, err: TextIO) -> int:
    """Diagnose task and shuffle skew from a completed Spark event log."""
    from etl_engine.skew import SkewReportError, analyze_event_log

    try:
        report = analyze_event_log(Path(arguments.event_log))
    except (SkewReportError, ValueError) as failure:
        print("skew report not generated: {}".format(failure), file=err)
        return EXIT_USAGE

    if arguments.as_json:
        print(json.dumps(report, indent=2, sort_keys=True), file=out)
        return EXIT_OK

    findings = report["skewedStages"]
    print(
        "skew report: {} of {} analyzed stages flagged".format(
            len(findings), report["stagesAnalyzed"]
        ),
        file=out,
    )
    for finding in findings:
        print(
            "  stage {}.{} {}: {}".format(
                finding["stageId"],
                finding["stageAttemptId"],
                finding["name"],
                ", ".join(finding["signals"]),
            ),
            file=out,
        )
        print(
            "    task duration max/median: {:.2f}x; shuffle read max/median: {:.2f}x".format(
                finding["durationMs"]["maxToMedianRatio"],
                finding["shuffleReadBytes"]["maxToMedianRatio"],
            ),
            file=out,
        )
        for hint in finding["hints"]:
            print("    hint: {}".format(hint), file=out)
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

    connections = _read_connections(arguments, err)
    if connections is _NO_CONNECTIONS:
        return EXIT_INVALID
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
    from etl_engine.sources import build_source_registry
    from etl_engine.sources.connections import MappingConnectionResolver
    from etl_engine.session import build_session, load_catalogs
    from etl_engine.targets import build_target_writer
    from etl_engine.targets.cdc import FileWatermarkStore

    artio_orchestra_context = _load_artio_orchestra_context(arguments, err)
    if getattr(arguments, "evidence_out", None) and artio_orchestra_context is None:
        print("--evidence-out requires --artio-orchestra-context", file=err)
        return EXIT_USAGE

    document, commit_sha = _load_document(arguments, err)
    artifacts = getattr(arguments, "artifacts", {})

    structural = structural_errors(document)
    if structural:
        _report(structural, arguments.as_json, err, "structural errors")
        return EXIT_INVALID

    pipeline = parse_pipeline(document)
    registry = _load_registry(arguments.registry)

    supplied = dict(
        _read_json(Path(arguments.parameters_file), err) if arguments.parameters_file else {}
    )
    backfill = _prepare_backfill(arguments, pipeline.name, commit_sha, supplied, err)
    try:
        parameters = parse_parameters(pipeline.parameters, supplied)
    except ParameterError as failure:
        _report(failure.errors, arguments.as_json, err, "parameter errors")
        return EXIT_INVALID

    report = validate_semantics(pipeline, registry=registry, runtime_parameters=supplied)
    if not report.ok:
        _report(report.errors, arguments.as_json, err, "semantic errors")
        return EXIT_INVALID

    # Before the session, and so before any vault is asked for anything: a
    # revealed column bound for a table whose catalog is not stated on
    # premises refuses the run.
    catalog_entries = _read_catalogs(arguments, err)
    if catalog_entries is _NO_CATALOGS:
        return EXIT_INVALID
    resolved_connections = _read_connections(arguments, err)
    if resolved_connections is _NO_CONNECTIONS:
        return EXIT_INVALID
    if _check_egress(arguments, pipeline, catalog_entries, err) is None:
        return EXIT_INVALID
    # A catalog whose server is not verified is its owner's choice: warned
    # here and recorded in the manifest (catalogTls).
    from etl_engine.catalogs import unverified as unverified_catalogs

    catalog_tls = unverified_catalogs(catalog_entries)
    for entry in catalog_tls:
        print("warning: {}".format(entry["note"]), file=err)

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
    recorder.catalog_tls = catalog_tls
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
    if backfill is not None and not _gate_backfill_cost(
        arguments, plan, pipeline, allocation, backfill.identity, err
    ):
        return EXIT_INVALID
    recorder.start()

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
                parameters=parameters,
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
        _write_artio_orchestra_evidence(
            arguments, artio_orchestra_context, pipeline, manifest, resolved_connections, err
        )
        _report(failure.errors, arguments.as_json, err, "run errors")
        _print_run_id(manifest, arguments.as_json, err)
        return EXIT_INVALID
    except Exception as failure:  # noqa: BLE001 - recorded, then reported as exit 1
        manifest = recorder.failed(failure, _partial(pipeline, progress))
        _run_lineage(arguments, pipeline, manifest, err, resolved_connections)
        _write_artio_orchestra_evidence(
            arguments, artio_orchestra_context, pipeline, manifest, resolved_connections, err
        )
        print("run failed: {}".format(manifest["error"]["message"]), file=err)
        _print_run_id(manifest, arguments.as_json, err)
        return EXIT_INVALID
    finally:
        spark.stop()

    manifest = recorder.succeeded(execution)
    _run_lineage(arguments, pipeline, manifest, err, resolved_connections)
    if not _write_artio_orchestra_evidence(
        arguments, artio_orchestra_context, pipeline, manifest, resolved_connections, err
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


def _load_artio_orchestra_context(arguments, err: TextIO):
    path = getattr(arguments, "artio_orchestra_context", None)
    if not path:
        return None

    from etl_engine.governance import load_context

    try:
        return load_context(Path(path))
    except ValueError as failure:
        print(str(failure), file=err)
        raise SystemExit(EXIT_USAGE)


def _write_artio_orchestra_evidence(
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
        evidence_path = directory / "{}.artio-orchestra-evidence.json".format(manifest["runId"])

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
        print("Artio Orchestra evidence not written: {}".format(failure), file=err)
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


def _prepare_backfill(arguments, pipeline_name, commit_sha, supplied, err: TextIO):
    values = (
        getattr(arguments, "backfill_start", None),
        getattr(arguments, "backfill_end", None),
        getattr(arguments, "backfill_start_parameter", None),
        getattr(arguments, "backfill_end_parameter", None),
        getattr(arguments, "backfill_pricing_file", None),
        getattr(arguments, "backfill_environment", None),
        getattr(arguments, "backfill_max_cost", None),
    )
    if not any(value is not None for value in values):
        return None
    if not all(value is not None for value in values):
        print(
            "backfill requires start, end, parameter names, pricing, environment, and max cost",
            file=err,
        )
        raise SystemExit(EXIT_USAGE)

    from etl_engine.backfill import BackfillRequest

    try:
        request = BackfillRequest.parse(
            pipeline_name,
            commit_sha,
            arguments.backfill_start,
            arguments.backfill_end,
            arguments.backfill_max_hours,
        )
        injected = request.parameters(
            arguments.backfill_start_parameter, arguments.backfill_end_parameter
        )
    except ValueError as failure:
        print("invalid backfill: {}".format(failure), file=err)
        raise SystemExit(EXIT_USAGE)
    conflicts = sorted(set(injected).intersection(supplied))
    if conflicts:
        print(
            "backfill parameters must not also appear in --parameters-file: {}".format(
                ", ".join(conflicts)
            ),
            file=err,
        )
        raise SystemExit(EXIT_USAGE)
    supplied.update(injected)
    print("backfill identity: {}".format(request.identity), file=err)
    return request


def _gate_backfill_cost(arguments, plan, pipeline, allocation, identity, err: TextIO) -> bool:
    from etl_engine.cost import CostGatePolicy, estimate_cost, evaluate_cost_gate, pricing_from_document

    if allocation is None:
        print("backfill requires --allocate auto for its pre-launch cost estimate", file=err)
        raise SystemExit(EXIT_USAGE)
    try:
        pricing = pricing_from_document(
            _read_json(Path(arguments.backfill_pricing_file), err)
        )
        estimate = estimate_cost(plan, pipeline, allocation, pricing, allocation.history)
        gate = evaluate_cost_gate(
            estimate,
            arguments.backfill_environment,
            CostGatePolicy(max_cost_per_run_usd=arguments.backfill_max_cost),
        )
    except (KeyError, ValueError) as failure:
        print("invalid backfill cost configuration: {}".format(failure), file=err)
        raise SystemExit(EXIT_USAGE)
    print(
        "backfill estimate {}: ${:.2f} in {} ({})".format(
            identity, gate.proposed_usd, gate.environment, estimate.confidence.lower()
        ),
        file=err,
    )
    if gate.passed:
        return True
    for reason in gate.reasons:
        print("  {}".format(reason), file=err)
    return False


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


EGRESS_HELP = (
    "the run's egress policy, protected or permitted (default $ARTIO_EGRESS). It can only tighten: "
    "protected refuses every revealed column whatever the catalog's entry states; permitted changes nothing"
)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="etl-engine", description="Validate and plan pipelines")
    commands = parser.add_subparsers(dest="command", required=True)

    def common(subparser) -> None:
        subparser.add_argument("--file", required=True, help="pipeline JSON to read")
        subparser.add_argument("--registry", help="transform registry (defaults to schemas/transform-registry.spark.json plus the contract aggregates)")
        subparser.add_argument("--json", action="store_true", dest="as_json")

    validate = commands.add_parser("validate", help="Structural, semantic and registry checks")
    common(validate)
    validate.add_argument("--parameters-file", help="runtime parameter values as a JSON object")
    validate.add_argument(
        "--catalogs-file",
        help="catalog definitions; a revealed column goes only to a table whose catalog states egress permitted",
    )
    validate.add_argument("--egress", help=EGRESS_HELP)

    plan = commands.add_parser("plan", help="Validate, then print the execution plan")
    common(plan)
    plan.add_argument("--parameters-file", help="runtime parameter values as a JSON object")
    plan.add_argument("--commit", help="commit SHA to record in the plan")

    def cost_common(subparser) -> None:
        common(subparser)
        subparser.add_argument("--pricing-file", required=True, help="environment rates JSON")
        subparser.add_argument("--history-dir", help="successful run manifests for measured sizing")
        subparser.add_argument("--cluster-budget", help="JSON ceiling for executors, cores, and memory")

    cost_estimate = commands.add_parser(
        "cost-estimate", help="Estimate bytes scanned, shuffle volume, and cost per run"
    )
    cost_common(cost_estimate)

    cost_gate = commands.add_parser(
        "cost-gate", help="Fail when an estimated run violates cost policy"
    )
    cost_common(cost_gate)
    cost_gate.add_argument("--environment", required=True, help="pricing environment to gate")
    cost_gate.add_argument("--max-cost-per-run", required=True, type=float)
    cost_gate.add_argument("--baseline-cost", type=float)
    cost_gate.add_argument("--max-increase-percent", type=float, default=20.0)
    cost_gate.add_argument("--max-increase-usd", type=float, default=50.0)

    dry = commands.add_parser("dry-run", help="Analyse against a fixture bundle; writes nothing")
    common(dry)
    dry.add_argument("--fixtures", required=True, help="fixture bundle directory")
    dry.add_argument("--parameters-file", help="runtime parameter values as a JSON object")
    dry.add_argument("--master", default="local[*]", help="Spark master (default local[*])")

    scaffold = commands.add_parser(
        "scaffold-fixtures",
        help="Generate local dry-run fixture schemas and empty row files",
    )
    common(scaffold)
    scaffold.add_argument("--parameters-file", help="runtime parameter values as a JSON object")
    scaffold.add_argument("--output-dir", required=True, help="fixture bundle directory")
    scaffold.add_argument("--force", action="store_true", help="replace existing fixture files")

    skew = commands.add_parser(
        "skew-report",
        help="Identify skewed Spark stages and print remediation hints",
    )
    skew.add_argument(
        "--event-log",
        required=True,
        help="uncompressed Spark event-log file or directory",
    )
    skew.add_argument("--json", action="store_true", dest="as_json")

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
    run.add_argument("--registry", help="transform registry (defaults to schemas/transform-registry.spark.json plus the contract aggregates)")
    run.add_argument("--json", action="store_true", dest="as_json")
    run.add_argument("--parameters-file", help="runtime parameter values as a JSON object")
    run.add_argument("--connections-file", help="connection definitions; mount as a secret")
    run.add_argument("--catalogs-file", help="catalog definitions wired into the session")
    run.add_argument("--egress", help=EGRESS_HELP)
    run.add_argument("--manifest-dir", help="directory to write run manifests to")
    run.add_argument("--artio-orchestra-context", help="non-secret Artio Orchestra execution context JSON")
    run.add_argument(
        "--evidence-out",
        help="Artio Orchestra evidence bundle path (default: <runId>.artio-orchestra-evidence.json)",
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
    run.add_argument("--backfill-start", help="inclusive ISO-8601 backfill boundary")
    run.add_argument("--backfill-end", help="exclusive ISO-8601 backfill boundary")
    run.add_argument("--backfill-start-parameter", help="pipeline timestamp parameter for start")
    run.add_argument("--backfill-end-parameter", help="pipeline timestamp parameter for end")
    run.add_argument(
        "--backfill-max-hours",
        type=float,
        default=168.0,
        help="maximum permitted window duration (default 168 hours)",
    )
    run.add_argument("--backfill-pricing-file", help="environment rates for pre-launch estimate")
    run.add_argument("--backfill-environment", help="pricing environment to gate")
    run.add_argument("--backfill-max-cost", type=float, help="maximum estimated USD for the run")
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
        "cost-estimate": command_cost_estimate,
        "cost-gate": command_cost_gate,
        "dry-run": command_dry_run,
        "scaffold-fixtures": command_scaffold_fixtures,
        "skew-report": command_skew_report,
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
