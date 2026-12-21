"""OpenLineage extraction.

Most lineage tooling reconstructs column lineage by parsing query plans after
the fact, and gets it approximately right. This engine does not have to: a
pipeline *is* a declaration of where every column comes from. A block names its
source and its columns, a join names its inputs and keys, a target names the
dataframe it writes. Tracing an output field back to the source field it was
computed from is a graph walk over data that already exists — so the lineage is
derived, not inferred, and it is available before a run rather than after one.

Two shapes are emitted, both from `schemas/openlineage/` (the vendored spec both
sides validate against):

* a **JobEvent** — the static extract. No run, because the lineage of a pipeline
  is a property of the pipeline, not of any particular execution.
* **RunEvent**s — START when a run begins and COMPLETE/FAIL when it ends, with
  the same inputs and outputs plus run facets.

Dataset naming follows OpenLineage's convention (namespace = the system,
name = the object within it). A pipeline names a *connection*, not a URL, so a
namespace can only be resolved when connections are supplied; without them the
extract says `connection://<name>` rather than inventing a host. A lineage graph
that quietly points at the wrong system is worse than one that admits what it
does not know.
"""

from __future__ import annotations

import re

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from etl_engine.models import (
    BlockSpec,
    DatabaseSource,
    FileSource,
    JoinSpec,
    JoinType,
    PipelineDefinition,
    TableSource,
    TargetSpec,
)

SPEC_VERSION = "2-0-2"
SCHEMA_URL = "https://openlineage.io/spec/{}/OpenLineage.json".format(SPEC_VERSION)
PRODUCER = "https://xogtatech.com/etl-engine"

FACET_SCHEMA = "https://openlineage.io/spec/facets/{version}/{name}.json"

#: A field derived from a specific input field (a projection, a transform).
DIRECT = "DIRECT"
#: A field the input affected without contributing its value (a join key, a
#: filter predicate). OpenLineage's distinction, and a useful one: a masked
#: column and a filtered-on column are not the same dependency.
INDIRECT = "INDIRECT"

#: Joins that contribute only their left input's columns downstream.
LEFT_ONLY_JOINS = frozenset({JoinType.SEMI, JoinType.ANTI, JoinType.PASSTHROUGH})


@dataclass(frozen=True, slots=True)
class DatasetRef:
    """Where a dataset lives, in OpenLineage's namespace/name terms."""

    namespace: str
    name: str

    def to_dict(self) -> dict:
        return {"namespace": self.namespace, "name": self.name}


@dataclass(frozen=True, slots=True)
class FieldOrigin:
    """One input field an output field depends on."""

    dataset: DatasetRef
    field: str
    kind: str = DIRECT
    description: Optional[str] = None

    def to_input_field(self) -> dict:
        record = {
            "namespace": self.dataset.namespace,
            "name": self.dataset.name,
            "field": self.field,
        }
        transformation: Dict[str, Any] = {"type": self.kind}
        if self.description:
            transformation["description"] = self.description
            transformation["subtype"] = "TRANSFORM" if self.kind == DIRECT else "JOIN"
        record["transformations"] = [transformation]
        return record


# --- dataset naming ---------------------------------------------------------


def _split_uri(url: str) -> Tuple[str, str]:
    """Split a location into (namespace, path) the way OpenLineage names them."""
    from urllib.parse import urlsplit

    remainder = url[len("jdbc:"):] if url.startswith("jdbc:") else url
    split = urlsplit(remainder)
    if not split.scheme:
        return "file", remainder.strip("/")
    authority = split.netloc or ""
    namespace = "{}://{}".format(split.scheme, authority) if authority else split.scheme
    return namespace, split.path.strip("/")


def dataset_for_source(
    block: BlockSpec, connections: Optional[Mapping[str, Any]] = None
) -> DatasetRef:
    """Name the dataset a block reads.

    With a resolved connection the namespace is the system the data lives in.
    Without one it is `connection://<name>` — the pipeline genuinely does not
    know the host, and guessing would produce a lineage graph pointing at the
    wrong warehouse.
    """
    source = block.source

    if isinstance(source, TableSource):
        return DatasetRef("{}://{}".format(str(source.kind), source.catalog), source.table)

    connection = (connections or {}).get(source.connection)
    url = getattr(connection, "url", None) if connection is not None else None

    if isinstance(source, DatabaseSource):
        object_name = source.table or "query:{}".format(block.name)
        if not url:
            return DatasetRef("connection://{}".format(source.connection), object_name)
        namespace, database = _split_uri(url)
        return DatasetRef(namespace, "{}.{}".format(database, object_name) if database else object_name)

    if isinstance(source, FileSource):
        url = (getattr(connection, "base_path", "") or url) if connection is not None else None
        if not url:
            return DatasetRef("connection://{}".format(source.connection), source.path.strip("/"))
        namespace, base = _split_uri(url)
        path = "/".join(part for part in (base, source.path.strip("/")) if part)
        return DatasetRef(namespace, path)

    return DatasetRef("unknown", block.name)


def dataset_for_target(target: TargetSpec) -> DatasetRef:
    """Name the dataset a target writes: the catalog, then the table within it."""
    return DatasetRef("{}://{}".format(str(target.format), target.catalog), target.table)


# --- column lineage ---------------------------------------------------------


def _block_origins(block: BlockSpec, dataset: DatasetRef) -> Dict[str, List[FieldOrigin]]:
    """Output column -> the source field it came from, and how."""
    origins: Dict[str, List[FieldOrigin]] = {}
    for column in block.columns:
        if not column.keep:
            continue
        description = None
        if column.transform is not None:
            arguments = ", ".join(
                str(argument.value) for argument in column.transform.arguments
            )
            description = "{}({}{})".format(
                column.transform.function, column.name, ", " + arguments if arguments else ""
            )
        origins[column.output_name] = [
            FieldOrigin(dataset, column.name, DIRECT, description)
        ]
    return origins


def _join_origins(
    join: JoinSpec,
    upstream: Mapping[str, Dict[str, List[FieldOrigin]]],
) -> Dict[str, List[FieldOrigin]]:
    """Compose the origins of a join's inputs into the join's own outputs."""
    left = upstream.get(join.left, {})
    right = upstream.get(join.right, {}) if join.right else {}
    keys = set(join.using)

    origins: Dict[str, List[FieldOrigin]] = {}
    for name, sources in left.items():
        origins[name] = list(sources)

    if join.type not in LEFT_ONLY_JOINS:
        for name, sources in right.items():
            if name in keys:
                # A join key is one output column fed by both sides; both are
                # real origins of the value.
                origins.setdefault(name, []).extend(sources)
            elif name not in origins:
                origins[name] = list(sources)

    if join.is_aggregating:
        return _grouped_origins(join, origins)
    return origins


def _grouped_origins(
    join: JoinSpec,
    produced: Mapping[str, List[FieldOrigin]],
) -> Dict[str, List[FieldOrigin]]:
    """Re-key a grouped node's origins onto the columns it actually outputs.

    Without this the facet would claim `amount` is an output of a node that
    emits `sum_amount`, and every column-level impact query would miss the
    rename. A group key keeps its own origins; an aggregate's output carries the
    origins of the column it reduced.
    """
    origins: Dict[str, List[FieldOrigin]] = {}
    for key in join.group_by:
        origins[key] = list(produced.get(key, ()))
    for aggregate in join.aggregates:
        origins.setdefault(aggregate.output_name, []).extend(
            FieldOrigin(
                origin.dataset,
                origin.field,
                origin.kind,
                "{}({})".format(aggregate.function, aggregate.column),
            )
            for origin in produced.get(aggregate.column, ())
        )
    return origins


def _join_influences(
    join: JoinSpec,
    upstream: Mapping[str, Dict[str, List[FieldOrigin]]],
) -> List[FieldOrigin]:
    """Fields that shaped the dataset without contributing a value.

    Join keys and post-join filters decide which rows survive. OpenLineage calls
    that an INDIRECT dependency and keeps it separate from the values, which is
    the distinction an impact analysis actually needs.
    """
    influences: List[FieldOrigin] = []
    for side in join.inputs:
        for key in join.using:
            for origin in upstream.get(side, {}).get(key, ()):
                influences.append(
                    FieldOrigin(
                        origin.dataset,
                        origin.field,
                        INDIRECT,
                        "{} join on {}".format(str(join.type), key),
                    )
                )

    # A passthrough has no keys, and its predicates are the only thing deciding
    # which rows survive — the same INDIRECT relationship a join key has, and
    # the one an impact analysis wants when it asks why rows went missing.
    if join.is_passthrough and join.filters:
        for name, sources in upstream.get(join.left, {}).items():
            if not any(_mentions(condition, name) for condition in join.filters):
                continue
            for origin in sources:
                influences.append(
                    FieldOrigin(origin.dataset, origin.field, INDIRECT, "filter predicate")
                )

    # A group key decides which rows are combined into one, which is the same
    # shape of dependency a join key has: it shaped every aggregate in the row
    # without contributing a value to it.
    for side in join.inputs:
        for key in join.group_by:
            for origin in upstream.get(side, {}).get(key, ()):
                influences.append(
                    FieldOrigin(origin.dataset, origin.field, INDIRECT, "group by {}".format(key))
                )

    # `having` decides which groups survive, so it reads the node's own output
    # names — the only predicates in the contract that do.
    if join.having:
        for name, sources in upstream.get(join.name, {}).items():
            if not any(_mentions(condition, name) for condition in join.having):
                continue
            for origin in sources:
                influences.append(
                    FieldOrigin(origin.dataset, origin.field, INDIRECT, "having predicate")
                )
    return influences


def _mentions(condition: str, column: str) -> bool:
    """Whether a predicate names this column.

    Deliberately a word match rather than SQL parsing: lineage is derived
    without a Spark session, and an over-broad INDIRECT edge is a far smaller
    problem than a missing one.
    """
    return re.search(r"\b{}\b".format(re.escape(column)), condition) is not None


def column_origins(
    pipeline: PipelineDefinition,
    connections: Optional[Mapping[str, Any]] = None,
) -> Tuple[Dict[str, Dict[str, List[FieldOrigin]]], Dict[str, List[FieldOrigin]]]:
    """Resolve every dataframe's output columns back to source fields.

    Returns `(origins, influences)` keyed by dataframe name. Joins are resolved
    in dependency order, so a join of joins composes rather than stopping at the
    intermediate dataframe — an intermediate is not a dataset anyone can query,
    and lineage that stops there answers no question worth asking.
    """
    origins: Dict[str, Dict[str, List[FieldOrigin]]] = {}
    influences: Dict[str, List[FieldOrigin]] = {}

    for block in pipeline.blocks:
        origins[block.name] = _block_origins(block, dataset_for_source(block, connections))

    remaining = list(pipeline.joins)
    # Array order is presentation order, so resolve whatever is ready until
    # nothing moves; a cycle is the validator's problem, not this module's.
    while remaining:
        progressed = False
        for join in list(remaining):
            if any(name not in origins for name in join.inputs):
                continue
            origins[join.name] = _join_origins(join, origins)
            inherited = [
                origin for name in join.inputs for origin in influences.get(name, [])
            ]
            influences[join.name] = inherited + _join_influences(join, origins)
            remaining.remove(join)
            progressed = True
        if not progressed:
            break

    return origins, influences


# --- facets -----------------------------------------------------------------


def _facet(name: str, version: str, body: Mapping[str, Any]) -> dict:
    return {"_producer": PRODUCER, "_schemaURL": FACET_SCHEMA.format(version=version, name=name), **body}


def schema_facet(fields: Sequence[Tuple[str, str]]) -> dict:
    return _facet(
        "SchemaDatasetFacet",
        "1-1-1",
        {"fields": [{"name": name, "type": data_type} for name, data_type in fields]},
    )


def column_lineage_facet(
    fields: Mapping[str, Sequence[FieldOrigin]],
    dataset_level: Sequence[FieldOrigin] = (),
) -> dict:
    body: Dict[str, Any] = {
        "fields": {
            name: {"inputFields": [origin.to_input_field() for origin in sources]}
            for name, sources in sorted(fields.items())
            if sources
        }
    }
    if dataset_level:
        body["dataset"] = [origin.to_input_field() for origin in dataset_level]
    return _facet("ColumnLineageDatasetFacet", "1-2-0", body)


def source_code_location_facet(repository: str, path: str, commit_sha: str) -> dict:
    return _facet(
        "SourceCodeLocationJobFacet",
        "1-0-1",
        {"type": "git", "url": repository, "path": path, "version": commit_sha},
    )


def documentation_facet(description: str) -> dict:
    return _facet("DocumentationJobFacet", "1-0-1", {"description": description})


def job_type_facet() -> dict:
    return _facet(
        "JobTypeJobFacet",
        "2-0-3",
        {"processingType": "BATCH", "integration": "SPARK", "jobType": "JOB"},
    )


def error_facet(message: str) -> dict:
    return _facet(
        "ErrorMessageRunFacet", "1-0-0", {"message": message, "programmingLanguage": "PYTHON"}
    )


# --- events -----------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class LineageContext:
    """What identifies the job, beyond the pipeline document itself."""

    namespace: str = "etl-engine"
    repository: Optional[str] = None
    path: Optional[str] = None
    commit_sha: Optional[str] = None
    connections: Mapping[str, Any] = field(default_factory=dict)


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def _job(pipeline: PipelineDefinition, context: LineageContext) -> dict:
    facets: Dict[str, Any] = {"jobType": job_type_facet()}
    if pipeline.description:
        facets["documentation"] = documentation_facet(pipeline.description)
    if context.repository and context.commit_sha:
        # The pipeline is pinned to a commit for the run's lifetime (§6.1), so
        # the lineage can say exactly which definition produced it.
        facets["sourceCodeLocation"] = source_code_location_facet(
            context.repository, context.path or "", context.commit_sha
        )
    return {"namespace": context.namespace, "name": pipeline.name, "facets": facets}


def _inputs(pipeline: PipelineDefinition, context: LineageContext) -> List[dict]:
    inputs = []
    for block in pipeline.blocks:
        dataset = dataset_for_source(block, context.connections)
        facets: Dict[str, Any] = {}
        if block.columns:
            facets["schema"] = schema_facet(
                [(column.name, column.data_type) for column in block.columns]
            )
        inputs.append({**dataset.to_dict(), "facets": facets})
    return inputs


def _outputs(
    pipeline: PipelineDefinition,
    context: LineageContext,
    skipped: Sequence[int] = (),
) -> List[dict]:
    """Output datasets, minus any a guard ruled out.

    `skipped` holds target indices that did not run. A run event that claimed an
    edge into a table nothing was written to would put a false relationship into
    a catalog everyone downstream trusts — worse than an absent edge, because
    nobody goes looking for a lineage entry that is already there (ADR 0006).
    """
    origins, influences = column_origins(pipeline, context.connections)
    outputs = []
    for index, target in enumerate(pipeline.targets):
        if index in set(skipped):
            continue
        dataset = dataset_for_target(target)
        fields = origins.get(target.block, {})
        facets: Dict[str, Any] = {
            "columnLineage": column_lineage_facet(fields, influences.get(target.block, ()))
        }
        if fields:
            facets["schema"] = schema_facet([(name, "") for name in sorted(fields)])
        outputs.append({
            **dataset.to_dict(),
            "facets": facets,
            "outputFacets": {},
        })
        if target.quality is not None:
            dead_letter = target.quality.dead_letter
            outputs.append({
                "namespace": "{}://{}".format(dead_letter.format, dead_letter.catalog),
                "name": dead_letter.table,
                "facets": facets,
                "outputFacets": {},
            })
    return outputs


def job_event(pipeline: PipelineDefinition, context: Optional[LineageContext] = None) -> dict:
    """The static extract: what this pipeline reads, writes, and how columns map.

    A JobEvent carries no run, which is the honest shape for lineage derived
    from a definition — it is true of the pipeline whether or not it has ever
    executed.
    """
    context = context or LineageContext()
    return {
        "eventTime": _now(),
        "producer": PRODUCER,
        "schemaURL": "{}#/$defs/JobEvent".format(SCHEMA_URL),
        "job": _job(pipeline, context),
        "inputs": _inputs(pipeline, context),
        "outputs": _outputs(pipeline, context),
    }


def run_event(
    pipeline: PipelineDefinition,
    run_id: str,
    event_type: str,
    context: Optional[LineageContext] = None,
    error: Optional[str] = None,
    event_time: Optional[str] = None,
    skipped_targets: Sequence[int] = (),
) -> dict:
    """A run's lineage: the same graph, attached to one execution.

    `skipped_targets` names the targets a guard ruled out, which this run
    therefore did not write.
    """
    context = context or LineageContext()
    facets: Dict[str, Any] = {}
    if error:
        facets["errorMessage"] = error_facet(error)

    return {
        "eventTime": event_time or _now(),
        "producer": PRODUCER,
        "schemaURL": "{}#/$defs/RunEvent".format(SCHEMA_URL),
        "eventType": event_type,
        "run": {"runId": run_id, "facets": facets},
        "job": _job(pipeline, context),
        "inputs": _inputs(pipeline, context),
        "outputs": _outputs(pipeline, context, skipped_targets),
    }


def events_for_manifest(
    pipeline: PipelineDefinition,
    manifest: Mapping[str, Any],
    context: Optional[LineageContext] = None,
) -> List[dict]:
    """START and COMPLETE/FAIL for a finished run, from its manifest.

    Derived from the manifest rather than emitted inline so a run that is
    replayed, or whose manifest is re-ingested, produces the same lineage — the
    manifest is the record of what happened, and lineage should agree with it.
    """
    # The manifest knows the commit and path the run actually read; the caller
    # knows the namespace and repository. Neither alone is enough, so they are
    # merged rather than one replacing the other.
    supplied = context or LineageContext()
    recorded = manifest.get("pipeline", {})
    context = LineageContext(
        namespace=supplied.namespace,
        repository=supplied.repository,
        path=supplied.path or recorded.get("path"),
        commit_sha=supplied.commit_sha or recorded.get("commitSha"),
        connections=supplied.connections,
    )
    run_id = str(manifest["runId"])
    status = manifest.get("status")
    terminal = {"succeeded": "COMPLETE", "failed": "FAIL", "cancelled": "ABORT"}

    # One record per declared target, in declaration order, so position is the
    # link back to the definition.
    skipped = tuple(
        index
        for index, record in enumerate(manifest.get("targets") or ())
        if record.get("status") == "skipped"
    )

    # START claims the whole graph: at that point nothing has been ruled out
    # that the planner did not already know, and a guard may still skip a target
    # later. The terminal event carries what actually happened.
    events = [
        run_event(pipeline, run_id, "START", context, event_time=manifest.get("startedAt"))
    ]
    if status in terminal:
        error = (manifest.get("error") or {}).get("message") if status == "failed" else None
        events.append(
            run_event(
                pipeline,
                run_id,
                terminal[status],
                context,
                error=error,
                event_time=manifest.get("finishedAt"),
                skipped_targets=skipped,
            )
        )
    return events
