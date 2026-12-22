"""Where lineage goes, and how often it is sent.

Two problems this module exists to solve, both about duplication.

**When to emit.** A pipeline's lineage is a property of its definition, so
emitting it on every run republishes the same graph nightly. What matters is the
first run of a *new version* — the first production run, and every run after a
change. "Changed" is judged on a fingerprint of the lineage graph itself, not of
the document: editing a description does not move an edge, and a lineage
consumer should not be woken for it.

**What to send.** A graph store wants edges, and wants the same edge twice to be
one edge. So a lineage event is normalised into edges with deterministic IDs —
`hash(job, source field, target field, dependency)` — which makes a re-send an
upsert rather than a duplicate. A join key that reaches an output from two
inputs is two edges, correctly, and stays two however many times it is sent.

Emission never fails a run. A lineage collector being down is not a data
problem, and a pipeline that stopped writing because a graph store was
unreachable would be a worse system than one with a gap in its lineage.
"""

from __future__ import annotations

import hashlib
import json
import urllib.parse
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, List, Mapping, Optional, Protocol, Sequence, Tuple

from etl_engine.lineage import DIRECT, INDIRECT

#: Emit only when the lineage graph differs from what was last sent.
ON_CHANGE = "new-version"
#: Emit for every run.
ALWAYS = "always"
EMISSION_POLICIES = (ON_CHANGE, ALWAYS)


def require_policy(policy: str) -> str:
    if policy not in EMISSION_POLICIES:
        raise ValueError(
            "unknown lineage policy {!r}; expected one of {}".format(
                policy, ", ".join(EMISSION_POLICIES)
            )
        )
    return policy


# --- fingerprint ------------------------------------------------------------


def _dataset_shape(dataset: Mapping[str, Any]) -> Any:
    """The parts of a dataset that constitute lineage, in a stable order."""
    lineage = dataset.get("facets", {}).get("columnLineage", {})
    fields = {
        name: sorted(
            (
                entry.get("namespace"),
                entry.get("name"),
                entry.get("field"),
                (entry.get("transformations") or [{}])[0].get("type"),
                (entry.get("transformations") or [{}])[0].get("description"),
            )
            for entry in body.get("inputFields", ())
        )
        for name, body in sorted(lineage.get("fields", {}).items())
    }
    return [dataset.get("namespace"), dataset.get("name"), fields]


def fingerprint(event: Mapping[str, Any]) -> str:
    """A stable digest of the lineage graph.

    Deliberately blind to `eventTime`, `producer`, the run, and the job's
    documentation: none of those move an edge. Two runs of an unchanged
    pipeline fingerprint identically; changing a column's transform does not.
    """
    shape = {
        "job": [event.get("job", {}).get("namespace"), event.get("job", {}).get("name")],
        "inputs": [_dataset_shape(dataset) for dataset in event.get("inputs", ())],
        "outputs": [_dataset_shape(dataset) for dataset in event.get("outputs", ())],
    }
    payload = json.dumps(shape, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()[:32]


# --- state ------------------------------------------------------------------


class LineageStateStore(Protocol):
    def seen(self, job: str, digest: str) -> bool: ...
    def record(self, job: str, digest: str) -> None: ...


class MemoryLineageState:
    def __init__(self, initial: Optional[Mapping[str, str]] = None) -> None:
        self._seen: Dict[str, str] = dict(initial or {})

    def seen(self, job: str, digest: str) -> bool:
        return self._seen.get(job) == digest

    def record(self, job: str, digest: str) -> None:
        self._seen[job] = digest


class FileLineageState:
    """Last-emitted fingerprint per job, in one JSON file.

    Records only the latest: the question being answered is "has this version
    already been published", and a version that is superseded and then restored
    is a change worth re-emitting.
    """

    def __init__(self, path: Path) -> None:
        self._path = Path(path)

    def _read(self) -> Dict[str, str]:
        if not self._path.exists():
            return {}
        return json.loads(self._path.read_text(encoding="utf-8"))

    def seen(self, job: str, digest: str) -> bool:
        return self._read().get(job) == digest

    def record(self, job: str, digest: str) -> None:
        state = self._read()
        state[job] = digest
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self._path.write_text(json.dumps(state, indent=2, sort_keys=True) + "\n", encoding="utf-8")


# --- edges ------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class LineageEdge:
    """One dependency, identified so that sending it twice is one edge."""

    id: str
    job: str
    source_namespace: str
    source_name: str
    source_field: Optional[str]
    target_namespace: str
    target_name: str
    target_field: Optional[str]
    dependency: str
    transformation: Optional[str] = None

    def to_dict(self) -> dict:
        record = {
            "id": self.id,
            "job": self.job,
            "source": {
                "namespace": self.source_namespace,
                "name": self.source_name,
                "field": self.source_field,
            },
            "target": {
                "namespace": self.target_namespace,
                "name": self.target_name,
                "field": self.target_field,
            },
            "dependency": self.dependency,
        }
        if self.transformation:
            record["transformation"] = self.transformation
        return record


def _edge_id(parts: Sequence[Optional[str]]) -> str:
    payload = "\x1f".join("" if part is None else str(part) for part in parts)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:32]


def edges(event: Mapping[str, Any]) -> List[LineageEdge]:
    """Normalise a lineage event into deduplicated edges.

    Field edges come from `columnLineage.fields`; dataset edges from its
    `dataset` array — the join keys and filters that shaped which rows exist
    without contributing a value. Both carry the same deterministic ID scheme,
    so a graph store can upsert either without knowing which kind it is.
    """
    job = "{}.{}".format(
        event.get("job", {}).get("namespace", ""), event.get("job", {}).get("name", "")
    )
    collected: Dict[str, LineageEdge] = {}

    for dataset in event.get("outputs", ()):
        target_namespace = dataset.get("namespace", "")
        target_name = dataset.get("name", "")
        lineage = dataset.get("facets", {}).get("columnLineage", {})

        for field_name, body in sorted(lineage.get("fields", {}).items()):
            for entry in body.get("inputFields", ()):
                transformation = (entry.get("transformations") or [{}])[0]
                edge = _build_edge(
                    job, entry, target_namespace, target_name, field_name,
                    transformation.get("type", DIRECT), transformation.get("description"),
                )
                collected[edge.id] = edge

        for entry in lineage.get("dataset", ()):
            transformation = (entry.get("transformations") or [{}])[0]
            edge = _build_edge(
                job, entry, target_namespace, target_name, None,
                transformation.get("type", INDIRECT), transformation.get("description"),
            )
            collected[edge.id] = edge

    return [collected[key] for key in sorted(collected)]


def _build_edge(
    job: str,
    entry: Mapping[str, Any],
    target_namespace: str,
    target_name: str,
    target_field: Optional[str],
    dependency: str,
    transformation: Optional[str],
) -> LineageEdge:
    source_namespace = entry.get("namespace", "")
    source_name = entry.get("name", "")
    source_field = entry.get("field")
    # The transformation is part of the identity: `lower(email)` becoming
    # `upper(email)` is a different edge, and a graph that overwrote one with
    # the other would lose the change everyone wants to see.
    identity = _edge_id([
        job, source_namespace, source_name, source_field,
        target_namespace, target_name, target_field, dependency, transformation,
    ])
    return LineageEdge(
        id=identity,
        job=job,
        source_namespace=source_namespace,
        source_name=source_name,
        source_field=source_field,
        target_namespace=target_namespace,
        target_name=target_name,
        target_field=target_field,
        dependency=dependency,
        transformation=transformation,
    )


# --- emitters ---------------------------------------------------------------


class LineageEmitter(Protocol):
    def emit(self, events: Sequence[Mapping[str, Any]]) -> int: ...


class FileLineageEmitter:
    """Writes each event as a JSON document. A collector tails the directory."""

    def __init__(self, directory: Path) -> None:
        self._directory = Path(directory)

    def emit(self, events: Sequence[Mapping[str, Any]]) -> int:
        self._directory.mkdir(parents=True, exist_ok=True)
        for index, event in enumerate(events):
            name = "{}_{}_{}.json".format(
                event.get("run", {}).get("runId", "job"),
                index,
                event.get("eventType", "JOB"),
            )
            (self._directory / name).write_text(
                json.dumps(event, indent=2, sort_keys=True) + "\n", encoding="utf-8"
            )
        return len(events)


#: Where the OpenLineage-native collectors listen. Both accept the events this
#: engine already emits, so neither needs a translation layer.
MARQUEZ_PATH = "/api/v1/lineage"
DATAHUB_PATH = "/openapi/openlineage/api/v1/lineage"


class HttpLineageEmitter:
    """Posts OpenLineage events to a collector that speaks the standard.

    Marquez is the reference implementation and DataHub exposes an equivalent
    endpoint, so one emitter serves both: the payload is the event itself,
    unmodified. That is the advantage of emitting a standard rather than a
    house format — the integration is a URL.

    One event per request, because both accept a single event per POST and a
    batch that half-succeeded would be harder to reason about than a retry.
    """

    def __init__(
        self,
        endpoint: str,
        token: Optional[str] = None,
        transport: Optional["Transport"] = None,
    ) -> None:
        self._endpoint = endpoint
        self._token = token
        self._transport = transport or _urllib_transport
        self.sent: List[Mapping[str, Any]] = []

    def emit(self, events: Sequence[Mapping[str, Any]]) -> int:
        headers = {"Content-Type": "application/json"}
        if self._token:
            headers["Authorization"] = "Bearer {}".format(self._token)

        for event in events:
            # A collector that tracks runs needs the run: a JobEvent carries
            # none, and Marquez in particular is built around run state.
            if "run" not in event:
                raise LineageDeliveryError(
                    "{} takes run events; a static extract has no run to attach to".format(
                        origin(self._endpoint)
                    )
                )
            status, body = self._transport(
                self._endpoint, json.dumps(event, sort_keys=True).encode("utf-8"), headers
            )
            self.sent.append(event)
            if status >= 400:
                raise LineageDeliveryError(
                    "{} returned {}: {}".format(origin(self._endpoint), status, body[:200].decode("utf-8", "replace"))
                )
        return len(events)


DEFAULT_MUTATION = """
mutation UpsertLineage($job: String!, $runId: String, $edges: [LineageEdgeInput!]!) {
  upsertLineageEdges(job: $job, runId: $runId, edges: $edges) {
    id
  }
}
""".strip()


Transport = Callable[[str, bytes, Mapping[str, str]], Tuple[int, bytes]]


def _urllib_transport(url: str, payload: bytes, headers: Mapping[str, str]) -> Tuple[int, bytes]:
    import urllib.request

    request = urllib.request.Request(url, data=payload, headers=dict(headers), method="POST")
    with urllib.request.urlopen(request, timeout=30) as response:  # nosec B310 -- operator-configured lineage endpoint (http/https)  # nosemgrep: python.lang.security.audit.dynamic-urllib-use-detected.dynamic-urllib-use-detected -- operator-configured lineage endpoint (http/https)
        return response.status, response.read()


class GraphQLLineageEmitter:
    """Pushes lineage to a GraphQL endpoint as deduplicated edges.

    For a collector that speaks OpenLineage — Marquez, DataHub — prefer
    `HttpLineageEmitter`: it sends the standard event and needs no agreement
    about mutation names. This one is for a house graph store, where the
    mutation is whatever that store calls it.

    Edges rather than raw events, because a graph store's job is nodes and
    edges: sending it an OpenLineage document makes every consumer re-derive the
    same normalisation, and each will do it slightly differently. Deterministic
    IDs make the mutation an upsert, so a re-run does not fan out duplicates.

    The mutation is configurable because no two graph stores name theirs the
    same; the default matches the shape described in the README.
    """

    def __init__(
        self,
        endpoint: str,
        token: Optional[str] = None,
        mutation: str = DEFAULT_MUTATION,
        transport: Optional[Transport] = None,
        batch_size: int = 200,
    ) -> None:
        self._endpoint = endpoint
        self._token = token
        self._mutation = mutation
        self._transport = transport or _urllib_transport
        self._batch_size = max(1, batch_size)
        self.sent: List[dict] = []

    def emit(self, events: Sequence[Mapping[str, Any]]) -> int:
        total = 0
        for event in events:
            batch = edges(event)
            job = "{}.{}".format(
                event.get("job", {}).get("namespace", ""), event.get("job", {}).get("name", "")
            )
            run_id = event.get("run", {}).get("runId")
            for start in range(0, len(batch), self._batch_size):
                window = batch[start:start + self._batch_size]
                total += self._post(job, run_id, window)
        return total

    def _post(self, job: str, run_id: Optional[str], window: Sequence[LineageEdge]) -> int:
        body = {
            "query": self._mutation,
            "variables": {
                "job": job,
                "runId": run_id,
                "edges": [edge.to_dict() for edge in window],
            },
        }
        headers = {"Content-Type": "application/json"}
        if self._token:
            headers["Authorization"] = "Bearer {}".format(self._token)

        payload = json.dumps(body, sort_keys=True).encode("utf-8")
        status, response = self._transport(self._endpoint, payload, headers)
        self.sent.append(body)

        if status >= 400:
            raise LineageDeliveryError("{} returned {}".format(origin(self._endpoint), status))
        # GraphQL answers 200 with an `errors` array; a caller that only checked
        # the status would report success for a rejected mutation.
        document = json.loads(response or b"{}")
        if document.get("errors"):
            raise LineageDeliveryError(str(document["errors"][0].get("message", "rejected")))
        return len(window)


def origin(endpoint: str) -> str:
    """scheme://host[:port] of a collector's address: what an error may show.
    Its path, query and user info can carry a tenant or a credential."""
    parts = urllib.parse.urlsplit(endpoint)
    host = parts.hostname or ""
    if ":" in host:
        host = "[{}]".format(host)
    try:
        port = parts.port
    except ValueError:
        port = None
    return "{}://{}{}".format(parts.scheme, host, ":{}".format(port) if port else "")


class LineageDeliveryError(Exception):
    """The lineage could not be delivered. Never fatal to a run."""


@dataclass(frozen=True, slots=True)
class EmissionResult:
    emitted: bool
    reason: str
    digest: str
    events: int = 0

    def to_dict(self) -> dict:
        return {
            "emitted": self.emitted,
            "reason": self.reason,
            "fingerprint": self.digest,
            "events": self.events,
        }


def publish(
    events: Sequence[Mapping[str, Any]],
    emitters: Sequence[LineageEmitter],
    state: Optional[LineageStateStore] = None,
    policy: str = ON_CHANGE,
) -> EmissionResult:
    """Send lineage if this version has not been published before.

    Failure to deliver is reported, never raised: a lineage collector being down
    is not a data problem, and a run that failed because a graph store was
    unreachable would be a worse system than one with a gap in its lineage.
    """
    require_policy(policy)
    if not events:
        return EmissionResult(False, "nothing to emit", "")

    digest = fingerprint(events[0])
    job = "{}.{}".format(
        events[0].get("job", {}).get("namespace", ""), events[0].get("job", {}).get("name", "")
    )

    if policy == ON_CHANGE and state is not None and state.seen(job, digest):
        return EmissionResult(False, "unchanged since the last published version", digest)

    delivered = 0
    failures = []
    for emitter in emitters:
        try:
            delivered += emitter.emit(events)
        except Exception as failure:  # noqa: BLE001 - reported, never fatal
            failures.append("{}: {}".format(type(emitter).__name__, failure))

    if failures:
        return EmissionResult(False, "; ".join(failures), digest, delivered)

    if state is not None:
        # Recorded only after every emitter accepted it: a partial delivery must
        # be retried on the next run, not marked as published.
        state.record(job, digest)
    return EmissionResult(True, "published", digest, delivered)
