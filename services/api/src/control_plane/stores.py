"""Storage ports and their in-memory implementations.

Each router depends on a protocol, not on a database. The in-memory stores here
are what a developer and the test suite run against; a deployment supplies
Bitbucket-backed pipelines, a vault-backed secret store and a real run store
without a router changing.

Secrets are kept behind `SecretStore` rather than beside the metadata, so a
connection listing physically cannot serialise one: the object the router sees
has no credential field to leak.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional, Protocol, Tuple
from urllib.parse import urlsplit, urlunsplit


def redact_url(url: str) -> str:
    """Strip userinfo and query from a URL, keeping enough to recognise it.

    `jdbc:` URLs are not standard URLs, so the scheme is peeled off first and
    put back afterwards.
    """
    prefix = ""
    remainder = url
    if url.startswith("jdbc:"):
        prefix, remainder = "jdbc:", url[len("jdbc:"):]

    split = urlsplit(remainder)
    if not split.netloc:
        # Not a URL shape we can parse (thin Oracle descriptors, bare paths):
        # drop anything after a credential separator rather than guess.
        return prefix + remainder.split("?")[0]
    host = split.hostname or ""
    if split.port:
        host = "{}:{}".format(host, split.port)
    return prefix + urlunsplit((split.scheme, host, split.path, "", ""))


@dataclass(frozen=True)
class ConnectionRecord:
    """Connection metadata. Deliberately carries no credential."""

    name: str
    kind: str
    url: str
    driver: Optional[str] = None
    description: Optional[str] = None

    @property
    def target(self) -> str:
        return redact_url(self.url)


class SecretStore(Protocol):
    def put(self, name: str, properties: Mapping[str, str]) -> None: ...
    def names(self, name: str) -> Tuple[str, ...]: ...
    def delete(self, name: str) -> None: ...


class InMemorySecretStore:
    """Stands in for the vault. Values go in and are never read back out here.

    `names` exists so a response can say *which* properties are configured
    without revealing one, which is the most a client legitimately needs.
    """

    def __init__(self) -> None:
        self._secrets: Dict[str, Dict[str, str]] = {}

    def put(self, name: str, properties: Mapping[str, str]) -> None:
        self._secrets[name] = dict(properties)

    def names(self, name: str) -> Tuple[str, ...]:
        return tuple(sorted(self._secrets.get(name, {})))

    def delete(self, name: str) -> None:
        self._secrets.pop(name, None)

    def resolve(self, name: str) -> Mapping[str, str]:
        """For the engine-facing resolver only; no router calls this."""
        return dict(self._secrets.get(name, {}))


class ConnectionStore:
    def __init__(self, secrets: Optional[SecretStore] = None) -> None:
        self._connections: Dict[str, ConnectionRecord] = {}
        self.secrets = secrets or InMemorySecretStore()

    def list(self) -> List[ConnectionRecord]:
        return [self._connections[name] for name in sorted(self._connections)]

    def get(self, name: str) -> Optional[ConnectionRecord]:
        return self._connections.get(name)

    def create(self, record: ConnectionRecord, properties: Mapping[str, str]) -> ConnectionRecord:
        self._connections[record.name] = record
        if properties:
            self.secrets.put(record.name, properties)
        return record

    def update(
        self,
        name: str,
        changes: Mapping[str, Any],
        properties: Optional[Mapping[str, str]] = None,
    ) -> ConnectionRecord:
        record = replace(self._connections[name], **changes)
        self._connections[name] = record
        if properties is not None:
            # A rotation replaces the whole property set: merging would leave a
            # retired credential in place.
            self.secrets.put(name, properties)
        return record

    def delete(self, name: str) -> None:
        self._connections.pop(name, None)
        self.secrets.delete(name)

    def property_names(self, name: str) -> Tuple[str, ...]:
        return self.secrets.names(name)


def content_sha(document: Mapping[str, Any]) -> str:
    """A stable identity for a document version.

    A real repository returns a git SHA; in memory the content hash plays the
    same role — it changes when and only when the document does, which is all
    optimistic concurrency needs.
    """
    payload = json.dumps(document, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha1(payload).hexdigest()


@dataclass
class PipelineRecord:
    path: str
    document: Dict[str, Any]
    commit_sha: str

    @property
    def name(self) -> str:
        return str(self.document.get("pipeline", {}).get("name", self.path))

    @property
    def description(self) -> Optional[str]:
        value = self.document.get("pipeline", {}).get("description")
        return str(value) if value else None


class StaleWrite(Exception):
    """The base SHA does not match what is stored: someone else wrote first."""

    def __init__(self, expected: str, current: str) -> None:
        super().__init__("expected {} but the current commit is {}".format(expected, current))
        self.expected = expected
        self.current = current


class PipelineRepository(Protocol):
    def list(self, ref: str) -> List[PipelineRecord]: ...
    def get(self, path: str, ref: str) -> Optional[PipelineRecord]: ...
    def save(self, path: str, document: Mapping[str, Any], expected_sha: str, message: str) -> PipelineRecord: ...


class InMemoryPipelineRepository:
    """Pipelines held in memory, seeded from a directory of documents.

    This is the development and test repository. A deployment substitutes a
    Bitbucket-backed one; the optimistic-concurrency contract is the same, which
    is why `save` refuses a stale write here too rather than only in production.
    """

    def __init__(self, documents: Optional[Mapping[str, Mapping[str, Any]]] = None) -> None:
        self._records: Dict[str, PipelineRecord] = {}
        for path, document in (documents or {}).items():
            self._records[path] = PipelineRecord(
                path=path, document=dict(document), commit_sha=content_sha(document)
            )

    @staticmethod
    def from_directory(directory: Path, pattern: str = "*.pipeline.json") -> "InMemoryPipelineRepository":
        documents = {}
        for candidate in sorted(Path(directory).glob(pattern)):
            documents[candidate.name] = json.loads(candidate.read_text(encoding="utf-8"))
        return InMemoryPipelineRepository(documents)

    def list(self, ref: str = "main") -> List[PipelineRecord]:
        return [self._records[path] for path in sorted(self._records)]

    def get(self, path: str, ref: str = "main") -> Optional[PipelineRecord]:
        return self._records.get(path)

    def save(
        self,
        path: str,
        document: Mapping[str, Any],
        expected_sha: str,
        message: str = "",
    ) -> PipelineRecord:
        existing = self._records.get(path)
        current = existing.commit_sha if existing else ""
        if expected_sha != current:
            raise StaleWrite(expected_sha, current)
        record = PipelineRecord(path=path, document=dict(document), commit_sha=content_sha(document))
        self._records[path] = record
        return record


class RunStore:
    """Run manifests, keyed by run ID.

    IDs are sortable (UUIDv7/ULID), so listing newest-first is a reverse sort
    and paging is a cursor rather than an offset — a run ingested mid-page
    cannot shift rows into or out of the next one.
    """

    def __init__(self, manifests: Iterable[Mapping[str, Any]] = ()) -> None:
        self._runs: Dict[str, Dict[str, Any]] = {}
        for manifest in manifests:
            self.put(manifest)

    def put(self, manifest: Mapping[str, Any]) -> Dict[str, Any]:
        record = dict(manifest)
        self._runs[str(record["runId"])] = record
        return record

    def get(self, run_id: str) -> Optional[Dict[str, Any]]:
        return self._runs.get(run_id)

    def page(
        self,
        pipeline: Optional[str] = None,
        status: Optional[str] = None,
        limit: int = 20,
        cursor: Optional[str] = None,
    ) -> Tuple[List[Dict[str, Any]], Optional[str]]:
        selected = [
            run
            for run in self._runs.values()
            if (pipeline is None or run.get("pipeline", {}).get("name") == pipeline)
            and (status is None or run.get("status") == status)
        ]
        selected.sort(key=lambda run: str(run["runId"]), reverse=True)
        if cursor:
            selected = [run for run in selected if str(run["runId"]) < cursor]
        page = selected[:limit]
        next_cursor = str(page[-1]["runId"]) if len(selected) > limit else None
        return page, next_cursor


@dataclass
class DiscoveryJob:
    id: str
    connection: str
    source: Dict[str, Any]
    status: str = "queued"
    columns: Optional[List[Dict[str, str]]] = None
    error: Optional[Dict[str, Any]] = None


class DiscoveryRunner(Protocol):
    def run(self, job: DiscoveryJob) -> DiscoveryJob: ...


class UnavailableDiscoveryRunner:
    """The default when no driver launcher is configured.

    Discovery needs an on-demand Spark driver (blueprint §13). Rather than
    pretend, a job fails immediately with a reason an operator can act on — an
    endpoint that answered with invented columns would be worse than one that
    says it cannot.
    """

    def run(self, job: DiscoveryJob) -> DiscoveryJob:
        job.status = "failed"
        job.error = {
            "code": "DISCOVERY_UNAVAILABLE",
            "message": "No discovery runner is configured; schema discovery needs a Spark driver.",
        }
        return job


class DiscoveryStore:
    def __init__(self, runner: Optional[DiscoveryRunner] = None) -> None:
        self._jobs: Dict[str, DiscoveryJob] = {}
        self._runner = runner or UnavailableDiscoveryRunner()
        self._sequence = 0

    def enqueue(self, connection: str, source: Mapping[str, Any], job_id: Optional[str] = None) -> DiscoveryJob:
        self._sequence += 1
        identifier = job_id or "dsc_{:06d}".format(self._sequence)
        job = DiscoveryJob(id=identifier, connection=connection, source=dict(source))
        self._jobs[identifier] = job
        # The runner is free to complete inline (a fake, a cached schema) or to
        # leave the job queued for a worker; the client polls either way, which
        # is why the response is 202 regardless.
        self._jobs[identifier] = self._runner.run(job)
        return self._jobs[identifier]

    def get(self, job_id: str) -> Optional[DiscoveryJob]:
        return self._jobs.get(job_id)


@dataclass
class Services:
    """Everything the routers depend on, assembled once by the app factory."""

    connections: ConnectionStore = field(default_factory=ConnectionStore)
    pipelines: PipelineRepository = field(default_factory=InMemoryPipelineRepository)
    runs: RunStore = field(default_factory=RunStore)
    discoveries: DiscoveryStore = field(default_factory=DiscoveryStore)
    #: Shared secret the engine presents when posting a manifest. Ingestion is
    #: refused outright when it is unset: an open write endpoint for run history
    #: is not a sensible default.
    engine_token: Optional[str] = None
