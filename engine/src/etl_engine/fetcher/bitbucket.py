"""Immutable pipeline fetch from Bitbucket (blueprint §6.1).

A run must be reproducible, so a requested ref is resolved to a commit SHA
**once** and every subsequent read — the pipeline and each layout artifact — uses
that SHA. Resolving the ref per file would let a branch move mid-run and produce
a pipeline assembled from two different commits.

The HTTP client is injected. Nothing here imports `requests` at module scope, so
the fetch logic is testable without network access or monkeypatching.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Mapping, Optional, Protocol, Sequence, Tuple

from etl_engine.errors import ErrorCode, ParseError, ValidationError

RETRYABLE_STATUS = frozenset({429, 500, 502, 503, 504})
MAX_ATTEMPTS = 3


class HttpError(Exception):
    """Transport failure carrying the status code, when there was one."""

    def __init__(self, message: str, status: Optional[int] = None) -> None:
        super().__init__(message)
        self.status = status


class HttpClient(Protocol):
    def get(self, url: str) -> Tuple[int, bytes]:
        ...


@dataclass(frozen=True)
class FetchedPipeline:
    """A pipeline document plus the exact commit everything was read from."""

    document: Mapping[str, Any]
    commit_sha: str
    path: str
    artifacts: Mapping[str, bytes] = field(default_factory=dict)


def parse_json_strict(payload: bytes, path: str) -> Mapping[str, Any]:
    """Parse JSON, rejecting duplicate keys.

    `json.loads` keeps the last value for a repeated key, so a document with two
    `targets` keys would validate and silently drop one. That is a correctness
    hazard, not a style question, so duplicates are a parse error.
    """

    def reject_duplicates(pairs: Sequence[Tuple[str, Any]]) -> Dict[str, Any]:
        seen: Dict[str, Any] = {}
        for key, value in pairs:
            if key in seen:
                raise ValueError("duplicate key {!r}".format(key))
            seen[key] = value
        return seen

    try:
        text = payload.decode("utf-8")
    except UnicodeDecodeError as error:
        raise ParseError([
            ValidationError(ErrorCode.INVALID_JSON, "", "Pipeline is not valid UTF-8.", {"path": path})
        ]) from error

    try:
        return json.loads(text, object_pairs_hook=reject_duplicates)
    except ValueError as error:
        message = str(error)
        code = ErrorCode.DUPLICATE_JSON_KEY if "duplicate key" in message else ErrorCode.INVALID_JSON
        raise ParseError([
            ValidationError(code, "", "Pipeline JSON could not be parsed: {}.".format(message), {"path": path})
        ]) from error


def fetch_with_retry(
    client: HttpClient,
    url: str,
    sleep: Callable[[float], None] = lambda _: None,
    jitter: Callable[[], float] = lambda: 0.0,
) -> bytes:
    """GET with bounded backoff.

    Only idempotent GETs reach here. A 4xx other than 429 means the request is
    wrong and will stay wrong, so retrying it just delays the error.
    """
    delay = 0.5
    last: Optional[HttpError] = None
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            status, body = client.get(url)
        except HttpError as error:
            last = error
            status = error.status or 0
            body = b""
        else:
            if 200 <= status < 300:
                return body
            last = HttpError("GET {} failed with {}".format(url, status), status)

        if status not in RETRYABLE_STATUS or attempt == MAX_ATTEMPTS:
            break
        sleep(delay + jitter())
        delay *= 2

    assert last is not None
    raise last


class BitbucketFetcher:
    """Reads pipelines and artifacts from one Bitbucket repository."""

    def __init__(
        self,
        client: HttpClient,
        workspace: str,
        repository: str,
        base_url: str = "https://api.bitbucket.org/2.0",
        sleep: Callable[[float], None] = lambda _: None,
    ) -> None:
        self._client = client
        self._workspace = workspace
        self._repository = repository
        self._base_url = base_url.rstrip("/")
        self._sleep = sleep

    def _repo_url(self, suffix: str) -> str:
        return "{}/repositories/{}/{}/{}".format(
            self._base_url, self._workspace, self._repository, suffix.lstrip("/")
        )

    def resolve_commit(self, ref: str) -> str:
        """Resolve a branch, tag, or SHA to the commit SHA a run will pin to."""
        payload = fetch_with_retry(
            self._client, self._repo_url("commit/{}".format(ref)), sleep=self._sleep
        )
        document = json.loads(payload.decode("utf-8"))
        commit = document.get("hash")
        if not commit:
            raise HttpError("ref {!r} did not resolve to a commit".format(ref))
        return commit

    def read_file(self, commit_sha: str, path: str) -> bytes:
        return fetch_with_retry(
            self._client, self._repo_url("src/{}/{}".format(commit_sha, path.lstrip("/"))),
            sleep=self._sleep,
        )

    def fetch(self, path: str, ref: str, artifact_paths: Sequence[str] = ()) -> FetchedPipeline:
        """Resolve once, then read the pipeline and every artifact at that SHA."""
        commit_sha = self.resolve_commit(ref)
        document = parse_json_strict(self.read_file(commit_sha, path), path)
        artifacts = {
            artifact: self.read_file(commit_sha, artifact)
            for artifact in sorted(set(artifact_paths))
        }
        return FetchedPipeline(
            document=document, commit_sha=commit_sha, path=path, artifacts=artifacts
        )


def layout_refs(document: Mapping[str, Any]) -> List[str]:
    """Collect layout refs so they can be read at the pinned commit (§6.1 step 5)."""
    refs: List[str] = []
    for block in document.get("pipeline", {}).get("blocks", ()):
        layout = block.get("source", {}).get("layout")
        if isinstance(layout, Mapping) and layout.get("ref"):
            refs.append(layout["ref"])
    return sorted(set(refs))
