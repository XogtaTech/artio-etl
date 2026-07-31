"""Row 10 check: fetch is immutable and retries only what is safe to retry."""

import json
from typing import Dict, List, Tuple

import pytest

from etl_engine.errors import ErrorCode, ParseError
from etl_engine.fetcher.bitbucket import (
    BitbucketFetcher,
    HttpError,
    fetch_with_retry,
    layout_refs,
    parse_json_strict,
)

PIPELINE = {
    "version": "1.0",
    "pipeline": {
        "name": "p",
        "blocks": [
            {
                "name": "df_a",
                "source": {
                    "kind": "file", "connection": "c", "format": "ebcdic",
                    "path": "a/*.dat", "layout": {"kind": "copybook", "ref": "layouts/a.cpy"},
                },
            }
        ],
        "targets": [
            {"block": "df_a", "format": "iceberg", "catalog": "c", "table": "t",
             "load": {"mode": "append"}}
        ],
    },
}

BASE = "https://api.bitbucket.org/2.0/repositories/xogtatech/pipelines"


class FakeClient:
    """Records every URL requested and replays scripted responses."""

    def __init__(self, responses: Dict[str, Tuple[int, bytes]]) -> None:
        self.responses = responses
        self.requests: List[str] = []

    def get(self, url: str) -> Tuple[int, bytes]:
        self.requests.append(url)
        if url not in self.responses:
            return 404, b"not found"
        return self.responses[url]


def repository_urls(commit: str = "abc123") -> Dict[str, Tuple[int, bytes]]:
    return {
        "{}/commit/main".format(BASE): (200, json.dumps({"hash": commit}).encode()),
        "{}/src/{}/pipelines/p.json".format(BASE, commit): (200, json.dumps(PIPELINE).encode()),
        "{}/src/{}/layouts/a.cpy".format(BASE, commit): (200, b"01 RECORD."),
    }


def fetcher(client) -> BitbucketFetcher:
    return BitbucketFetcher(client, "xogtatech", "pipelines")


def test_ref_is_resolved_once_and_every_read_uses_that_commit() -> None:
    client = FakeClient(repository_urls())

    result = fetcher(client).fetch("pipelines/p.json", "main", layout_refs(PIPELINE))

    assert result.commit_sha == "abc123"
    assert result.artifacts["layouts/a.cpy"] == b"01 RECORD."
    # The branch is resolved exactly once; resolving per file would let it move
    # mid-run and assemble a pipeline from two different commits.
    assert sum("/commit/" in url for url in client.requests) == 1
    assert all("/src/abc123/" in url for url in client.requests if "/src/" in url)


def test_layout_refs_are_collected_and_deduplicated() -> None:
    document = json.loads(json.dumps(PIPELINE))
    document["pipeline"]["blocks"].append(json.loads(json.dumps(document["pipeline"]["blocks"][0])))
    document["pipeline"]["blocks"][1]["name"] = "df_b"

    assert layout_refs(document) == ["layouts/a.cpy"]


def test_layout_refs_ignores_sources_without_a_layout() -> None:
    document = {"pipeline": {"blocks": [
        {"name": "df_a", "source": {"kind": "jdbc", "mode": "table", "table": "t"}},
        {"name": "df_b", "source": {"kind": "file", "format": "parquet", "layout": {"kind": "extracted"}}},
    ]}}

    assert layout_refs(document) == []


def test_duplicate_json_keys_are_rejected() -> None:
    with pytest.raises(ParseError) as failure:
        parse_json_strict(b'{"version": "1.0", "version": "1.0"}', "p.json")

    assert failure.value.errors[0].code is ErrorCode.DUPLICATE_JSON_KEY


def test_malformed_json_is_a_parse_error() -> None:
    with pytest.raises(ParseError) as failure:
        parse_json_strict(b"{not json", "p.json")

    assert failure.value.errors[0].code is ErrorCode.INVALID_JSON


def test_non_utf8_payload_is_a_parse_error() -> None:
    with pytest.raises(ParseError) as failure:
        parse_json_strict(b"\xff\xfe{}", "p.json")

    assert failure.value.errors[0].code is ErrorCode.INVALID_JSON


def test_valid_json_parses() -> None:
    assert parse_json_strict(json.dumps(PIPELINE).encode(), "p.json") == PIPELINE


def test_retries_are_bounded_and_backoff_grows() -> None:
    delays: List[float] = []
    client = FakeClient({"u": (503, b"")})

    with pytest.raises(HttpError):
        fetch_with_retry(client, "u", sleep=delays.append)

    assert len(client.requests) == 3
    assert delays == [0.5, 1.0]


def test_a_retryable_failure_can_succeed() -> None:
    class Flaky:
        def __init__(self) -> None:
            self.calls = 0

        def get(self, url: str):
            self.calls += 1
            return (500, b"") if self.calls == 1 else (200, b"ok")

    client = Flaky()

    assert fetch_with_retry(client, "u") == b"ok"
    assert client.calls == 2


@pytest.mark.parametrize("status", [400, 401, 403, 404, 409, 422])
def test_client_errors_are_not_retried(status) -> None:
    client = FakeClient({"u": (status, b"")})

    with pytest.raises(HttpError) as failure:
        fetch_with_retry(client, "u")

    assert failure.value.status == status
    # Retrying a wrong request only delays the error.
    assert len(client.requests) == 1


def test_rate_limiting_is_retried() -> None:
    client = FakeClient({"u": (429, b"")})

    with pytest.raises(HttpError):
        fetch_with_retry(client, "u")

    assert len(client.requests) == 3


def test_transport_exception_is_retried() -> None:
    class Broken:
        def __init__(self) -> None:
            self.calls = 0

        def get(self, url: str):
            self.calls += 1
            raise HttpError("connection reset", 503)

    client = Broken()

    with pytest.raises(HttpError):
        fetch_with_retry(client, "u", sleep=lambda _: None)

    assert client.calls == 3


def test_jitter_is_applied_to_backoff() -> None:
    delays: List[float] = []
    client = FakeClient({"u": (503, b"")})

    with pytest.raises(HttpError):
        fetch_with_retry(client, "u", sleep=delays.append, jitter=lambda: 0.25)

    assert delays == [0.75, 1.25]


def test_unresolvable_ref_fails_clearly() -> None:
    client = FakeClient({"{}/commit/main".format(BASE): (200, b"{}")})

    with pytest.raises(HttpError, match="did not resolve"):
        fetcher(client).resolve_commit("main")


def test_missing_pipeline_file_is_not_retried() -> None:
    responses = repository_urls()
    del responses["{}/src/abc123/pipelines/p.json".format(BASE)]
    client = FakeClient(responses)

    with pytest.raises(HttpError) as failure:
        fetcher(client).fetch("pipelines/p.json", "main")

    assert failure.value.status == 404
    assert sum("/src/" in url for url in client.requests) == 1
