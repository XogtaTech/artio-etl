"""A concrete HTTP client for the Bitbucket fetcher (blueprint §6.1).

`BitbucketFetcher` takes its client as a port so the fetch logic stays testable
without network access. This module supplies the one real implementation and
reads its credentials from the environment, because a token in a config file
next to the pipelines is a token in a repository.

Recognised variables:

| Variable | Meaning |
|---|---|
| `BITBUCKET_WORKSPACE` | workspace the pipeline repository lives in |
| `BITBUCKET_REPOSITORY` | repository slug |
| `BITBUCKET_TOKEN` | access token, sent as a bearer credential |
| `BITBUCKET_BASE_URL` | override for Bitbucket Server / testing |

The engine's token is read-only by policy: this path never writes.
"""

from __future__ import annotations

import os
import time
from typing import Optional, Tuple

from etl_engine.fetcher.bitbucket import BitbucketFetcher, HttpError

DEFAULT_BASE_URL = "https://api.bitbucket.org/2.0"
DEFAULT_TIMEOUT_SECONDS = 30

WORKSPACE_VARIABLE = "BITBUCKET_WORKSPACE"
REPOSITORY_VARIABLE = "BITBUCKET_REPOSITORY"
TOKEN_VARIABLE = "BITBUCKET_TOKEN"
BASE_URL_VARIABLE = "BITBUCKET_BASE_URL"


class RequestsHttpClient:
    """Minimal GET client over `requests`, returning `(status, body)`.

    Only GETs are exposed. `fetch_with_retry` decides what is retryable, so this
    layer stays a transport: it does not interpret a status code beyond turning
    a transport failure into `HttpError`.
    """

    def __init__(self, token: Optional[str] = None, timeout: int = DEFAULT_TIMEOUT_SECONDS) -> None:
        self._token = token
        self._timeout = timeout
        self._session = None

    def _ensure_session(self):
        if self._session is None:
            import requests  # imported lazily so the engine imports without it

            self._session = requests.Session()
            if self._token:
                self._session.headers["Authorization"] = "Bearer {}".format(self._token)
            self._session.headers["Accept"] = "application/json"
        return self._session

    def get(self, url: str) -> Tuple[int, bytes]:
        session = self._ensure_session()
        try:
            response = session.get(url, timeout=self._timeout)
        except Exception as failure:  # noqa: BLE001 - normalised to the port's error
            # The URL is included; the token never is.
            raise HttpError("GET {} failed: {}".format(url, type(failure).__name__)) from failure
        return response.status_code, response.content


def fetcher_from_environment(
    workspace: Optional[str] = None,
    repository: Optional[str] = None,
) -> BitbucketFetcher:
    """Build a fetcher from environment configuration.

    Raises `HttpError` when the repository is not configured, rather than
    guessing: a run that reads the wrong repository is worse than one that stops.
    """
    workspace = workspace or os.environ.get(WORKSPACE_VARIABLE, "")
    repository = repository or os.environ.get(REPOSITORY_VARIABLE, "")
    if not workspace or not repository:
        raise HttpError(
            "set {} and {} (or pass them) to fetch a pipeline".format(
                WORKSPACE_VARIABLE, REPOSITORY_VARIABLE
            )
        )
    return BitbucketFetcher(
        RequestsHttpClient(os.environ.get(TOKEN_VARIABLE)),
        workspace=workspace,
        repository=repository,
        base_url=os.environ.get(BASE_URL_VARIABLE, DEFAULT_BASE_URL),
        sleep=time.sleep,
    )
