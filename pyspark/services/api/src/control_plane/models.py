"""Request and response models (blueprint §13).

These are the API's contract with the UI, published through OpenAPI and used to
generate the client's types. Two rules shape them:

* **A connection response never carries a secret, or anything that resolves to
  one.** Credentials go in on create and rotate; they never come back out. The
  URL is returned with any inline userinfo stripped, because a JDBC URL is a
  routine place to find a password.
* **A pipeline save always carries the SHA it was based on.** Without it the API
  would have to guess whether a concurrent edit had happened, and guessing means
  silently discarding someone's work.
"""

from __future__ import annotations

from typing import Any, Dict, List, Literal, Optional

from pydantic import BaseModel, Field

NAME_PATTERN = r"^[a-z][a-z0-9_]*$"

ConnectionKind = Literal["jdbc", "odbc", "file"]


class ConnectionIn(BaseModel):
    """A connection as supplied. `properties` carries the credential material."""

    name: str = Field(pattern=NAME_PATTERN, description="Referenced by pipelines by name")
    kind: ConnectionKind
    url: str = Field(min_length=1, description="JDBC URL, or the base location of a file store")
    driver: Optional[str] = None
    description: Optional[str] = None
    properties: Dict[str, str] = Field(
        default_factory=dict,
        description="Driver properties including credentials; stored in the vault, never returned",
    )


class ConnectionUpdate(BaseModel):
    """Metadata update, secret rotation, or both. Omitted fields are untouched."""

    url: Optional[str] = Field(default=None, min_length=1)
    driver: Optional[str] = None
    description: Optional[str] = None
    properties: Optional[Dict[str, str]] = Field(
        default=None, description="Replaces the stored secret material when present"
    )


class ConnectionOut(BaseModel):
    """What a connection looks like from outside. No secret, ever."""

    name: str
    kind: ConnectionKind
    description: Optional[str] = None
    #: The URL with userinfo and query removed — enough to recognise the target,
    #: not enough to reach it.
    target: str
    driver: Optional[str] = None
    #: Names only. A value would be the secret; a vault path would resolve to it.
    propertyNames: List[str] = Field(default_factory=list)
    hasCredentials: bool = False


class PipelineSummary(BaseModel):
    path: str
    name: str
    description: Optional[str] = None
    commitSha: str


class PipelineOut(BaseModel):
    path: str
    name: str
    description: Optional[str] = None
    commitSha: str
    document: Dict[str, Any]


class PipelineSave(BaseModel):
    document: Dict[str, Any]
    expectedCommitSha: str = Field(
        description="The SHA the edit was based on; a stale value is refused with 409",
    )
    message: Optional[str] = Field(default=None, description="Commit message")


class SaveResult(BaseModel):
    path: str
    commitSha: str


class ConflictOut(BaseModel):
    """A stale save. The caller re-reads, merges, and tries again."""

    detail: str
    expectedCommitSha: str
    currentCommitSha: str


class DiscoveryIn(BaseModel):
    """A request to resolve the columns a source block would produce."""

    connection: str = Field(pattern=NAME_PATTERN)
    source: Dict[str, Any] = Field(description="The block's `source` object")


class DiscoveredColumn(BaseModel):
    name: str
    type: str


class DiscoveryOut(BaseModel):
    id: str
    status: Literal["queued", "running", "succeeded", "failed"]
    connection: str
    columns: Optional[List[DiscoveredColumn]] = None
    error: Optional[Dict[str, Any]] = None


class RunPage(BaseModel):
    runs: List[Dict[str, Any]]
    #: Sortable IDs mean the next page starts where this one ended, with no
    #: offset arithmetic and no skipped rows when a run is ingested mid-page.
    nextCursor: Optional[str] = None
