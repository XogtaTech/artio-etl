"""Named connections, resolved outside the pipeline document (blueprint §13).

A pipeline names a connection; it never carries a URL or a credential. What that
name resolves to — a JDBC URL and driver, or the base location of a file store —
is deployment configuration, which is why the same pipeline JSON can run against
a developer's fixture directory and against production without an edit.

`Connection` redacts itself in `repr`, because a driver stack trace that prints
its options is a routine way for a password to reach a log.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, Mapping, Optional, Protocol

from etl_engine.errors import (
    ErrorCode,
    RuntimeExecutionError,
    ValidationError,
    pointer,
)


@dataclass(frozen=True, repr=False)
class Connection:
    """A resolved connection.

    `url` is a JDBC URL for a database and a base location (`file:///data`,
    `s3a://bucket/prefix`) for a file store; it may be empty when file paths are
    already fully qualified. `properties` carries whatever the reader needs —
    user, password, TLS settings — and is never rendered into a message, a plan,
    or a manifest.
    """

    name: str
    url: str = ""
    driver: Optional[str] = None
    properties: Mapping[str, str] = field(default_factory=dict)

    def __repr__(self) -> str:
        # Redacted deliberately: this object ends up in exception context.
        return "Connection(name={!r}, properties=<{} redacted>)".format(
            self.name, len(self.properties)
        )


class ConnectionResolver(Protocol):
    def resolve(self, name: str) -> Connection:
        ...


def parse_connections(document: Mapping[str, Any]) -> Dict[str, Connection]:
    """Read a connections document into resolved connections.

    The shape mirrors what the control-plane API will serve (blueprint §13):

        {"connections": {"oracle_crm": {"url": ..., "driver": ..., "properties": {...}}}}

    The file carries credentials, so it belongs in a mounted secret — never in
    the pipeline repository, which is exactly why a pipeline names a connection
    instead of describing one.
    """
    entries = document.get("connections", document)
    connections: Dict[str, Connection] = {}
    for name, entry in entries.items():
        connections[name] = Connection(
            name=name,
            url=entry.get("url", ""),
            driver=entry.get("driver"),
            properties={
                key: str(value) for key, value in (entry.get("properties") or {}).items()
            },
        )
    return connections


class MappingConnectionResolver:
    """Resolver backed by an in-memory mapping, for tests and dry runs."""

    def __init__(self, connections: Mapping[str, Connection]) -> None:
        self._connections = dict(connections)

    def resolve(self, name: str) -> Connection:
        connection = self._connections.get(name)
        if connection is None:
            raise RuntimeExecutionError([
                ValidationError(
                    ErrorCode.CONNECTION_UNAVAILABLE,
                    pointer("connections", name),
                    "Connection {!r} is not registered.".format(name),
                    {"connection": name, "registered": sorted(self._connections)},
                )
            ])
        return connection
