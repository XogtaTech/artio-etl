"""JDBC source reader (blueprint row 16, §8).

The engine speaks JDBC only. A source declared as `odbc` still resolves through
this reader: the connection registry decides which URL and driver reach Spark,
so a gateway or bridge is a deployment concern rather than a pipeline one. That
keeps one read path under test instead of two.

Two properties matter here:

* **Credentials never appear in a pipeline.** A block names a connection; the
  resolver returns the URL, driver and properties. `Connection` redacts itself
  in `repr`, because a driver stack trace that prints its options is a routine
  way for a password to reach a log.
* **Option building is pure.** `build_read_options` takes a source and a
  connection and returns the dictionary handed to Spark, so every rule below —
  read-only SQL, allowlisted options, engine-owned keys — is tested without a
  database or a JVM.

Schema verification is not done here. The executor owns it (blueprint §8), and
it is the only caller that knows the block's index for the error pointer.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any, Dict, Mapping, Optional, Protocol

from etl_engine.errors import (
    ErrorCode,
    RuntimeExecutionError,
    SemanticValidationError,
    ValidationError,
    pointer,
)
from etl_engine.models import BlockSpec, DatabaseMode, DatabaseSource
from etl_engine.parameters import TypedValue, forbid_placeholders, render_sql
from etl_engine.sources.options import option_errors, render_options
from etl_engine.sources.sql import read_only_errors

JDBC_FORMAT = "jdbc"

#: Option keys the engine sets itself; a pipeline may not supply them (they are
#: rejected earlier, by `sources.options`, with a reason).
ENGINE_OWNED = ("url", "driver", "dbtable", "query", "user", "password")


@dataclass(frozen=True, repr=False)
class Connection:
    """A resolved database connection.

    `properties` carries whatever the driver needs — user, password, SSL
    settings — and is never rendered into a message, a plan, or a manifest.
    """

    name: str
    url: str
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


def build_read_options(
    source: DatabaseSource,
    connection: Connection,
    parameters: Optional[Mapping[str, TypedValue]] = None,
    path: str = "",
) -> Dict[str, str]:
    """Build the option map for one database source.

    Raises `SemanticValidationError` if the source's SQL is not read-only or it
    sets an option outside the audited set. Both are cheap checks that must fail
    before a connection is opened.
    """
    values = dict(parameters or {})
    errors = list(option_errors(source, path))

    if source.mode is DatabaseMode.SQL:
        errors.extend(read_only_errors(source.sql or "", path + pointer("sql")))
    if errors:
        raise SemanticValidationError(errors)

    options: Dict[str, str] = {"url": connection.url}
    if connection.driver:
        options["driver"] = connection.driver

    if source.mode is DatabaseMode.TABLE:
        table = source.table or ""
        # A table name is not a template context (blueprint §6.2); substitution
        # there would be a blind string replace into an identifier.
        forbid_placeholders(table, path + pointer("table"))
        options["dbtable"] = table
    else:
        # `query` rather than `dbtable`: Spark wraps `dbtable` in a subquery,
        # which several drivers reject for a statement carrying a CTE.
        options["query"] = render_sql(source.sql or "", values, path + pointer("sql"))

    options.update(render_options(source))
    for key, value in connection.properties.items():
        options[key] = value
    return options


#: Keys whose value is masked before an option map is logged.
SECRET_OPTION = re.compile(
    r"password|token|secret|credential|private[-_]?key|passphrase|api[-_]?key|user|url",
    re.IGNORECASE,
)


def redacted_options(options: Mapping[str, str]) -> Dict[str, str]:
    """A copy safe to log: credentials and the connection URL are masked."""
    return {
        key: ("***" if SECRET_OPTION.search(key) else value)
        for key, value in options.items()
    }


class JdbcSourceReader:
    """Reads a database source through Spark's JDBC data source."""

    def __init__(
        self,
        spark: Any,
        connections: ConnectionResolver,
        parameters: Optional[Mapping[str, TypedValue]] = None,
    ) -> None:
        self._spark = spark
        self._connections = connections
        self._parameters = dict(parameters or {})

    def read(self, block: BlockSpec, artifacts: Mapping[str, bytes]) -> Any:
        source = block.source
        if not isinstance(source, DatabaseSource):
            raise TypeError("JdbcSourceReader received a {} source".format(type(source).__name__))

        connection = self._connections.resolve(source.connection)
        options = build_read_options(source, connection, self._parameters)
        try:
            return self._spark.read.format(JDBC_FORMAT).options(**options).load()
        except Exception as failure:  # noqa: BLE001 - re-raised as a typed error
            raise RuntimeExecutionError([
                ValidationError(
                    ErrorCode.CONNECTION_UNAVAILABLE,
                    pointer("pipeline", "blocks"),
                    "Reading {!r} over {} failed: {}".format(
                        block.name, source.kind, _sanitise(str(failure), connection)
                    ),
                    {"dataframe": block.name, "connection": source.connection},
                )
            ]) from failure


def _sanitise(message: str, connection: Connection) -> str:
    """Remove connection secrets a driver may have echoed into its message."""
    cleaned = message.replace(connection.url, "<url>")
    for value in connection.properties.values():
        if value:
            cleaned = cleaned.replace(value, "***")
    return cleaned.splitlines()[0][:500] if cleaned else ""
