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
    SemanticValidationError,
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
    #: The base location of a file store when it differs from ``url``; it
    #: wins over ``url`` for file sources, as on the Go engine.
    base_path: str = ""
    #: The environment's statement about where the connection leads, checked
    #: when the file is read. This engine writes lake tables only, so no
    #: delivery reads it here.
    egress: str = ""

    @property
    def location(self) -> str:
        """The base a file source's path is joined to: basePath, else url."""
        return self.base_path or self.url

    def __repr__(self) -> str:
        # Redacted deliberately: this object ends up in exception context.
        return "Connection(name={!r}, properties=<{} redacted>)".format(
            self.name, len(self.properties)
        )


class ConnectionResolver(Protocol):
    def resolve(self, name: str) -> Connection:
        ...


#: The keys of the connections file, the same closed lists the Go engine and
#: artio-run read (artio-ingest's docs/config-keys.json, copied to
#: testdata/config/config-keys.json, which tests/test_connections_strict.py
#: compares these with). Any other key is refused, naming it and the file: a
#: misspelled egress or TLS setting is an error, never a setting quietly
#: left out.
FILE_KEYS = ("connections",)
ENTRY_KEYS = ("url", "urlRef", "driver", "properties", "propertiesRef", "basePath", "egress")
EGRESS = ("protected", "permitted")
#: The closed property lists of the drivers Artio implements itself, checked
#: in properties and propertiesRef. Any other driver, or none, takes its own
#: client settings (a JDBC driver's, say) as given.
DRIVER_PROPERTIES = {
    "kafka": ("brokers", "tls", "tls_ca", "sasl_mechanism", "username", "password",
              "transaction_timeout", "delivery_timeout"),
    "file": ("file_mode",),
    "sftp": ("user", "password", "private_key", "private_key_passphrase", "known_hosts", "file_mode"),
}
#: Secret references (env:, file:, vault:, awssm:, azkv:) are resolved by the
#: Go engine and artio-run. This engine does not resolve them, so an entry
#: that uses one is refused rather than run without the value it names.
UNRESOLVED = ("urlRef", "propertiesRef")


def _refuse(source: str, path: str, message: str, **details: Any) -> None:
    where = "{}: ".format(source) if source else ""
    raise SemanticValidationError([
        ValidationError(
            ErrorCode.MALFORMED_CONNECTIONS,
            path,
            where + message,
            dict(details, file=source) if source else details,
        )
    ])


def _string(value: Any, source: str, path: str, what: str) -> str:
    """A string field as Go decodes it: absent or null is empty, anything but
    a string is refused."""
    if value is None:
        return ""
    if not isinstance(value, str):
        _refuse(source, path, "{} is not a string.".format(what))
    return value


def _strings(value: Any, source: str, path: str, what: str) -> Dict[str, str]:
    """A map of string to string, as Go decodes it."""
    if value is None:
        return {}
    if not isinstance(value, Mapping):
        _refuse(source, path, "{} is not an object.".format(what))
    out: Dict[str, str] = {}
    for key, item in value.items():
        if not isinstance(item, str):
            _refuse(source, path + pointer(key), '{}: "{}" is not a string.'.format(what, key), key=key)
        out[key] = item
    return out


def parse_connections(document: Any, source: str = "") -> Dict[str, Connection]:
    """Read a connections document into resolved connections, strictly.

    The shape is the one artio-etl and artio-run read (artio-ingest's
    docs/CONFIG-FILES.md):

        {"connections": {"oracle_crm": {"url": ..., "driver": ..., "properties": {...}}}}

    A key outside the closed lists above, a value of the wrong type, an egress
    that is neither protected nor permitted, a property an Artio driver does
    not take, and a secret reference this engine cannot resolve are each
    refused with MALFORMED_CONNECTIONS, naming the key and ``source`` (the
    file). ``egress`` is checked and has nothing to act on here: every target
    of this engine is a lake table, held to its catalog's entry
    (etl_engine.egress).

    The file carries credentials, so it belongs in a mounted secret — never in
    the pipeline repository, which is exactly why a pipeline names a connection
    instead of describing one.
    """
    if not isinstance(document, Mapping):
        _refuse(source, "", "the connections file is not an object.")
    for key in sorted(document):
        if key not in FILE_KEYS:
            _refuse(source, pointer(key), 'the connections file: unknown key "{}"; the keys are {}.'.format(
                key, ", ".join(FILE_KEYS)), key=key)
    entries = document.get("connections")
    if entries is None:
        entries = {}
    if not isinstance(entries, Mapping):
        _refuse(source, pointer("connections"), '"connections" is not an object.')
    connections: Dict[str, Connection] = {}
    for name in sorted(entries):
        entry = entries[name]
        where = 'connections entry "{}"'.format(name)
        at = pointer("connections", name)
        if not isinstance(entry, Mapping):
            _refuse(source, at, "{} is not an object.".format(where), connection=name)
        for key in sorted(entry):
            if key not in ENTRY_KEYS:
                _refuse(source, at + pointer(key), '{}: unknown key "{}"; the keys are {}.'.format(
                    where, key, ", ".join(ENTRY_KEYS)), connection=name, key=key)
        url = _string(entry.get("url"), source, at + pointer("url"), where + ": url")
        url_ref = _string(entry.get("urlRef"), source, at + pointer("urlRef"), where + ": urlRef")
        driver = _string(entry.get("driver"), source, at + pointer("driver"), where + ": driver")
        base_path = _string(entry.get("basePath"), source, at + pointer("basePath"), where + ": basePath")
        egress = _string(entry.get("egress"), source, at + pointer("egress"), where + ": egress")
        properties = _strings(entry.get("properties"), source, at + pointer("properties"), where + ": properties")
        properties_ref = _strings(
            entry.get("propertiesRef"), source, at + pointer("propertiesRef"), where + ": propertiesRef")
        if egress not in ("",) + EGRESS:
            _refuse(source, at + pointer("egress"), '{}: egress "{}"; it is protected or permitted.'.format(
                where, egress), connection=name, egress=egress)
        allowed = DRIVER_PROPERTIES.get(driver.strip().lower())
        if allowed is not None:
            for field_name, values in (("properties", properties), ("propertiesRef", properties_ref)):
                for key in sorted(values):
                    if key not in allowed:
                        _refuse(source, at + pointer(field_name, key),
                                '{}: unknown {} key "{}" for driver "{}"; it takes {}.'.format(
                                    where, field_name, key, driver.strip().lower(), ", ".join(allowed)),
                                connection=name, key=key)
        for key, given in (("urlRef", url_ref), ("propertiesRef", properties_ref)):
            if given:
                _refuse(source, at + pointer(key),
                        "{}: {} names a secret reference, which this engine does not resolve; "
                        "give the value in {} (the file belongs in a mounted secret) or run the "
                        "pipeline on artio-etl.".format(where, key, "url" if key == "urlRef" else "properties"),
                        connection=name, key=key)
        connections[name] = Connection(
            name=name,
            url=url,
            driver=driver or None,
            properties=properties,
            base_path=base_path,
            egress=egress,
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
