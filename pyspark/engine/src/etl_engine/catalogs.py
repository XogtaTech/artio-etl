"""Catalog wiring (blueprint row 32, docs/SPEC.md §8).

A pipeline names a catalog — `polaris_prod` — and nothing else. What that name
resolves to, a Polaris REST endpoint or a Unity Catalog workspace or a directory
on a laptop, is deployment configuration, which is why the same pipeline JSON
runs in all three without an edit.

This module is the translation: catalog definitions in, Spark configuration out.
It is a pure function, so the mapping is testable without starting a session and
a mistake shows up as a failing assertion rather than as a run that quietly
wrote to the wrong warehouse.

Credentials follow the same rule as connections: they belong in the environment
or a mounted secret, never in the catalog file next to the pipelines. A token
that appears inline is refused.
"""

from __future__ import annotations

import os
import re
from typing import Any, Dict, Iterable, List, Mapping, Optional

from etl_engine.errors import (
    ErrorCode,
    SemanticValidationError,
    ValidationError,
    pointer,
)

ICEBERG_SPARK_CATALOG = "org.apache.iceberg.spark.SparkCatalog"
ICEBERG_EXTENSIONS = "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
DELTA_EXTENSIONS = "io.delta.sql.DeltaSparkSessionExtension"
DELTA_CATALOG = "org.apache.spark.sql.delta.catalog.DeltaCatalog"

#: Catalog kinds the engine knows how to wire.
REST = "iceberg-rest"
HADOOP = "iceberg-hadoop"
UNITY = "unity"
DELTA = "delta"

SUPPORTED_KINDS = (REST, HADOOP, UNITY, DELTA)

CATALOG_NAME = re.compile(r"^[a-z][a-z0-9_]*$")

#: Values that look like a credential rather than a reference to one.
SECRET_KEY = re.compile(r"token|secret|password|credential|private[-_]?key", re.IGNORECASE)

#: `${VAR}` in a catalog value reads from the environment at session build.
ENVIRONMENT_REFERENCE = re.compile(r"^\$\{([A-Z][A-Z0-9_]*)\}$")


def _fail(message: str, name: str, **details) -> None:
    raise SemanticValidationError([
        ValidationError(
            ErrorCode.UNSUPPORTED_TARGET_COMBINATION,
            pointer("catalogs", name),
            message,
            details,
        )
    ])


def resolve_value(value: Any, name: str, key: str, environ: Mapping[str, str]) -> str:
    """Resolve `${VAR}` against the environment; refuse an inline secret.

    A secret-shaped key must be a reference, so the catalog file can live beside
    the pipelines in configuration management without holding anything worth
    stealing.
    """
    text = str(value)
    reference = ENVIRONMENT_REFERENCE.match(text)
    if reference is not None:
        variable = reference.group(1)
        resolved = environ.get(variable)
        if resolved is None:
            _fail(
                "Catalog {!r} refers to {} which is not set.".format(name, variable),
                name,
                variable=variable,
            )
        return str(resolved)
    if SECRET_KEY.search(key):
        _fail(
            "Catalog {!r} sets {!r} inline; use ${{VARIABLE}} and supply it from the "
            "environment.".format(name, key),
            name,
            option=key,
        )
    return text


def spark_configuration(
    catalogs: Mapping[str, Mapping[str, Any]],
    environ: Optional[Mapping[str, str]] = None,
) -> Dict[str, str]:
    """Translate catalog definitions into Spark configuration entries.

    The input mirrors what the control plane will serve:

        {"polaris_prod": {"kind": "iceberg-rest", "uri": "https://…",
                          "warehouse": "prod", "token": "${POLARIS_TOKEN}"}}
    """
    environ = environ if environ is not None else dict(os.environ)
    configuration: Dict[str, str] = {}
    extensions: List[str] = []

    for name in sorted(catalogs):
        definition = catalogs[name]
        if not CATALOG_NAME.match(name):
            _fail("Catalog name {!r} is not a plain identifier.".format(name), name)

        kind = str(definition.get("kind", ""))
        if kind not in SUPPORTED_KINDS:
            _fail(
                "Catalog {!r} has unsupported kind {!r}; expected one of {}.".format(
                    name, kind, ", ".join(SUPPORTED_KINDS)
                ),
                name,
                kind=kind,
                supported=list(SUPPORTED_KINDS),
            )

        # `egress` is Artio's statement about where the catalog's tables live
        # (etl_engine.egress), not a Spark setting.
        egress = definition.get("egress", "")
        if egress not in ("", "protected", "permitted"):
            _fail(
                "Catalog {!r} has egress {!r}; expected protected or permitted.".format(name, egress),
                name,
                egress=egress,
            )
        prefix = "spark.sql.catalog.{}".format(name)
        options = {
            key: value for key, value in definition.items() if key not in {"kind", "options", "egress"}
        }
        options.update(definition.get("options", {}) or {})

        if kind in (REST, HADOOP, UNITY):
            configuration[prefix] = ICEBERG_SPARK_CATALOG
            if ICEBERG_EXTENSIONS not in extensions:
                extensions.append(ICEBERG_EXTENSIONS)
        if kind == REST:
            configuration["{}.type".format(prefix)] = "rest"
        elif kind == HADOOP:
            configuration["{}.type".format(prefix)] = "hadoop"
        elif kind == UNITY:
            # Unity Catalog speaks the Iceberg REST protocol; only the endpoint
            # and the credential differ.
            configuration["{}.type".format(prefix)] = "rest"
        elif kind == DELTA:
            configuration[prefix] = DELTA_CATALOG
            if DELTA_EXTENSIONS not in extensions:
                extensions.append(DELTA_EXTENSIONS)

        for key, value in sorted(options.items()):
            configuration["{}.{}".format(prefix, key)] = resolve_value(value, name, key, environ)

    if extensions:
        configuration["spark.sql.extensions"] = ",".join(extensions)
    return configuration


def load(document: Mapping[str, Any], environ: Optional[Mapping[str, str]] = None) -> Dict[str, str]:
    """Read a catalogs document — `{"catalogs": {...}}` or the mapping itself."""
    catalogs = document.get("catalogs", document)
    return spark_configuration(catalogs, environ)


def redacted(configuration: Mapping[str, str]) -> Dict[str, str]:
    """A copy safe to log or record in a manifest."""
    return {
        key: ("***" if SECRET_KEY.search(key) else value)
        for key, value in configuration.items()
    }


def required_packages(catalogs: Mapping[str, Mapping[str, Any]]) -> List[str]:
    """Maven coordinates the configured catalogs need on the classpath.

    Returned rather than hard-coded into a session builder because the correct
    coordinate depends on the installed Spark, which the installer knows and
    this module does not.
    """
    kinds = {str(definition.get("kind", "")) for definition in catalogs.values()}
    packages: List[str] = []
    if kinds & {REST, HADOOP, UNITY}:
        packages.append("iceberg")
    if DELTA in kinds:
        packages.append("delta")
    return packages


def names(catalogs: Iterable[str]) -> List[str]:
    return sorted(catalogs)
