"""Spark session assembly (blueprint row 32).

One place decides what a session is: the JDK and worker interpreter from
`spark_env`, the catalogs from `catalogs`, and the jars a deployment needs on
the classpath. The dry-run CLI and the run CLI both come through here, so a
session that works for one works for the other.

Jar coordinates are configuration, not constants. Cobrix and the Iceberg runtime
must match the installed Spark, and pinning either in code would mean an engine
release for every Spark upgrade. `ETL_ENGINE_PACKAGES` carries them; the
installer writes it.
"""

from __future__ import annotations

import os
from typing import Any, Dict, List, Mapping, Optional

from etl_engine.spark_env import configure_environment

#: Comma-separated Maven coordinates added to every session.
PACKAGES_VARIABLE = "ETL_ENGINE_PACKAGES"

DEFAULT_CONFIGURATION = {
    "spark.ui.enabled": "false",
    "spark.sql.session.timeZone": "UTC",
}


def configured_packages(environ: Optional[Mapping[str, str]] = None) -> List[str]:
    environ = environ if environ is not None else dict(os.environ)
    raw = environ.get(PACKAGES_VARIABLE, "")
    return [part.strip() for part in raw.split(",") if part.strip()]


def build_session(
    master: str = "local[*]",
    application: str = "etl-engine",
    catalogs: Optional[Mapping[str, str]] = None,
    packages: Optional[List[str]] = None,
    configuration: Optional[Mapping[str, str]] = None,
) -> Any:
    """Build a session with the catalogs and jars this deployment needs.

    Packages have to be set before the session starts — a jar cannot join a
    running JVM — which is why catalog wiring happens here rather than at the
    first write.
    """
    configure_environment()
    from pyspark.sql import SparkSession

    builder = SparkSession.builder.master(master).appName(application)
    settings: Dict[str, str] = dict(DEFAULT_CONFIGURATION)
    settings.update(catalogs or {})
    settings.update(configuration or {})

    coordinates = list(packages if packages is not None else configured_packages())
    if coordinates:
        settings["spark.jars.packages"] = ",".join(coordinates)

    for key, value in settings.items():
        builder = builder.config(key, value)

    session = builder.getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    return session


def load_catalogs(path: Optional[str]) -> Dict[str, str]:
    """Read a catalogs file into Spark configuration, or nothing when absent."""
    if not path:
        return {}
    import json
    from pathlib import Path

    from etl_engine.catalogs import load

    return dict(load(json.loads(Path(path).read_text(encoding="utf-8"))))
