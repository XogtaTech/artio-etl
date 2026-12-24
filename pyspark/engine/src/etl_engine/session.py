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
from etl_engine.spark_packages import ICEBERG_JAR_VARIABLE

#: Comma-separated Maven coordinates added to every session.
PACKAGES_VARIABLE = "ETL_ENGINE_PACKAGES"

DEFAULT_CONFIGURATION = {
    "spark.ui.enabled": "false",
    "spark.sql.session.timeZone": "UTC",
    # Each executor's JVM too: see _utc_jvm.
    "spark.executorEnv.TZ": "UTC",
    # A table created without USING is a data-source table, as on Spark 4.
    # Spark 3.5 (Cloudera Base 7.3.1 SP3 ships 3.5.4) makes it a Hive text table.
    "spark.sql.legacy.createHiveTableByDefault": "false",
}


def configured_packages(environ: Optional[Mapping[str, str]] = None) -> List[str]:
    environ = environ if environ is not None else dict(os.environ)
    raw = environ.get(PACKAGES_VARIABLE, "")
    return [part.strip() for part in raw.split(",") if part.strip()]


def configured_iceberg_jar(environ: Optional[Mapping[str, str]] = None) -> str:
    environ = environ if environ is not None else dict(os.environ)
    return environ.get(ICEBERG_JAR_VARIABLE, "").strip()


def runtime_jar_configuration(
    packages: List[str], environ: Optional[Mapping[str, str]] = None
) -> Dict[str, str]:
    settings = {}
    if packages:
        settings["spark.jars.packages"] = ",".join(packages)
    iceberg_jar = configured_iceberg_jar(environ)
    has_iceberg_package = any(
        coordinate.startswith("org.apache.iceberg:iceberg-spark-runtime-")
        for coordinate in packages
    )
    if iceberg_jar and has_iceberg_package:
        raise ValueError(
            "{} cannot be combined with an Iceberg runtime in {}".format(
                ICEBERG_JAR_VARIABLE, PACKAGES_VARIABLE
            )
        )
    if iceberg_jar:
        if not os.path.isfile(iceberg_jar) and environ is None:
            raise FileNotFoundError("{} names {}, which does not exist".format(ICEBERG_JAR_VARIABLE, iceberg_jar))
        settings["spark.jars"] = iceberg_jar
    return settings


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
    settings.update(runtime_jar_configuration(coordinates))
    # The reveal jar and its extension (contract 1.12 `reveal`), when the jar is
    # named or built: with it, a document that reveals runs through the JVM
    # functions; without it, such a document fails with REVEAL_FAILED.
    from etl_engine.reveal.spark import session_configuration

    settings.update(session_configuration(settings))

    for key, value in settings.items():
        builder = builder.config(key, value)

    session = builder.getOrCreate()
    _utc_jvm(session)
    session.sparkContext.setLogLevel("ERROR")
    return session


def _utc_jvm(session: Any) -> None:
    """Make the driver JVM's default time zone UTC, as the session's is.

    A JDBC timestamp with no zone passes through java.sql.Timestamp, which reads
    it in the JVM's default zone, while Spark writes the bound of a filter it
    pushes down in the session's. With a host in Kolkata and a session in UTC
    the two were 5:30 apart: `updated_at >= '2026-06-01 12:00:00'` left out the
    rows from 12:00 to 17:30, and the ones it read carried another time.
    `spark.executorEnv.TZ` does the same for executors in JVMs of their own.
    """
    zones = session.sparkContext._jvm.java.util.TimeZone
    zones.setDefault(zones.getTimeZone("UTC"))


def load_catalogs(path: Optional[str]) -> Dict[str, str]:
    """Read a catalogs file into Spark configuration, or nothing when absent."""
    if not path:
        return {}
    import json
    from pathlib import Path

    from etl_engine.catalogs import load

    return dict(load(json.loads(Path(path).read_text(encoding="utf-8"))))
