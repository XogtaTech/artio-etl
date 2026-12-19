"""Shared fixtures.

Most of the engine is deliberately Spark-free and tested with fakes. The
readers, transforms and writers are not, so this module provides one session
Spark session and skips cleanly when no JDK is present — a contributor without
Java still runs every other test.

JDK discovery and worker-interpreter pinning come from
`etl_engine.spark_env`, which the dry-run CLI uses too: an environment problem
should not behave differently under pytest than it does for an operator.
"""

from __future__ import annotations

import os

import pytest

from etl_engine import compat
from etl_engine.catalogs import ICEBERG_EXTENSIONS
from etl_engine.spark_env import configure_environment
from etl_engine.spark_packages import (
    COBRIX_PACKAGE_VARIABLE,
    DEEQU_PACKAGE_VARIABLE,
    ICEBERG_JAR_VARIABLE,
    ICEBERG_PACKAGE_VARIABLE,
    SPARK_PACKAGE_VARIABLES,
)

#: Set to a Maven coordinate — e.g.
#: `org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0` — to run the
#: target-writer tests against a real Iceberg catalog. It is opt-in because the
#: runtime must match the installed Spark exactly: a runtime built for a
#: different minor version fails at class-load time, and jars cannot be added to
#: a session after it starts.
#: Catalog name the Iceberg-backed tests use.
ICEBERG_CATALOG = "lake"


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    """A local Spark session, or a skip when no JDK is installed."""
    pytest.importorskip("pyspark")
    if not configure_environment():
        pytest.skip("a JDK is required to start a Spark session")

    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.master("local[1]")
        .appName("etl-engine-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.legacy.createHiveTableByDefault", "false")
    )

    # Jars cannot join a running JVM, so every package a test might need is
    # resolved here, before the one session starts.
    packages = [
        os.environ.get(variable)
        for variable in SPARK_PACKAGE_VARIABLES
    ]
    coordinates = ",".join(package for package in packages if package)
    if coordinates:
        builder = builder.config("spark.jars.packages", coordinates)

    package = os.environ.get(ICEBERG_PACKAGE_VARIABLE)
    jar = os.environ.get(ICEBERG_JAR_VARIABLE)
    if package and jar:
        raise pytest.UsageError(
            "set only one of {} and {}".format(
                ICEBERG_PACKAGE_VARIABLE, ICEBERG_JAR_VARIABLE
            )
        )
    # The Artio reveal jar, when it is built: contract 1.12 `reveal` and the SQL
    # functions run through it (tests/test_reveal.py skips without it).
    from etl_engine.reveal.spark import session_configuration

    reveal = session_configuration({"spark.jars": jar or ""})
    if reveal:
        builder = builder.config("spark.sql.extensions", reveal["spark.sql.extensions"])
    jars = reveal.get("spark.jars", jar)
    if jars:
        builder = builder.config("spark.jars", jars)
    if package or jar:
        warehouse = tmp_path_factory.mktemp("iceberg-warehouse")
        builder = (
            builder
            .config(
                "spark.sql.catalog.{}".format(ICEBERG_CATALOG),
                "org.apache.iceberg.spark.SparkCatalog",
            )
            .config("spark.sql.catalog.{}.type".format(ICEBERG_CATALOG), "hadoop")
            # As etl_engine.catalogs registers them for an Iceberg catalog: on
            # Spark 3.3 (the floor) MERGE INTO needs Iceberg's SQL extensions.
            .config("spark.sql.extensions", ",".join(
                [ICEBERG_EXTENSIONS] + ([reveal["spark.sql.extensions"]] if reveal else [])))
            .config(
                "spark.sql.catalog.{}.warehouse".format(ICEBERG_CATALOG), str(warehouse)
            )
        )

    session = builder.getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    if not compat.python_functions_serialise(session):
        # Spark 3.3 on Python 3.11 cannot ship a Python function, which local
        # rows need; the tests' rows are built the way the engine builds its own.
        native = session.createDataFrame

        def create_dataframe(data, schema=None, *rest, **options):
            if rest or options or not isinstance(data, (list, tuple)):
                return native(data, schema, *rest, **options)
            return compat.create_dataframe(session, data, schema)

        session.createDataFrame = create_dataframe
    try:
        yield session
    finally:
        session.stop()


@pytest.fixture(scope="session")
def iceberg(spark):
    """The catalog name for tests that need a real table format.

    Skips unless the session was started with a compatible Iceberg Maven
    package or source-built JAR. Writes are exercised against fakes as well, so
    the absence of a runtime never leaves the write path untested — only the
    commit semantics go unproven.
    """
    if not (
        os.environ.get(ICEBERG_PACKAGE_VARIABLE)
        or os.environ.get(ICEBERG_JAR_VARIABLE)
    ):
        if spark.version.startswith("4.2"):
            pytest.skip(
                "Iceberg on Spark 4.2 is opt-in: set {} to the pinned main build (ea73769) "
                "source build, or set {} when a compatible release exists".format(
                    ICEBERG_JAR_VARIABLE, ICEBERG_PACKAGE_VARIABLE
                )
            )
        pytest.skip(
            "set {} to a runtime matching Spark {} to test against Iceberg".format(
                ICEBERG_PACKAGE_VARIABLE, spark.version
            )
        )
    return ICEBERG_CATALOG


@pytest.fixture(scope="session")
def deequ(spark):
    """The shared session, once Deequ is known to be on its classpath.

    Deequ cannot be added to a session that has already started, so it is the
    same session as everything else — asked for up front or not at all.
    """
    if not os.environ.get(DEEQU_PACKAGE_VARIABLE):
        pytest.skip(
            "set {} (e.g. com.amazon.deequ:deequ:2.0.18-spark-4.1) to run Deequ".format(
                DEEQU_PACKAGE_VARIABLE
            )
        )
    return spark
