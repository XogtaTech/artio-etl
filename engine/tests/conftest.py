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

from etl_engine.spark_env import configure_environment

#: Set to a Maven coordinate — e.g.
#: `org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0` — to run the
#: target-writer tests against a real Iceberg catalog. It is opt-in because the
#: runtime must match the installed Spark exactly: a runtime built for a
#: different minor version fails at class-load time, and jars cannot be added to
#: a session after it starts.
ICEBERG_PACKAGE_VARIABLE = "ETL_ENGINE_ICEBERG_PACKAGE"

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
    )

    package = os.environ.get(ICEBERG_PACKAGE_VARIABLE)
    if package:
        warehouse = tmp_path_factory.mktemp("iceberg-warehouse")
        builder = (
            builder.config("spark.jars.packages", package)
            .config(
                "spark.sql.catalog.{}".format(ICEBERG_CATALOG),
                "org.apache.iceberg.spark.SparkCatalog",
            )
            .config("spark.sql.catalog.{}.type".format(ICEBERG_CATALOG), "hadoop")
            .config(
                "spark.sql.catalog.{}.warehouse".format(ICEBERG_CATALOG), str(warehouse)
            )
        )

    session = builder.getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    try:
        yield session
    finally:
        session.stop()


@pytest.fixture(scope="session")
def iceberg(spark):
    """The catalog name for tests that need a real table format.

    Skips unless the session was started with a compatible Iceberg runtime; see
    `ICEBERG_PACKAGE_VARIABLE`. Writes are exercised against fakes as well, so
    the absence of a runtime never leaves the write path untested — only the
    commit semantics go unproven.
    """
    if not os.environ.get(ICEBERG_PACKAGE_VARIABLE):
        pytest.skip(
            "set {} to a runtime matching Spark {} to test against Iceberg".format(
                ICEBERG_PACKAGE_VARIABLE, spark.version
            )
        )
    return ICEBERG_CATALOG
