"""Shared fixtures.

Most of the engine is deliberately Spark-free and tested with fakes. The
readers, transforms and writers are not, so this module provides one session
Spark session and skips cleanly when no JDK is present — a contributor without
Java still runs every other test.

Two environment details are handled here rather than in a setup document:

* `JAVA_HOME` is discovered from the usual macOS/Homebrew locations when it is
  not already exported.
* `PYSPARK_PYTHON` is pinned to the interpreter running the tests. Spark
  otherwise launches workers with whatever `python3` is first on `PATH`, which
  on macOS is the system 3.9 and fails on modern type syntax inside PySpark.
"""

from __future__ import annotations

import glob
import os
import subprocess
import sys

import pytest


def discover_java_home() -> str:
    """Return a JDK location, or an empty string when none is available."""
    existing = os.environ.get("JAVA_HOME")
    if existing and os.path.exists(os.path.join(existing, "bin", "java")):
        return existing

    candidates = []
    if sys.platform == "darwin":
        try:
            found = subprocess.run(
                ["/usr/libexec/java_home"], capture_output=True, text=True, timeout=10
            )
            if found.returncode == 0:
                candidates.append(found.stdout.strip())
        except (OSError, subprocess.SubprocessError):
            pass
    candidates.extend(sorted(glob.glob("/opt/homebrew/opt/openjdk*"), reverse=True))
    candidates.extend(sorted(glob.glob("/usr/lib/jvm/*"), reverse=True))

    for candidate in candidates:
        if candidate and os.path.exists(os.path.join(candidate, "bin", "java")):
            return candidate
    return ""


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
    java_home = discover_java_home()
    if not java_home:
        pytest.skip("a JDK is required to start a Spark session")

    os.environ["JAVA_HOME"] = java_home
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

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
