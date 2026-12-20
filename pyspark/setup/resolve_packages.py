"""Resolve ETL_ENGINE_PACKAGES into the Ivy cache of the user running this.

The image runs it at build time, as the runtime user, so a container start
does not depend on Maven Central being reachable and the cache sits in that
user's home where Spark looks for it.
"""
import os

from pyspark.sql import SparkSession

packages = os.environ.get("ETL_ENGINE_PACKAGES", "")
session = (
    SparkSession.builder.master("local[1]")
    .appName("resolve-packages")
    .config("spark.jars.packages", packages)
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)
print("resolved:", packages)
session.stop()
