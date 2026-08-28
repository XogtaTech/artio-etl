import pytest

from etl_engine.session import configured_iceberg_jar, runtime_jar_configuration


def test_a_source_built_iceberg_jar_is_added_before_spark_starts() -> None:
    environ = {"ETL_ENGINE_ICEBERG_JAR": " /opt/iceberg/spark-4.2.jar "}

    assert configured_iceberg_jar(environ) == "/opt/iceberg/spark-4.2.jar"
    assert runtime_jar_configuration([], environ) == {
        "spark.jars": "/opt/iceberg/spark-4.2.jar"
    }


def test_a_source_built_jar_and_maven_iceberg_runtime_are_ambiguous() -> None:
    packages = [
        "org.apache.iceberg:iceberg-spark-runtime-4.2_2.13:1.12.0"
    ]

    with pytest.raises(ValueError, match="cannot be combined"):
        runtime_jar_configuration(
            packages, {"ETL_ENGINE_ICEBERG_JAR": "/opt/iceberg/runtime.jar"}
        )