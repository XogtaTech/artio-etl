"""Row 32 check: catalog definitions become Spark configuration.

A mistake here writes to the wrong warehouse, so the mapping is a pure function
and every kind is asserted rather than assumed.
"""

import pytest

from etl_engine.catalogs import (
    DELTA_CATALOG,
    ICEBERG_EXTENSIONS,
    ICEBERG_SPARK_CATALOG,
    load,
    redacted,
    required_packages,
    resolve_value,
    spark_configuration,
)
from etl_engine.errors import ErrorCode, SemanticValidationError

POLARIS = {
    "polaris_prod": {
        "kind": "iceberg-rest",
        "uri": "https://polaris.example.com/api/catalog",
        "warehouse": "prod",
        "token": "${POLARIS_TOKEN}",
    }
}


def test_a_rest_catalog_maps_to_the_iceberg_catalog() -> None:
    configuration = spark_configuration(POLARIS, {"POLARIS_TOKEN": "secret-value"})

    assert configuration["spark.sql.catalog.polaris_prod"] == ICEBERG_SPARK_CATALOG
    assert configuration["spark.sql.catalog.polaris_prod.type"] == "rest"
    assert configuration["spark.sql.catalog.polaris_prod.uri"].endswith("/api/catalog")
    assert configuration["spark.sql.catalog.polaris_prod.warehouse"] == "prod"


def test_iceberg_extensions_are_registered_once() -> None:
    configuration = spark_configuration(
        {**POLARIS, "lake": {"kind": "iceberg-hadoop", "warehouse": "/data/lake"}},
        {"POLARIS_TOKEN": "x"},
    )

    assert configuration["spark.sql.extensions"] == ICEBERG_EXTENSIONS


def test_a_hadoop_catalog_points_at_a_warehouse() -> None:
    configuration = spark_configuration({"lake": {"kind": "iceberg-hadoop", "warehouse": "/data/lake"}})

    assert configuration["spark.sql.catalog.lake.type"] == "hadoop"
    assert configuration["spark.sql.catalog.lake.warehouse"] == "/data/lake"


def test_unity_speaks_the_rest_protocol() -> None:
    configuration = spark_configuration({"unity": {"kind": "unity", "uri": "https://dbc.example.com/api/2.1/unity-catalog/iceberg"}})

    assert configuration["spark.sql.catalog.unity"] == ICEBERG_SPARK_CATALOG
    assert configuration["spark.sql.catalog.unity.type"] == "rest"


def test_a_delta_catalog_uses_its_own_extension() -> None:
    configuration = spark_configuration({"bronze": {"kind": "delta"}})

    assert configuration["spark.sql.catalog.bronze"] == DELTA_CATALOG
    assert "delta" in configuration["spark.sql.extensions"].lower()


def test_nested_options_are_flattened() -> None:
    configuration = spark_configuration({
        "lake": {"kind": "iceberg-hadoop", "options": {"io-impl": "org.apache.iceberg.aws.s3.S3FileIO"}}
    })

    assert configuration["spark.sql.catalog.lake.io-impl"] == "org.apache.iceberg.aws.s3.S3FileIO"


# --- secrets ----------------------------------------------------------------

def test_a_token_is_read_from_the_environment() -> None:
    configuration = spark_configuration(POLARIS, {"POLARIS_TOKEN": "secret-value"})

    assert configuration["spark.sql.catalog.polaris_prod.token"] == "secret-value"


def test_an_inline_token_is_refused() -> None:
    # The catalog file lives beside the pipelines in configuration management;
    # it must not hold anything worth stealing.
    with pytest.raises(SemanticValidationError) as failure:
        spark_configuration({"polaris_prod": {"kind": "iceberg-rest", "token": "hunter2"}})

    assert failure.value.errors[0].code is ErrorCode.UNSUPPORTED_TARGET_COMBINATION
    assert "${VARIABLE}" in failure.value.errors[0].message


def test_a_missing_environment_variable_is_reported() -> None:
    with pytest.raises(SemanticValidationError) as failure:
        spark_configuration(POLARIS, {})

    assert "POLARIS_TOKEN" in failure.value.errors[0].message


def test_a_non_secret_value_needs_no_reference() -> None:
    assert resolve_value("prod", "polaris_prod", "warehouse", {}) == "prod"


def test_configuration_is_redacted_for_logs() -> None:
    configuration = spark_configuration(POLARIS, {"POLARIS_TOKEN": "secret-value"})

    masked = redacted(configuration)

    assert masked["spark.sql.catalog.polaris_prod.token"] == "***"
    assert masked["spark.sql.catalog.polaris_prod.warehouse"] == "prod"


# --- validation -------------------------------------------------------------

def test_an_unknown_kind_is_refused() -> None:
    with pytest.raises(SemanticValidationError) as failure:
        spark_configuration({"lake": {"kind": "glue"}})

    assert "unsupported kind" in failure.value.errors[0].message


def test_a_catalog_name_a_pipeline_could_not_reference_is_refused() -> None:
    with pytest.raises(SemanticValidationError):
        spark_configuration({"Polaris Prod": {"kind": "iceberg-rest"}})


def test_an_empty_document_configures_nothing() -> None:
    assert spark_configuration({}) == {}


def test_a_document_may_wrap_its_catalogs() -> None:
    wrapped = load({"catalogs": {"lake": {"kind": "iceberg-hadoop", "warehouse": "/w"}}})
    bare = load({"lake": {"kind": "iceberg-hadoop", "warehouse": "/w"}})

    assert wrapped == bare


# --- packages ---------------------------------------------------------------

def test_iceberg_kinds_require_the_iceberg_runtime() -> None:
    assert required_packages(POLARIS) == ["iceberg"]


def test_delta_requires_its_own_runtime() -> None:
    assert required_packages({"bronze": {"kind": "delta"}}) == ["delta"]


def test_a_mixed_deployment_needs_both() -> None:
    catalogs = {**POLARIS, "bronze": {"kind": "delta"}}

    assert sorted(required_packages(catalogs)) == ["delta", "iceberg"]


# --- session wiring ---------------------------------------------------------

def test_packages_come_from_the_environment() -> None:
    # Coordinates depend on the installed Spark, so the installer supplies them
    # rather than the code pinning them.
    from etl_engine.session import PACKAGES_VARIABLE, configured_packages

    assert configured_packages({PACKAGES_VARIABLE: "a:b:1, c:d:2"}) == ["a:b:1", "c:d:2"]
    assert configured_packages({}) == []


def test_a_catalogs_file_becomes_session_configuration(tmp_path, monkeypatch) -> None:
    import json

    from etl_engine.session import load_catalogs

    monkeypatch.setenv("POLARIS_TOKEN", "secret-value")
    path = tmp_path / "catalogs.json"
    path.write_text(json.dumps({"catalogs": POLARIS}))

    configuration = load_catalogs(str(path))

    assert configuration["spark.sql.catalog.polaris_prod.token"] == "secret-value"
    assert load_catalogs(None) == {}
