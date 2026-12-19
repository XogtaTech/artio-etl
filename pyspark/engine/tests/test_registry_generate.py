"""Rows 4 and 5: the generator is deterministic and the generated registry is valid.

The golden check runs against a committed catalog snapshot rather than a live
session, so it works without Spark or a JVM. `test_live_spark_catalog_still_matches`
covers the case the snapshot cannot: that Spark still provides what the overlay
allowlists. It uses the shared session from conftest, which skips when no JDK is
installed.
"""

import json
import random
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator
from jsonschema.exceptions import best_match

from etl_engine.registry.generate import (
    CatalogFunction,
    RegistryGenerationError,
    build_registry,
    disabled_reason,
    normalise,
    render,
    short_version,
)

# The curated tier (overlay + Spark catalog snapshot), pinned as a golden: the
# registry these tests were written against. The shipped registries are in
# schemas/ (see etl_engine/repository.py).
CURATED_REGISTRY = Path(__file__).resolve().parent / "golden/curated-registry.json"
REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
ARTIO_ROOT = Path(__file__).resolve().parents[3]
OVERLAY_PATH = ARTIO_ROOT / "schemas/transform-registry.overlay.json"
REGISTRY_PATH = CURATED_REGISTRY
REGISTRY_SCHEMA_PATH = ARTIO_ROOT / "schemas/transform-registry.schema.json"
SNAPSHOT_PATH = ARTIO_ROOT / "schemas/fixtures/registry/spark-catalog.json"


def load(path: Path):
    return json.loads(path.read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def snapshot():
    return load(SNAPSHOT_PATH)


@pytest.fixture(scope="module")
def catalog(snapshot):
    return [
        CatalogFunction(
            name=item["name"], class_name=item["className"], description=item["description"]
        )
        for item in snapshot["functions"]
    ]


@pytest.fixture(scope="module")
def overlay():
    return load(OVERLAY_PATH)


def test_golden_registry_is_reproducible(catalog, overlay, snapshot) -> None:
    generated = render(build_registry(catalog, overlay, snapshot["sparkVersion"]))

    assert generated == REGISTRY_PATH.read_text(encoding="utf-8"), (
        "golden/curated-registry.json is stale; regenerate with "
        "python -m etl_engine.registry.generate --output engine/tests/golden/curated-registry.json"
    )


def test_generated_registry_validates_and_names_are_unique() -> None:
    schema = load(REGISTRY_SCHEMA_PATH)
    registry = load(REGISTRY_PATH)

    errors = list(Draft202012Validator(schema).iter_errors(registry))
    assert not errors, best_match(iter(errors)).message

    names = [function["name"] for function in registry["functions"]]
    assert len(names) == len(set(names))


def test_output_does_not_depend_on_catalog_order(catalog, overlay, snapshot) -> None:
    shuffled = list(catalog)
    random.Random(1234).shuffle(shuffled)

    assert build_registry(shuffled, overlay, snapshot["sparkVersion"]) == build_registry(
        catalog, overlay, snapshot["sparkVersion"]
    )


def test_functions_are_sorted_by_group_then_name(catalog, overlay, snapshot) -> None:
    registry = build_registry(catalog, overlay, snapshot["sparkVersion"])
    keys = [(function["group"], function["name"]) for function in registry["functions"]]

    assert keys == sorted(keys)


def test_overlay_name_missing_from_the_catalog_is_an_error(catalog, overlay, snapshot) -> None:
    widened = {"version": "1.0", "functions": dict(overlay["functions"])}
    widened["functions"]["not_a_spark_function"] = {
        "group": "string",
        "description": "invented",
        "returnType": "string",
        "arguments": [],
        "inputTypes": ["string"],
    }

    with pytest.raises(RegistryGenerationError) as failure:
        build_registry(catalog, widened, snapshot["sparkVersion"])

    assert "not_a_spark_function" in str(failure.value)


def test_curated_tier_is_exactly_the_overlay(catalog, overlay, snapshot) -> None:
    registry = build_registry(catalog, overlay, snapshot["sparkVersion"])
    curated = {
        function["name"] for function in registry["functions"] if function.get("curated", True)
    }

    assert curated == set(overlay["functions"])


def test_custom_tier_carries_a_signature_and_no_invented_arguments(catalog, overlay, snapshot) -> None:
    registry = build_registry(catalog, overlay, snapshot["sparkVersion"])
    custom = [f for f in registry["functions"] if not f.get("curated", True)]

    assert custom, "the custom tier should not be empty"
    for function in custom:
        # Autocomplete and hover need these; argument metadata must not be faked.
        assert function["signature"].startswith(function["name"] + "(")
        assert function["description"]
        assert "arguments" not in function
        assert function["group"] == "custom"


def test_unsafe_functions_reach_neither_tier(catalog, overlay, snapshot) -> None:
    registry = build_registry(catalog, overlay, snapshot["sparkVersion"])
    exposed = {function["name"] for function in registry["functions"]}

    for name in (
        "rand", "uuid", "current_timestamp", "input_file_name", "count",
        "collect_list", "explode", "stack", "reflect", "java_method",
        # Lambdas cannot be expressed as tagged arguments.
        "aggregate", "transform", "filter", "reduce", "zip_with",
        # Key material must never appear in pipeline JSON.
        "aes_encrypt", "aes_decrypt",
    ):
        assert name not in exposed, "{} must not be exposed".format(name)


def test_operators_are_not_exposed(catalog, overlay, snapshot) -> None:
    # `%` and `!` are catalog entries but are not callable through `fn`.
    registry = build_registry(catalog, overlay, snapshot["sparkVersion"])
    assert all(
        function["name"].replace("_", "a").isalnum() for function in registry["functions"]
    )


def test_discovery_does_not_expose_the_whole_catalog(catalog, overlay, snapshot) -> None:
    registry = build_registry(catalog, overlay, snapshot["sparkVersion"])

    assert len(registry["functions"]) < len(catalog)


@pytest.mark.parametrize(
    "name,expected",
    [
        ("rand", "nondeterministic"),
        ("uuid", "nondeterministic"),
        ("current_timestamp", "session-dependent"),
        ("current_user", "session-dependent"),
        ("input_file_name", "file"),
        ("count", "aggregate"),
        ("collect_list", "aggregate"),
        ("explode", "generator"),
        ("stack", "generator"),
        ("reflect", "internal"),
    ],
)
def test_unsafe_catalog_functions_are_classified(snapshot, name, expected) -> None:
    entry = next((item for item in snapshot["functions"] if item["name"] == name), None)
    assert entry is not None, "{} is missing from the catalog snapshot".format(name)

    function = CatalogFunction(
        name=entry["name"], class_name=entry["className"], description=entry["description"]
    )
    assert disabled_reason(function) == expected


def test_curated_but_unsafe_function_is_emitted_disabled(snapshot) -> None:
    # Curation alone does not enable a function; classification still applies.
    overlay = {
        "version": "1.0",
        "functions": {
            "rand": {
                "group": "math",
                "description": "Random value.",
                "returnType": "number",
                "arguments": [],
                "inputTypes": ["any"],
            }
        },
    }
    catalog = [CatalogFunction(name="rand", class_name="org.apache.spark.sql.catalyst.expressions.Rand")]

    registry = build_registry(catalog, overlay, snapshot["sparkVersion"])

    assert registry["functions"][0]["enabled"] is False
    assert registry["functions"][0]["disabledReason"] == "nondeterministic"


def test_safe_curated_functions_are_enabled(catalog, overlay, snapshot) -> None:
    registry = build_registry(catalog, overlay, snapshot["sparkVersion"])

    assert all(function["enabled"] for function in registry["functions"])
    assert all("disabledReason" not in function for function in registry["functions"])


def test_descriptions_are_whitespace_normalised(catalog, snapshot) -> None:
    overlay = {
        "version": "1.0",
        "functions": {
            "lower": {
                "group": "string",
                "description": "  Lowercases\n\tthe   column.  ",
                "returnType": "string",
                "arguments": [],
                "inputTypes": ["string"],
            }
        },
    }

    registry = build_registry(catalog, overlay, snapshot["sparkVersion"])
    lower = next(f for f in registry["functions"] if f["name"] == "lower" and f.get("curated", True))

    assert lower["description"] == "Lowercases the column."
    assert normalise("a \n b\t\tc ") == "a b c"


@pytest.mark.parametrize(
    "version,expected", [("4.2.0", "4.2"), ("4.2", "4.2"), ("3.5.1-amzn", "3.5")]
)
def test_short_version(version, expected) -> None:
    assert short_version(version) == expected


@pytest.mark.parametrize("version", ["", "four.two", "4"])
def test_unrecognised_version_is_an_error(version) -> None:
    with pytest.raises(RegistryGenerationError):
        short_version(version)


def test_rendered_output_ends_with_a_newline(catalog, overlay, snapshot) -> None:
    assert render(build_registry(catalog, overlay, snapshot["sparkVersion"])).endswith("}\n")


def test_live_spark_catalog_still_matches(spark, overlay, snapshot) -> None:
    # Guards the one thing the snapshot cannot: that the installed Spark still
    # provides every allowlisted function. The session comes from conftest, so
    # it is discovered rather than requiring an exported JAVA_HOME.
    import pyspark

    from etl_engine.registry.generate import read_spark_catalog

    recorded = snapshot["sparkVersion"].rsplit(".", 1)[0]
    if tuple(map(int, short_version(spark.version).split("."))) < tuple(map(int, recorded.split("."))):
        # The floor (Spark 3.5, Cloudera Base 7.3.1 SP3) runs the engine, not the
        # registry generator: the snapshot is of the newest Spark supported.
        pytest.skip("the registry snapshot is of Spark {}; this is Spark {}".format(recorded, spark.version))
    live = read_spark_catalog(spark)

    assert short_version(spark.version) == snapshot["sparkVersion"].rsplit(".", 1)[0]
    missing = sorted(set(overlay["functions"]) - {item.name for item in live})
    assert not missing, "installed Spark {} lacks: {}".format(pyspark.__version__, missing)


@pytest.mark.parametrize("name", ["artio_detokenize", "artio_decrypt", "artio_anything"])
def test_artio_session_functions_never_enter_the_registry(name) -> None:
    # register(spark) adds functions that reach a vault; a registry generated in
    # such a session must still refuse them, by name.
    function = CatalogFunction(name=name, class_name="org.apache.spark.sql.execution.python.UserDefinedPythonFunction")
    assert disabled_reason(function) == "network/credential-bearing"
