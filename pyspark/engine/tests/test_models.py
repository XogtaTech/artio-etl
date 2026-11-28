"""Row 7 check: parsing is faithful and the result is immutable.

The round-trip test is the important one. The UI writes a document, the engine
parses it, and the API writes it back; any field the model silently drops would
be lost on the next save. Running it over the real examples means the check
grows automatically as examples are added.
"""

import json
from pathlib import Path

import pytest

from etl_engine.models import (
    ArgumentKind,
    BlockSpec,
    ColumnSpec,
    DatabaseMode,
    DatabaseSource,
    FileFormat,
    FileSource,
    JoinType,
    LoadMode,
    PipelineDefinition,
    SourceKind,
    TableSource,
    TargetFormat,
    parse_pipeline,
    parse_source,
)

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
ARTIO_ROOT = Path(__file__).resolve().parents[3]
EXAMPLES = sorted((ARTIO_ROOT / "examples").glob("*.pipeline.json"))


def load(path: Path):
    return json.loads(path.read_text(encoding="utf-8"))


@pytest.mark.parametrize("path", EXAMPLES, ids=lambda path: path.stem)
def test_examples_round_trip_without_loss(path: Path) -> None:
    document = load(path)

    assert parse_pipeline(document).to_dict() == document


@pytest.mark.parametrize("path", EXAMPLES, ids=lambda path: path.stem)
def test_parsing_is_idempotent(path: Path) -> None:
    once = parse_pipeline(load(path))
    twice = parse_pipeline(once.to_dict())

    assert once == twice


def test_design_metadata_is_preserved(path=None) -> None:
    document = load(ARTIO_ROOT / "examples/orders_cdc_load.pipeline.json")
    pipeline = parse_pipeline(document)

    # Planning ignores design, but the UI must read back what it wrote.
    assert pipeline.design is not None
    assert pipeline.design["viewport"]["zoom"] == 1
    assert pipeline.design["nodes"]["df_orders"]["x"] == 120
    assert pipeline.to_dict()["pipeline"]["design"] == document["pipeline"]["design"]


def test_design_is_deeply_immutable() -> None:
    pipeline = parse_pipeline(load(ARTIO_ROOT / "examples/orders_cdc_load.pipeline.json"))

    with pytest.raises(TypeError):
        pipeline.design["nodes"] = {}  # type: ignore[index]
    with pytest.raises(TypeError):
        pipeline.design["nodes"]["df_orders"]["x"] = 5  # type: ignore[index]


def test_definition_is_frozen() -> None:
    pipeline = parse_pipeline(load(EXAMPLES[0]))

    with pytest.raises(Exception):
        pipeline.name = "renamed"  # type: ignore[misc]


def test_source_dispatch_matches_the_discriminator() -> None:
    database = parse_source({
        "kind": "jdbc", "connection": "crm", "mode": "sql", "sql": "SELECT 1"
    })
    file_source = parse_source({
        "kind": "file", "connection": "landing", "format": "parquet", "path": "a/*.parquet"
    })

    assert isinstance(database, DatabaseSource)
    assert database.kind is SourceKind.JDBC
    assert database.mode is DatabaseMode.SQL
    assert isinstance(file_source, FileSource)
    assert file_source.format is FileFormat.PARQUET


@pytest.mark.parametrize("kind", ["iceberg", "delta"])
def test_table_source_dispatch_preserves_catalog_identity(kind) -> None:
    document = {
        "kind": kind,
        "catalog": "bronze",
        "table": "sales.orders",
        "options": {"snapshot-id": 42} if kind == "iceberg" else {"versionAsOf": 3},
    }

    source = parse_source(document)

    assert isinstance(source, TableSource)
    assert source.kind is SourceKind(kind)
    assert source.to_dict() == document


def test_column_output_name_prefers_the_alias() -> None:
    plain = ColumnSpec.parse({"name": "order_ts", "type": "string", "keep": True})
    aliased = ColumnSpec.parse(
        {"name": "order_ts", "type": "string", "keep": True, "alias": "order_date"}
    )

    assert plain.output_name == "order_ts"
    assert aliased.output_name == "order_date"


def test_transform_arguments_are_typed() -> None:
    column = ColumnSpec.parse({
        "name": "order_ts",
        "type": "string",
        "keep": True,
        "transform": {
            "fn": "to_date",
            "args": [{"kind": "literal", "value": "yyyy-MM-dd"}, {"kind": "column", "value": "tz"}],
        },
    })

    assert column.transform is not None
    assert column.transform.function == "to_date"
    assert column.transform.arguments[0].kind is ArgumentKind.LITERAL
    assert column.transform.arguments[1].kind is ArgumentKind.COLUMN
    assert column.transform.arguments[1].value == "tz"


def test_transform_without_arguments_round_trips() -> None:
    document = {"name": "email", "type": "string", "keep": True, "transform": {"fn": "lower"}}

    assert ColumnSpec.parse(document).to_dict() == document


def test_empty_argument_list_normalises_to_absent() -> None:
    # `"args": []` and no `args` mean the same thing, so the model emits one
    # canonical form. Documents written the other way are rewritten on save,
    # which is why the examples are kept canonical.
    explicit = ColumnSpec.parse(
        {"name": "email", "type": "string", "keep": True, "transform": {"fn": "lower", "args": []}}
    )
    implicit = ColumnSpec.parse(
        {"name": "email", "type": "string", "keep": True, "transform": {"fn": "lower"}}
    )

    assert explicit == implicit
    assert "args" not in explicit.to_dict()["transform"]


def test_load_variants_keep_only_their_own_fields() -> None:
    document = load(ARTIO_ROOT / "examples/orders_cdc_load.pipeline.json")
    pipeline = parse_pipeline(document)
    cdc, overwrite = pipeline.targets[0].load, pipeline.targets[1].load

    assert cdc.mode is LoadMode.CDC
    assert cdc.operations["insert"] == ("I",)
    assert cdc.keys == ("order_id",)
    assert cdc.strategy is None

    assert overwrite.mode is LoadMode.OVERWRITE
    assert overwrite.strategy == "table"
    # An overwrite carries no CDC fields, so serialisation cannot leak them.
    assert overwrite.to_dict() == {"mode": "overwrite", "strategy": "table"}


def test_scd2_fields_are_parsed() -> None:
    pipeline = parse_pipeline(load(ARTIO_ROOT / "examples/customer_dim_load.pipeline.json"))
    load_spec = pipeline.targets[0].load

    assert load_spec.mode is LoadMode.SCD2
    assert load_spec.keys == ("cust_id",)
    assert load_spec.tracked_columns == ("email", "acct_type")
    assert load_spec.effective_from == "updated_dt"


def test_join_and_target_enums() -> None:
    pipeline = parse_pipeline(load(ARTIO_ROOT / "examples/customer_dim_load.pipeline.json"))

    assert pipeline.joins[0].type is JoinType.LEFT
    assert pipeline.joins[0].using == ("cust_id",)
    assert pipeline.targets[0].format is TargetFormat.ICEBERG


def test_dataframe_names_lists_blocks_then_joins() -> None:
    pipeline = parse_pipeline(load(ARTIO_ROOT / "examples/customer_dim_load.pipeline.json"))

    assert pipeline.dataframe_names() == ("df_customers", "df_accounts", "df_cust_acct")


def test_reader_options_are_preserved_and_frozen() -> None:
    pipeline = parse_pipeline(load(ARTIO_ROOT / "examples/orders_cdc_load.pipeline.json"))
    source = pipeline.blocks[0].source

    assert source.options["fetchsize"] == 5000
    assert source.options["pushDownPredicate"] is True
    with pytest.raises(TypeError):
        source.options["fetchsize"] = 1  # type: ignore[index]


def test_unknown_enum_value_is_rejected() -> None:
    # Structural validation runs first, so this should be unreachable; the model
    # still refuses rather than carrying an unknown mode forward.
    with pytest.raises(ValueError):
        parse_source({"kind": "smtp", "connection": "x", "mode": "table", "table": "t"})


def test_equality_is_by_value() -> None:
    document = load(EXAMPLES[0])

    assert parse_pipeline(document) == parse_pipeline(document)
    assert BlockSpec.parse(document["pipeline"]["blocks"][0]) == BlockSpec.parse(
        document["pipeline"]["blocks"][0]
    )
