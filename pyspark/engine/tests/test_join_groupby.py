"""ADR 0008 check: `groupBy` / `aggregates` / `having` on a derived dataframe.

Grouping is the only derivation in the contract that *removes* columns, so most
of what is asserted here is about the narrowing: what the node produces
afterwards, and that everything downstream — targets, quality rules, later joins
— sees the reduced list rather than the pre-grouping one.

The other half is the WHERE/HAVING split. `filters` kept its pre-grouping
meaning so that adding `groupBy` to an existing node cannot silently move when
its predicates run; that is a behaviour claim about existing documents, so it is
asserted rather than described.
"""

import json
from pathlib import Path

import pytest

from etl_engine.errors import ErrorCode
from etl_engine.interpreter.execute import WriteResult, execute_plan
from etl_engine.interpreter.plan import build_plan
from etl_engine.models import AggregateSpec, JoinSpec, JoinType, parse_pipeline
from etl_engine.sources.connections import Connection, MappingConnectionResolver
from etl_engine.sources.files import FileSourceReader
from etl_engine.transforms.aggregate import index_aggregates, resolve_aggregate
from etl_engine.validation.schema import structural_errors
from etl_engine.validation.semantic import validate_semantics

# The curated tier (overlay + Spark catalog snapshot), pinned as a golden: the
# registry these tests were written against. The shipped registries are in
# schemas/ (see etl_engine/repository.py).
CURATED_REGISTRY = Path(__file__).resolve().parent / "golden/curated-registry.json"
REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
SNOOK_ROOT = Path(__file__).resolve().parents[3]
REGISTRY = json.loads((CURATED_REGISTRY).read_text())


# --- builders ---------------------------------------------------------------

def column(name, data_type="string"):
    return {"name": name, "type": data_type, "keep": True}


def block(name="df_orders", columns=None):
    return {
        "name": name,
        "source": {
            "kind": "file", "connection": "lake", "format": "parquet", "path": name,
        },
        **({"columns": columns} if columns else {}),
    }


ORDER_COLUMNS = [column("region"), column("amount", "double"), column("id", "long")]


def grouped(
    name="df_by_region",
    left="df_orders",
    group_by=("region",),
    aggregates=({"column": "amount", "fn": "sum"},),
    **extra,
):
    node = {
        "name": name, "left": left, "type": "passthrough",
        "filters": ["amount > 0"],
        "groupBy": list(group_by), "aggregates": [dict(a) for a in aggregates],
    }
    node.update(extra)
    return node


def target(block_name, table):
    return {
        "block": block_name, "format": "iceberg", "catalog": "lake",
        "table": table, "load": {"mode": "append"},
    }


def quality_target(block_name, table, ruled_column):
    """A target whose quality rule names one column of the dataframe.

    Quality rules are the downstream construct that names columns by hand, so
    they are what proves a grouped node's narrowing is visible to the rest of
    the document rather than only to itself.
    """
    spec = target(block_name, table)
    spec["quality"] = {
        "deadLetter": {"format": "iceberg", "catalog": "lake", "table": "gold.rejects"},
        "columns": [{"column": ruled_column, "kind": "notNull"}],
    }
    return spec


def document(blocks, joins, targets, version="1.4"):
    return {"version": version, "pipeline": {
        "name": "p", "blocks": list(blocks), "joins": list(joins), "targets": list(targets),
    }}


def rollup(joins=None, columns=ORDER_COLUMNS, targets=None):
    return document(
        [block(columns=columns)],
        joins if joins is not None else [grouped()],
        targets if targets is not None else [target("df_by_region", "gold.by_region")],
    )


def codes(report):
    return [error.code for error in report.errors]


def check(payload):
    return validate_semantics(parse_pipeline(payload), REGISTRY)


# --- the contract -----------------------------------------------------------

def test_a_grouped_node_is_structurally_valid() -> None:
    assert structural_errors(rollup()) == []


def test_group_by_needs_aggregates_and_aggregates_need_group_by() -> None:
    """Half the feature is never what the author meant (ADR 0008)."""
    keys_only = grouped()
    keys_only.pop("aggregates")
    assert structural_errors(rollup([keys_only])) != []

    aggregates_only = grouped()
    aggregates_only.pop("groupBy")
    assert structural_errors(rollup([aggregates_only])) != []


def test_having_requires_grouping() -> None:
    node = grouped()
    node.pop("groupBy")
    node.pop("aggregates")
    node["having"] = ["sum_amount > 10"]
    assert structural_errors(rollup([node])) != []


# --- the narrowing ----------------------------------------------------------

def test_output_is_exactly_the_keys_and_the_aggregates() -> None:
    report = check(rollup())
    assert report.columns["df_by_region"] == ("region", "sum_amount")


def test_a_column_grouping_dropped_is_reported_at_a_quality_rule() -> None:
    """`amount` survives only as an aggregate, so naming it downstream fails."""
    report = check(rollup(targets=[
        quality_target("df_by_region", "gold.by_region", "amount"),
    ]))
    assert ErrorCode.COLUMN_NOT_FOUND in codes(report)


def test_the_aggregate_output_name_is_available_downstream() -> None:
    report = check(rollup(targets=[
        quality_target("df_by_region", "gold.by_region", "sum_amount"),
    ]))
    assert codes(report) == []


def test_a_dropped_column_cannot_key_a_later_join() -> None:
    """The narrowing reaches join resolution, not only the column list."""
    payload = rollup(
        joins=[
            grouped(),
            {
                "name": "df_final", "left": "df_by_region", "right": "df_lookup",
                "type": "inner", "using": ["amount"],
            },
        ],
        targets=[target("df_final", "gold.final")],
    )
    payload["pipeline"]["blocks"].append(
        block("df_lookup", [column("amount", "double"), column("manager")])
    )
    assert ErrorCode.JOIN_KEY_NOT_FOUND in codes(check(payload))


def test_alias_overrides_the_default_output_name() -> None:
    report = check(rollup([grouped(
        aggregates=({"column": "amount", "fn": "sum", "alias": "revenue"},),
    )]))
    assert report.columns["df_by_region"] == ("region", "revenue")


def test_default_output_name_is_fn_underscore_column() -> None:
    assert AggregateSpec(column="amount", function="sum").output_name == "sum_amount"


def test_a_later_join_sees_the_reduced_columns() -> None:
    """Grouping composes: the node after it resolves against the narrow list."""
    payload = rollup(
        joins=[
            grouped(),
            {
                "name": "df_final", "left": "df_by_region", "right": "df_lookup",
                "type": "inner", "using": ["region"],
            },
        ],
        targets=[target("df_final", "gold.final")],
    )
    payload["pipeline"]["blocks"].append(
        block("df_lookup", [column("region"), column("manager")])
    )
    report = check(payload)
    assert codes(report) == []
    assert report.columns["df_final"] == ("region", "sum_amount", "manager")


# --- names that do not resolve ----------------------------------------------

def test_an_unknown_group_key_is_reported() -> None:
    report = check(rollup([grouped(group_by=("continent",))]))
    assert ErrorCode.COLUMN_NOT_FOUND in codes(report)


def test_an_unknown_aggregated_column_is_reported() -> None:
    report = check(rollup([grouped(aggregates=({"column": "total", "fn": "sum"},))]))
    assert ErrorCode.COLUMN_NOT_FOUND in codes(report)


def test_two_aggregates_claiming_one_name_are_reported() -> None:
    report = check(rollup([grouped(aggregates=(
        {"column": "amount", "fn": "sum"},
        {"column": "id", "fn": "count", "alias": "sum_amount"},
    ))]))
    assert ErrorCode.DUPLICATE_OUTPUT_COLUMN in codes(report)


def test_an_aggregate_may_not_collide_with_a_group_key() -> None:
    report = check(rollup([grouped(aggregates=(
        {"column": "amount", "fn": "sum", "alias": "region"},
    ))]))
    assert ErrorCode.DUPLICATE_OUTPUT_COLUMN in codes(report)


# --- the two vocabularies ---------------------------------------------------

def test_the_registry_carries_a_separate_aggregate_list() -> None:
    names = {entry["name"] for entry in REGISTRY["aggregates"]}
    assert {"count", "sum", "avg", "min", "max"} <= names


def test_no_aggregate_is_reachable_as_a_transform() -> None:
    """ADR 0002 excluded aggregates from `functions`; ADR 0008 must not undo it."""
    transforms = {function["name"] for function in REGISTRY["functions"]}
    aggregates = {entry["name"] for entry in REGISTRY["aggregates"]}
    assert transforms & aggregates == set()


def test_an_unknown_aggregate_is_reported() -> None:
    report = check(rollup([grouped(aggregates=({"column": "amount", "fn": "median"},))]))
    assert ErrorCode.UNKNOWN_AGGREGATE in codes(report)


def test_a_transform_used_as_an_aggregate_says_so() -> None:
    """`lower` is a real function, just not one that reduces a group."""
    report = check(rollup([grouped(aggregates=({"column": "region", "fn": "lower"},))]))
    assert ErrorCode.UNKNOWN_AGGREGATE in codes(report)
    message = next(e.message for e in report.errors if e.code == ErrorCode.UNKNOWN_AGGREGATE)
    assert "transform" in message


def test_resolving_an_unknown_aggregate_raises_at_dispatch() -> None:
    """The executor re-checks rather than trusting that validation ran."""
    from etl_engine.errors import RegistryValidationError

    with pytest.raises(RegistryValidationError):
        resolve_aggregate("median", index_aggregates(REGISTRY), "/pipeline/joins/0")


# --- WHERE and HAVING -------------------------------------------------------

def test_filters_and_having_are_separate_fields() -> None:
    node = grouped(having=["sum_amount > 100"])
    parsed = JoinSpec.parse(node)
    assert parsed.filters == ("amount > 0",)
    assert parsed.having == ("sum_amount > 100",)


def test_having_may_name_an_aggregate_output() -> None:
    assert structural_errors(rollup([grouped(having=["sum_amount > 100"])])) == []


def test_adding_grouping_does_not_move_an_existing_predicate() -> None:
    """The claim that made `having` a separate field rather than a mode.

    `filters` means the same thing on a node that groups and one that does not,
    so an author adding `groupBy` to a working node cannot silently turn its
    WHERE into a HAVING.
    """
    ungrouped = {
        "name": "df_by_region", "left": "df_orders", "type": "passthrough",
        "filters": ["amount > 0"],
    }
    assert JoinSpec.parse(ungrouped).filters == JoinSpec.parse(grouped()).filters


# --- the shipped example ----------------------------------------------------

def test_the_shipped_rollup_example_validates() -> None:
    """`examples/revenue_by_region_rollup.pipeline.json`, end to end.

    The dry-run suite runs only the examples that carry a fixture bundle, so
    this is what keeps the grouping example honest: a change to the contract
    that the example no longer satisfies fails here.
    """
    payload = json.loads(
        (SNOOK_ROOT / "examples/revenue_by_region_rollup.pipeline.json").read_text()
    )
    assert structural_errors(payload) == []
    report = check(payload)
    assert codes(report) == []
    assert report.columns["df_by_region"] == (
        "region", "sum_amount", "orders", "largest_order",
    )


# --- the model --------------------------------------------------------------

def test_a_node_without_grouping_is_unchanged() -> None:
    plain = JoinSpec.parse({
        "name": "df_a", "left": "df_orders", "type": "passthrough", "filters": ["x > 1"],
    })
    assert not plain.is_aggregating
    assert plain.grouped_output() == ()


def test_grouping_round_trips_through_to_dict() -> None:
    node = grouped(having=["sum_amount > 100"], aggregates=(
        {"column": "amount", "fn": "sum"},
        {"column": "id", "fn": "count", "alias": "orders"},
    ))
    parsed = JoinSpec.parse(node)
    assert JoinSpec.parse(parsed.to_dict()) == parsed
    assert parsed.grouped_output() == ("region", "sum_amount", "orders")


# --- lineage ----------------------------------------------------------------

def test_lineage_reports_the_aggregate_output_not_the_input_column() -> None:
    """A facet claiming `amount` from a node emitting `sum_amount` is wrong."""
    from etl_engine.lineage import column_origins

    origins, _ = column_origins(parse_pipeline(rollup()))
    assert set(origins["df_by_region"]) == {"region", "sum_amount"}


def test_an_aggregate_output_carries_the_origin_of_what_it_reduced() -> None:
    from etl_engine.lineage import column_origins

    origins, _ = column_origins(parse_pipeline(rollup()))
    fields = [origin.field for origin in origins["df_by_region"]["sum_amount"]]
    assert fields == ["amount"]


def test_a_group_key_shapes_the_row_without_contributing_a_value() -> None:
    """The same INDIRECT relationship a join key has (OpenLineage)."""
    from etl_engine.lineage import INDIRECT, column_origins

    _, influences = column_origins(parse_pipeline(rollup()))
    reasons = {
        origin.description for origin in influences["df_by_region"]
        if origin.kind == INDIRECT
    }
    assert "group by region" in reasons


# --- against Spark ----------------------------------------------------------

class CollectingWriter:
    """Captures each target's rows as dicts, so values can be asserted."""

    def __init__(self) -> None:
        self.routed = {}

    def write(self, dataframe, target_spec):
        rows = [row.asDict() for row in dataframe.collect()]
        self.routed[target_spec.table] = sorted(rows, key=lambda row: str(sorted(row.items())))
        return WriteResult(rows_written=len(rows))


@pytest.fixture
def executed(spark, tmp_path):
    """Six orders across three regions, one of them unsettled and one null.

    The null amount is deliberate: `sum` and `count` disagree about nulls, and
    that difference is the thing most likely to be wrong in a reimplementation.
    """
    rows = [
        ("north", 100.0, "settled"),
        ("north", 250.0, "settled"),
        ("south", 40.0, "settled"),
        ("south", None, "settled"),
        ("east", 999.0, "cancelled"),
        ("east", 5.0, "settled"),
    ]
    spark.createDataFrame(
        rows, "region string, amount double, status string"
    ).write.parquet(str(tmp_path / "df_orders"))

    def run(doc):
        pipeline = parse_pipeline(doc)
        reader = FileSourceReader(
            spark,
            MappingConnectionResolver({"lake": Connection(name="lake", url=str(tmp_path))}),
        )
        writer = CollectingWriter()
        execute_plan(build_plan(pipeline), pipeline, reader, writer, REGISTRY)
        return writer.routed

    return run


SPARK_COLUMNS = [column("region"), column("amount", "double"), column("status")]


def spark_rollup(aggregates, **extra):
    node = grouped(aggregates=aggregates, **extra)
    node["filters"] = ["status = 'settled'"]
    return document(
        [block(columns=SPARK_COLUMNS)],
        [node],
        [target("df_by_region", "gold.by_region")],
    )


def by_region(routed):
    return {row["region"]: row for row in routed["gold.by_region"]}


def test_grouping_reduces_the_rows_and_sums_each_group(executed) -> None:
    result = by_region(executed(spark_rollup(({"column": "amount", "fn": "sum"},))))

    assert set(result) == {"north", "south", "east"}
    assert result["north"]["sum_amount"] == 350.0
    assert result["south"]["sum_amount"] == 40.0
    assert result["east"]["sum_amount"] == 5.0


def test_the_output_carries_only_the_keys_and_the_aggregates(executed) -> None:
    result = executed(spark_rollup(({"column": "amount", "fn": "sum"},)))

    assert set(result["gold.by_region"][0]) == {"region", "sum_amount"}


def test_filters_run_before_grouping(executed) -> None:
    """The cancelled 999.0 must not reach the sum — this is the WHERE half."""
    result = by_region(executed(spark_rollup(({"column": "amount", "fn": "sum"},))))

    assert result["east"]["sum_amount"] == 5.0


def test_count_ignores_nulls_and_sum_skips_them(executed) -> None:
    """South has two settled rows, one with a null amount."""
    result = by_region(executed(spark_rollup((
        {"column": "amount", "fn": "count", "alias": "amounts"},
        {"column": "region", "fn": "count", "alias": "rows"},
        {"column": "amount", "fn": "sum"},
    ))))

    assert result["south"]["rows"] == 2
    assert result["south"]["amounts"] == 1
    assert result["south"]["sum_amount"] == 40.0


def test_having_filters_the_grouped_rows(executed) -> None:
    """The HAVING half: it names an aggregate output, after grouping."""
    result = executed(spark_rollup(
        ({"column": "amount", "fn": "sum"},), having=["sum_amount > 40"],
    ))

    assert [row["region"] for row in result["gold.by_region"]] == ["north"]


def test_an_alias_names_the_column_spark_produces(executed) -> None:
    result = executed(spark_rollup(
        ({"column": "amount", "fn": "sum", "alias": "revenue"},),
    ))

    assert set(result["gold.by_region"][0]) == {"region", "revenue"}


def test_min_and_max_reduce_over_the_group(executed) -> None:
    result = by_region(executed(spark_rollup((
        {"column": "amount", "fn": "min", "alias": "smallest"},
        {"column": "amount", "fn": "max", "alias": "largest"},
    ))))

    assert (result["north"]["smallest"], result["north"]["largest"]) == (100.0, 250.0)


def test_grouping_a_real_join_executes(executed, spark, tmp_path) -> None:
    """Grouping composes with a join, not only with a passthrough."""
    spark.createDataFrame(
        [("north", "nadia"), ("south", "sam"), ("east", "eve")], "region string, manager string"
    ).write.parquet(str(tmp_path / "df_managers"))

    doc = document(
        [block(columns=SPARK_COLUMNS), block("df_managers", [column("region"), column("manager")])],
        [{
            "name": "df_by_region", "left": "df_orders", "right": "df_managers",
            "type": "inner", "using": ["region"],
            "filters": ["status = 'settled'"],
            "groupBy": ["manager"],
            "aggregates": [{"column": "amount", "fn": "sum"}],
        }],
        [target("df_by_region", "gold.by_region")],
    )
    result = {row["manager"]: row["sum_amount"] for row in executed(doc)["gold.by_region"]}

    assert result == {"nadia": 350.0, "sam": 40.0, "eve": 5.0}


def test_grouping_is_available_on_every_derivation_type() -> None:
    """`joins` is the derived-dataframe list (ADR 0007), not only real joins."""
    payload = rollup(
        joins=[{
            "name": "df_by_region", "left": "df_orders", "right": "df_lookup",
            "type": "inner", "using": ["region"],
            "groupBy": ["region"],
            "aggregates": [{"column": "amount", "fn": "sum"}],
        }],
    )
    payload["pipeline"]["blocks"].append(
        block("df_lookup", [column("region"), column("manager")])
    )
    report = check(payload)
    assert codes(report) == []
    assert report.columns["df_by_region"] == ("region", "sum_amount")
