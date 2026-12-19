"""Contract versions 1.6 to 1.11: read, run natively, or refused by name.

The schema moved from 1.5 to 1.11 while this engine stood still. What each step
unlocks is either implemented here in Spark's own terms (block generator, limit
and filters, window functions, aggregate arguments and DISTINCT, overwrite
filters, target guarantees) or refused with the typed code the Go engine uses for
the same document (a cdc source, target maintenance, scd2 deletes that need an
engine this one is not). The differential run (scripts/engine_diff.py) is where
the native ones are held against artio-etl; these tests pin the behaviour and the
refusals.
"""

import json
from decimal import Decimal
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator

from etl_engine.errors import ErrorCode, RegistryValidationError, ResolutionError
from etl_engine.models import BlockSpec, JoinSpec, TargetSpec, parse_pipeline
from etl_engine.repository import load_default_registry, pipeline_schema_path
from etl_engine.targets.append import AppendTargetWriter
from etl_engine.transforms.aggregate import apply_grouping
from etl_engine.transforms.apply import apply_block
from etl_engine.validation.schema import structural_errors
from etl_engine.validation.semantic import validate_semantics
from etl_engine.version import SUPPORTED_VERSIONS, is_supported, version_before

REGISTRY = load_default_registry()
SOURCE = {"kind": "file", "connection": "lake", "format": "parquet", "path": "t"}


def doc(version="1.10", blocks=None, joins=None, targets=None):
    return {"version": version, "pipeline": {
        "name": "p",
        "blocks": blocks if blocks is not None else [block()],
        "joins": joins if joins is not None else [],
        "targets": targets if targets is not None else [target("df")],
    }}


def col(name, type_="string", **extra):
    return {"name": name, "type": type_, "keep": True, **extra}


def block(name="df", columns=None, source=None, **extra):
    return {
        "name": name, "source": source or dict(SOURCE),
        "columns": columns if columns is not None else [col("id", "bigint"), col("tags", "array<string>")],
        **extra,
    }


def target(name, **extra):
    node = {
        "block": name, "format": "iceberg", "catalog": "lake", "table": "out.t",
        "load": {"mode": "overwrite", "strategy": "table"},
    }
    node.update(extra)
    return node


def codes(document, registry=REGISTRY):
    return [e.code for e in validate_semantics(parse_pipeline(document), registry=registry).errors]


# --- versions are numbers ----------------------------------------------------

def test_one_ten_is_newer_than_one_nine() -> None:
    # The bug a string comparison has: "1.10" < "1.9".
    assert not version_before("1.10", "1.9")
    assert version_before("1.9", "1.10")
    assert version_before("1.5", "1.7") and not version_before("1.7", "1.7")


def test_every_version_to_one_twelve_is_read() -> None:
    assert SUPPORTED_VERSIONS == tuple("1.{}".format(n) for n in range(13))
    assert all(is_supported(v) for v in ("1.6", "1.7", "1.8", "1.9", "1.10", "1.11", "1.12"))
    assert not is_supported("1.13") and not is_supported("2.0") and not is_supported("1.x")


@pytest.mark.parametrize("version", ["1.6", "1.7", "1.8", "1.9", "1.10", "1.11", "1.12"])
def test_the_schema_accepts_the_new_versions(version) -> None:
    assert structural_errors(doc(version)) == []


@pytest.mark.parametrize("version", ["1.13", "1.100", "2.0", "1.", "1.a"])
def test_the_schema_rejects_what_is_not_a_version(version) -> None:
    assert [e.path for e in structural_errors(doc(version))] == ["/version"]


def test_the_engine_resolves_the_repository_schema_not_a_copy() -> None:
    path = pipeline_schema_path()
    # tests -> engine -> pyspark -> the checkout, whatever its directory is called.
    checkout = Path(__file__).resolve().parents[3]
    assert path.resolve() == checkout / "schemas" / "pipeline.schema.json"
    assert json.loads(path.read_text())["properties"]["version"]["pattern"] == r"^1\.([0-9]|1[012])$"


def test_an_unsupported_version_is_refused_by_name_if_it_got_past_the_schema() -> None:
    assert ErrorCode.UNSUPPORTED_VERSION in codes(doc("1.13"))


# --- the registry the engine reads ------------------------------------------

def test_the_default_registry_is_sparks_catalog_plus_the_contract_aggregates() -> None:
    functions = {f["name"] for f in REGISTRY["functions"]}
    aggregates = {a["name"] for a in REGISTRY["aggregates"]}
    assert len(functions) > 400 and "date_trunc" in functions and "lower" in functions
    assert {"listagg", "any_value", "max_by", "min_by", "count_if", "corr",
            "covar_pop", "covar_samp", "try_sum", "try_avg", "string_agg",
            "array_agg", "approx_percentile"} <= aggregates


# --- refused by name ---------------------------------------------------------

CDC = {"kind": "cdc", "connection": "pg", "driver": "postgres", "table": "public.t",
       "publication": "p", "slot": "s"}


def test_a_cdc_block_is_refused_naming_serve() -> None:
    document = doc("1.9", blocks=[block(source=CDC)])
    errors = validate_semantics(parse_pipeline(document), registry=REGISTRY).errors
    refusal = next(e for e in errors if e.code is ErrorCode.CDC_REQUIRES_SERVE)
    assert "artio-etl serve" in refusal.message and refusal.path == "/pipeline/blocks/0/source"


def test_a_cdc_block_below_1_9_is_also_an_undeclared_feature() -> None:
    assert ErrorCode.UNDECLARED_FEATURE in codes(doc("1.8", blocks=[block(source=CDC)]))


def test_maintenance_on_a_batch_target_is_refused_as_the_go_engine_refuses_it() -> None:
    document = doc("1.10", targets=[target("df", maintenance={"compactEvery": "10m"})])
    errors = validate_semantics(parse_pipeline(document), registry=REGISTRY).errors
    refusal = next(e for e in errors if e.code is ErrorCode.MAINTENANCE_NEEDS_CDC)
    assert "rewrite_data_files" in refusal.message


def test_maintenance_on_a_cdc_target_is_refused_with_its_stream() -> None:
    document = doc("1.10", blocks=[block(source=CDC)], targets=[target("df", maintenance={"compactEvery": "10m"})])
    found = codes(document)
    assert ErrorCode.CDC_REQUIRES_SERVE in found and ErrorCode.MAINTENANCE_NEEDS_CDC not in found


def test_maintenance_below_1_10_is_undeclared() -> None:
    document = doc("1.9", targets=[target("df", maintenance={"compactEvery": "10m"})])
    assert ErrorCode.UNDECLARED_FEATURE in codes(document)


# --- block preserveOrder (1.11) ----------------------------------------------

WINDOWED = [col("id", "bigint"), col("rn", "bigint", transform={
    "fn": "row_number", "window": {"partitionBy": ["id"], "orderBy": [{"column": "id"}]}})]


def test_preserve_order_at_1_11_is_accepted_and_parsed() -> None:
    document = doc("1.11", blocks=[block(columns=WINDOWED, preserveOrder=True)])
    assert structural_errors(document) == []
    pipeline = parse_pipeline(document)
    assert pipeline.blocks[0].preserve_order is True
    assert pipeline.blocks[0].to_dict()["preserveOrder"] is True
    assert ErrorCode.UNDECLARED_FEATURE not in codes(document)


def test_preserve_order_below_1_11_is_undeclared_at_its_pointer() -> None:
    document = doc("1.10", blocks=[block(columns=WINDOWED, preserveOrder=True)])
    errors = validate_semantics(parse_pipeline(document), registry=REGISTRY).errors
    refusal = next(e for e in errors if e.code is ErrorCode.UNDECLARED_FEATURE)
    assert refusal.path == "/pipeline/blocks/0/preserveOrder"
    assert refusal.message == "A block's preserveOrder needs version 1.11; this document declares 1.10."


def test_a_1_11_document_without_preserve_order_is_fine() -> None:
    document = doc("1.11", blocks=[block(columns=WINDOWED)])
    assert structural_errors(document) == []
    assert parse_pipeline(document).blocks[0].preserve_order is False
    assert "preserveOrder" not in parse_pipeline(document).blocks[0].to_dict()
    assert ErrorCode.UNDECLARED_FEATURE not in codes(document)


def scd2(deletes):
    return target("df", load={
        "mode": "scd2", "keys": ["id"], "trackedColumns": ["tags"], "effectiveFrom": "id",
        "deletedFlag": "is_deleted", "deletes": deletes,
    })


def test_scd2_deletes_that_never_happen_are_what_this_engine_does() -> None:
    assert ErrorCode.SCD2_DELETES_UNSUPPORTED not in codes(doc("1.6", targets=[scd2({"detectedBy": "none"})]))


def test_scd2_deletes_by_operation_are_implemented() -> None:
    deletes = {"detectedBy": "operation", "operationColumn": "op", "codes": ["D"]}
    assert ErrorCode.SCD2_DELETES_UNSUPPORTED not in codes(doc("1.6", targets=[scd2(deletes)]))


def test_scd2_deletes_by_absence_are_refused_by_name() -> None:
    deletes = {"detectedBy": "absence", "snapshotAtParameter": "as_of"}
    assert ErrorCode.SCD2_DELETES_UNSUPPORTED in codes(doc("1.6", targets=[scd2(deletes)]))


def test_scd2_deletes_by_operation_need_their_column_and_codes() -> None:
    assert ErrorCode.SCD2_DELETES_UNSUPPORTED in codes(
        doc("1.6", targets=[scd2({"detectedBy": "operation", "operationColumn": "op", "codes": []})])
    )


# --- guarantees --------------------------------------------------------------

def test_an_unknown_guarantee_is_refused_not_ignored() -> None:
    schema_ok = structural_errors(doc("1.8", targets=[target("df", guarantees=["fast"])]))
    assert schema_ok  # the schema's enum already says no
    assert ErrorCode.UNKNOWN_GUARANTEE in codes(doc("1.8", targets=[target("df", guarantees=["fast"])]))


def test_replayable_refuses_an_append() -> None:
    document = doc("1.8", targets=[target("df", load={"mode": "append"}, guarantees=["replayable"])])
    assert ErrorCode.GUARANTEE_NOT_MET in codes(document)


def test_replayable_accepts_an_overwrite() -> None:
    assert codes(doc("1.8", targets=[target("df", guarantees=["replayable"])])) == []


def test_no_delete_files_refuses_merge_on_read() -> None:
    load = {"mode": "overwrite", "strategy": "merge-on-read"}
    assert ErrorCode.GUARANTEE_NOT_MET in codes(doc("1.8", targets=[target("df", load=load, guarantees=["no-delete-files"])]))


def test_exact_numbers_is_answered_from_the_schema_before_any_write(spark) -> None:
    from etl_engine.guarantees import check_exact_numbers

    spec = TargetSpec.parse(target("df", guarantees=["exact-numbers"]))
    exact = spark.createDataFrame([(1, Decimal("2.50"))], "id bigint, amount decimal(10,2)")
    check_exact_numbers(exact, spec, 0)
    approximate = spark.createDataFrame([(1, 2.5)], "id bigint, price double")
    with pytest.raises(ResolutionError) as failure:
        check_exact_numbers(approximate, spec, 0)
    assert failure.value.errors[0].code is ErrorCode.GUARANTEE_NOT_MET
    assert failure.value.errors[0].details["columns"] == ["price"]


# --- version gates ------------------------------------------------------------

def test_a_limit_a_generator_and_aggregate_arguments_need_1_7() -> None:
    gen = {"fn": "explode", "column": "tags"}
    assert ErrorCode.UNDECLARED_FEATURE in codes(doc("1.6", blocks=[block(limit=5)]))
    assert ErrorCode.UNDECLARED_FEATURE in codes(doc("1.6", blocks=[block(generator=gen)]))
    assert ErrorCode.UNDECLARED_FEATURE not in codes(doc("1.7", blocks=[block(generator=gen, limit=5)]))
    rollup = {"name": "g", "left": "df", "type": "passthrough", "filters": ["id > 0"], "groupBy": ["id"],
              "aggregates": [{"column": "id", "fn": "count", "distinct": True}]}
    assert ErrorCode.UNDECLARED_FEATURE in codes(doc("1.6", joins=[rollup], targets=[target("g")]))
    assert ErrorCode.UNDECLARED_FEATURE not in codes(doc("1.7", joins=[rollup], targets=[target("g")]))


def test_a_limit_must_be_positive() -> None:
    assert ErrorCode.INVALID_LIMIT in codes(doc("1.7", blocks=[block(limit=0)]))


# --- generators (1.7), run in Spark -----------------------------------------

@pytest.fixture(scope="module")
def events(spark):
    return spark.createDataFrame(
        [
            (1, ["a", "b"], {"k": 1, "j": 2}, [(10, "x"), (11, "y")]),
            (2, [], {}, []),
            (3, None, None, None),
            (4, ["c"], {"m": 3}, [(12, "z")]),
        ],
        "id bigint, tags array<string>, m map<string,int>, s array<struct<n:int,t:string>>",
    )


def run_block(events, **spec):
    columns = spec.pop("columns", [col("id", "bigint"), col("tags", "array<string>")])
    parsed = BlockSpec.parse(block(columns=columns, **spec))
    return apply_block(events, parsed, REGISTRY, 0, spec.get("parameters"))


def rows(frame):
    return [tuple(r) for r in frame.collect()]


def test_explode_drops_null_and_empty_inputs_and_puts_the_generated_column_last(events) -> None:
    frame = run_block(events, generator={"fn": "explode", "column": "tags"})
    assert frame.columns == ["id", "tags", "col"]
    assert sorted(rows(frame), key=str) == [(1, ["a", "b"], "a"), (1, ["a", "b"], "b"), (4, ["c"], "c")]


def test_explode_outer_keeps_a_row_of_nulls_for_null_and_empty(events) -> None:
    frame = run_block(events, generator={"fn": "explode_outer", "column": "tags", "as": ["tag"]})
    assert frame.columns == ["id", "tags", "tag"]
    assert sorted(((r[0], r[2]) for r in rows(frame)), key=str) == [(1, "a"), (1, "b"), (2, None), (3, None), (4, "c")]


def test_posexplode_has_a_position_first_and_dropinput_leaves_the_array_out(events) -> None:
    frame = run_block(events, generator={"fn": "posexplode", "column": "tags", "as": ["pos", "tag"], "dropInput": True})
    assert frame.columns == ["id", "pos", "tag"]
    assert sorted(rows(frame)) == [(1, 0, "a"), (1, 1, "b"), (4, 0, "c")]


def test_explode_of_a_map_has_key_and_value(events) -> None:
    frame = run_block(events, columns=[col("id", "bigint"), col("m", "map<string,int>")],
                      generator={"fn": "explode", "column": "m"})
    assert frame.columns == ["id", "m", "key", "value"]
    assert sorted((r[0], r[2], r[3]) for r in rows(frame)) == [(1, "j", 2), (1, "k", 1), (4, "m", 3)]


def test_inline_expands_an_array_of_structs_into_its_fields(events) -> None:
    frame = run_block(events, columns=[col("id", "bigint"), col("s", "array<struct<n:int,t:string>>")],
                      generator={"fn": "inline", "column": "s", "dropInput": True})
    assert frame.columns == ["id", "n", "t"]
    assert sorted(rows(frame)) == [(1, 10, "x"), (1, 11, "y"), (4, 12, "z")]


def test_a_filter_naming_a_generated_column_runs_after_the_expansion(events) -> None:
    frame = run_block(events, generator={"fn": "explode", "column": "tags", "as": ["tag"]},
                      filters=["tag <> 'b'", "id < 4"])
    assert sorted(rows(frame), key=str) == [(1, ["a", "b"], "a")]


def test_the_limit_counts_generated_rows(events) -> None:
    frame = run_block(events, generator={"fn": "explode", "column": "tags"}, limit=2)
    assert frame.count() == 2


def test_a_wrong_alias_count_is_spark_s_own_error_under_its_own_code(events) -> None:
    with pytest.raises(ResolutionError) as failure:
        run_block(events, generator={"fn": "explode", "column": "tags", "as": ["a", "b"]})
    assert failure.value.errors[0].code is ErrorCode.UDTF_ALIAS_NUMBER_MISMATCH


def test_a_generator_over_a_scalar_is_a_datatype_mismatch(events) -> None:
    with pytest.raises(ResolutionError) as failure:
        run_block(events, columns=[col("id", "bigint")], generator={"fn": "explode", "column": "id"})
    assert failure.value.errors[0].code is ErrorCode.DATATYPE_MISMATCH


def test_a_generated_name_that_is_already_a_column_is_refused(events) -> None:
    with pytest.raises(ResolutionError) as failure:
        run_block(events, generator={"fn": "explode", "column": "tags", "as": ["id"]})
    assert failure.value.errors[0].code is ErrorCode.DUPLICATE_OUTPUT_COLUMN


def test_a_generator_and_a_window_in_one_block_are_refused_as_the_go_engine_refuses_them() -> None:
    columns = [col("id", "bigint", transform={"fn": "row_number", "window": {"orderBy": [{"column": "id"}]}}),
               col("tags", "array<string>")]
    found = codes(doc("1.7", blocks=[block(columns=columns, generator={"fn": "explode", "column": "tags"})]))
    assert ErrorCode.GENERATOR_WITH_WINDOW in found


def test_the_columns_a_generator_adds_are_known_to_downstream_checks_when_aliased() -> None:
    document = doc("1.7", blocks=[block(generator={"fn": "explode", "column": "tags", "as": ["tag"]})],
                   targets=[target("df", load={"mode": "scd2", "keys": ["tag"], "trackedColumns": ["id"],
                                               "effectiveFrom": "id", "deletedFlag": "d",
                                               "deletes": {"detectedBy": "none"}})])
    assert ErrorCode.TARGET_KEY_NOT_FOUND not in codes(document)


# --- block filters and limit (1.7) ------------------------------------------

def test_block_filters_render_parameters_as_literals_and_apply_before_the_projection(events) -> None:
    from etl_engine.parameters import parse_parameters
    from etl_engine.models import ParameterSpec

    parameters = parse_parameters(
        (ParameterSpec("cutoff", "bigint"),), {"cutoff": 2}
    )
    parsed = BlockSpec.parse(block(columns=[col("id", "bigint")], filters=["id >= ${cutoff}"]))
    assert sorted(rows(apply_block(events, parsed, REGISTRY, 0, parameters))) == [(2,), (3,), (4,)]


def test_a_limit_caps_the_rows_read(events) -> None:
    assert run_block(events, columns=[col("id", "bigint")], limit=3).count() == 3


# --- window functions ---------------------------------------------------------

@pytest.fixture(scope="module")
def sales(spark):
    return spark.createDataFrame(
        [("n", 1, 10), ("n", 2, 20), ("n", 3, 20), ("s", 4, None), ("s", 5, 5)],
        "region string, id bigint, amount bigint",
    )


def window(fn, *args, partition=("region",), order=(("id", False),), column="amount"):
    transform = {"fn": fn, "window": {"partitionBy": list(partition),
                                      "orderBy": [{"column": c, "desc": d} for c, d in order]}}
    if args:
        transform["args"] = [{"kind": "literal", "value": a} for a in args]
    return col(column, "bigint", alias="w", transform=transform)


def windowed(sales, transform_column):
    parsed = BlockSpec.parse(block(columns=[col("id", "bigint"), transform_column]))
    return {r[0]: r[1] for r in apply_block(sales, parsed, REGISTRY).collect()}


def test_ranking_functions(sales) -> None:
    assert windowed(sales, window("row_number")) == {1: 1, 2: 2, 3: 3, 4: 1, 5: 2}
    assert windowed(sales, window("rank", order=(("amount", True),))) == {2: 1, 3: 1, 1: 3, 5: 1, 4: 2}
    assert windowed(sales, window("dense_rank", order=(("amount", True),))) == {2: 1, 3: 1, 1: 2, 5: 1, 4: 2}


def test_navigation_and_ntile(sales) -> None:
    assert windowed(sales, window("lag")) == {1: None, 2: 10, 3: 20, 4: None, 5: None}
    assert windowed(sales, window("lead", 1, -1)) == {1: 20, 2: 20, 3: -1, 4: 5, 5: -1}
    assert windowed(sales, window("ntile", 2, partition=())) == {1: 1, 2: 1, 3: 1, 4: 2, 5: 2}
    assert windowed(sales, window("first_value", True)) == {1: 10, 2: 10, 3: 10, 4: None, 5: 5}


def test_aggregates_over_a_window_use_sparks_default_frame(sales) -> None:
    # Ordered: a running total, ties sharing one value. Unordered: the partition.
    assert windowed(sales, window("sum", order=(("amount", False),))) == {1: 10, 2: 50, 3: 50, 4: None, 5: 5}
    assert windowed(sales, window("sum", order=())) == {1: 50, 2: 50, 3: 50, 4: 5, 5: 5}
    assert windowed(sales, window("count", order=())) == {1: 3, 2: 3, 3: 3, 4: 1, 5: 1}


def test_nulls_order_first_under_asc_and_last_under_desc(sales) -> None:
    asc = windowed(sales, window("row_number", order=(("amount", False),), partition=("region",)))
    desc = windowed(sales, window("row_number", order=(("amount", True),), partition=("region",)))
    assert asc[4] == 1 and desc[4] == 2


def test_a_window_function_needs_its_clause_and_an_order() -> None:
    bare = [col("id", "bigint", transform={"fn": "row_number"})]
    assert ErrorCode.WINDOW_INVALID in codes(doc("1.7", blocks=[block(columns=bare)]))
    unordered = [col("id", "bigint", transform={"fn": "rank", "window": {"orderBy": []}})]
    assert ErrorCode.WINDOW_INVALID in codes(doc("1.7", blocks=[block(columns=unordered)]))
    scalar = [col("id", "bigint", transform={"fn": "abs", "window": {"orderBy": [{"column": "id"}]}})]
    assert ErrorCode.WINDOW_INVALID in codes(doc("1.7", blocks=[block(columns=scalar)]))


def test_aggregates_may_be_unordered() -> None:
    ok = [col("id", "bigint", transform={"fn": "sum", "window": {"orderBy": []}})]
    assert ErrorCode.WINDOW_INVALID not in codes(doc("1.7", blocks=[block(columns=ok)]))


# --- aggregates: arguments and DISTINCT (1.7) -----------------------------------

@pytest.fixture(scope="module")
def facts(spark):
    return spark.createDataFrame(
        [("n", "a", 1, 1.0, 2.0, True), ("n", "b", 2, 2.0, 4.1, False), ("n", "b", 2, 3.0, 5.9, True),
         ("s", "c", None, 4.0, 8.0, True), ("s", None, 7, 5.0, 9.9, None)],
        "region string, label string, qty bigint, x double, y double, flag boolean",
    )


def spark_has(facts, name):
    """Whether the running Spark provides `name`: median and any_value (3.4) and
    listagg (4.0) are not in Spark 3.3, the floor (Cloudera Runtime 7.1.9)."""
    return bool(facts.sparkSession.sql("SHOW FUNCTIONS LIKE '{}'".format(name)).collect())


def aggregate(facts, column, fn, args=(), **extra):
    join = JoinSpec.parse({
        "name": "g", "left": "f", "type": "passthrough", "filters": ["true"], "groupBy": ["region"],
        "aggregates": [{"column": column, "fn": fn, "alias": "out",
                        "args": [dict(a) for a in args], **extra}],
    })
    result = apply_grouping(facts, join, REGISTRY)
    return {r["region"]: r["out"] for r in result.collect()}


def lit(value):
    return {"kind": "literal", "value": value}


def colref(name):
    return {"kind": "column", "value": name}


def test_distinct_counts_each_value_once(facts) -> None:
    assert aggregate(facts, "qty", "count", distinct=True) == {"n": 2, "s": 1}
    assert aggregate(facts, "qty", "sum", distinct=True) == {"n": 3, "s": 7}


def test_count_distinct_over_several_columns(facts) -> None:
    assert aggregate(facts, "label", "count", [colref("qty")], distinct=True) == {"n": 2, "s": 0}


def test_the_new_aggregates(facts) -> None:
    assert aggregate(facts, "label", "max_by", [colref("x")]) == {"n": "b", "s": None}
    assert aggregate(facts, "label", "min_by", [colref("x")]) == {"n": "a", "s": "c"}
    assert aggregate(facts, "flag", "count_if") == {"n": 2, "s": 1}
    if spark_has(facts, "listagg"):
        assert sorted(aggregate(facts, "label", "listagg", [lit("|")])["n"].split("|")) == ["a", "b", "b"]
    if spark_has(facts, "any_value"):
        assert aggregate(facts, "label", "any_value", [lit(True)])["s"] == "c"
    corr = aggregate(facts, "x", "corr", [colref("y")])
    assert corr["n"] == pytest.approx(0.9999, abs=1e-3)
    # Group "s" holds (4.0, 8.0) and (5.0, 9.9): by hand, population 0.475, sample 0.95.
    assert aggregate(facts, "x", "covar_pop", [colref("y")])["s"] == pytest.approx(0.475)
    assert aggregate(facts, "x", "covar_samp", [colref("y")])["s"] == pytest.approx(0.95)
    assert aggregate(facts, "x", "percentile_approx", [lit(0.5)])["n"] == 2.0
    assert aggregate(facts, "x", "approx_percentile", [lit(0.5), lit(100)])["n"] == 2.0


def test_try_aggregates_and_aliases_are_sparks(facts) -> None:
    assert aggregate(facts, "qty", "try_sum") == {"n": 5, "s": 7}
    assert sorted(aggregate(facts, "label", "array_agg")["n"]) == ["a", "b", "b"]


@pytest.mark.parametrize("fn,args,kwargs,code", [
    ("sum", [lit(1)], {}, ErrorCode.WRONG_NUM_ARGS),
    ("max_by", [], {}, ErrorCode.WRONG_NUM_ARGS),
    ("max_by", [lit("x")], {}, ErrorCode.INVALID_ARGUMENT),
    ("corr", [], {}, ErrorCode.WRONG_NUM_ARGS),
    ("percentile_approx", [], {}, ErrorCode.WRONG_NUM_ARGS),
    ("percentile_approx", [lit(1.5)], {}, ErrorCode.DATATYPE_MISMATCH),
    ("percentile_approx", [colref("x")], {}, ErrorCode.NON_FOLDABLE_INPUT),
    ("first", [lit("yes")], {}, ErrorCode.INVALID_ARGUMENT),
    ("listagg", [colref("x")], {}, ErrorCode.NON_FOLDABLE_INPUT),
    ("count", [lit(1)], {}, ErrorCode.INVALID_ARGUMENT),
    ("max", [], {"distinct": True}, ErrorCode.DISTINCT_UNSUPPORTED),
    ("mode", [], {"distinct": True}, ErrorCode.DISTINCT_UNSUPPORTED),
    ("max_by", [colref("x")], {"distinct": True}, ErrorCode.DISTINCT_UNSUPPORTED),
    ("sum", [], {"withinGroup": ["x"]}, ErrorCode.WITHIN_GROUP_UNSUPPORTED),
])
def test_aggregate_misuse_fails_with_the_go_engines_code(facts, fn, args, kwargs, code) -> None:
    join = {"name": "g", "left": "f", "type": "passthrough", "filters": ["true"], "groupBy": ["region"],
            "aggregates": [{"column": "x", "fn": fn, "args": args, **kwargs}]}
    document = doc("1.7", joins=[join], targets=[target("g")])
    document["pipeline"]["blocks"] = [block("f", columns=[col("region"), col("x", "double"), col("qty", "bigint")])]
    assert code in codes(document)
    with pytest.raises((RegistryValidationError, ResolutionError)) as failure:
        aggregate(facts, "x", fn, args, **kwargs)
    assert failure.value.errors[0].code is code


# --- overwrite filter ---------------------------------------------------------

class RecordingBuilder:
    def __init__(self, log):
        self.log = log

    def overwrite(self, condition):
        self.log.append(("overwrite", str(condition)))

    def replace(self):
        self.log.append(("replace",))


class RecordingFrame:
    def __init__(self):
        self.log = []

    def writeTo(self, name):  # noqa: N802
        return RecordingBuilder(self.log)


class ExistingSpark:
    class catalog:  # noqa: N801
        @staticmethod
        def tableExists(name):  # noqa: N802
            return True

    @staticmethod
    def sql(statement):
        raise RuntimeError("no snapshot metadata here")


def test_an_overwrite_filter_replaces_only_the_rows_it_names(spark) -> None:
    from etl_engine.models import ParameterSpec
    from etl_engine.parameters import parse_parameters

    parameters = parse_parameters((ParameterSpec("day", "string"),), {"day": "2026-11-03"})
    spec = TargetSpec.parse(target("df", load={
        "mode": "overwrite", "strategy": "table", "overwriteFilter": "business_date = ${day}",
    }))
    frame = RecordingFrame()
    AppendTargetWriter(ExistingSpark, parameters=parameters).write(frame, spec)
    assert frame.log[0][0] == "overwrite" and "2026-11-03" in frame.log[0][1]
    plain = RecordingFrame()
    AppendTargetWriter(ExistingSpark).write(plain, TargetSpec.parse(target("df")))
    assert plain.log == [("replace",)]


def test_the_overwrite_filter_is_in_the_schema_and_parses() -> None:
    document = doc("1.7", targets=[target("df", load={"mode": "overwrite", "strategy": "table", "overwriteFilter": "d = 1"})])
    assert structural_errors(document) == []
    assert parse_pipeline(document).targets[0].load.overwrite_filter == "d = 1"


# --- scd2: the deleted flag ---------------------------------------------------

def test_scd2_writes_the_deleted_flag_false_on_every_version(spark) -> None:
    from etl_engine.targets.scd2 import resolve_columns, rewrite_frame

    spec = TargetSpec.parse(scd2({"detectedBy": "none"}))
    columns = resolve_columns(spec.load)
    assert columns.deleted_flag == "is_deleted" and "is_deleted" in columns.metadata
    target_frame = spark.createDataFrame(
        [(1, "x", 1, None, True, False)], "id bigint, tags string, eff bigint, effective_to bigint, is_current boolean, is_deleted boolean"
    )
    incoming = spark.createDataFrame([(1, "y", 2)], "id bigint, tags string, eff bigint")
    from dataclasses import replace

    result = rewrite_frame(target_frame, incoming, replace(columns, effective_from="eff"))
    got = sorted(tuple(r) for r in result.collect())
    assert all(row[-1] is False for row in got) and len(got) == 2


# --- the structure of every example --------------------------------------------

def test_every_shared_example_is_valid_and_parses() -> None:
    root = Path(__file__).resolve().parents[3] / "examples"
    for path in sorted(root.glob("*.pipeline.json")):
        document = json.loads(path.read_text())
        assert structural_errors(document) == [], path.name
        parse_pipeline(document)


# --- found by the differential run: join column order --------------------------

def test_a_join_keeps_the_left_columns_in_place_and_appends_the_right_ones(spark) -> None:
    from etl_engine.interpreter.execute import _execute_join

    left = spark.createDataFrame([(1, "a", 10)], "k bigint, a string, b bigint")
    right = spark.createDataFrame([(1, "x")], "k bigint, c string")
    join = JoinSpec.parse({"name": "j", "left": "l", "right": "r", "type": "left", "using": ["k"]})
    joined = _execute_join(join, 0, {"l": left, "r": right}, {}, REGISTRY)
    # Spark's USING join would put k first only if it were not the left's first;
    # here it is the middle of the declared order that matters.
    reordered = spark.createDataFrame([("a", 1, 10)], "a string, k bigint, b bigint")
    again = _execute_join(join, 0, {"l": reordered, "r": right}, {}, REGISTRY)
    assert joined.columns == ["k", "a", "b", "c"]
    assert again.columns == ["a", "k", "b", "c"]



# --- one grouped node is one aggregation (aggregate_wide: 33 s -> seconds) ---------

def _grouped_frame(facts, aggregates):
    aggregates = [item for item in aggregates if spark_has(facts, item["fn"])]
    join = JoinSpec.parse({
        "name": "g", "left": "f", "type": "passthrough", "filters": ["true"], "groupBy": ["region"],
        "aggregates": aggregates,
    })
    return apply_grouping(facts, join, REGISTRY)


WIDE = [
    {"column": "qty", "fn": "count", "distinct": True, "alias": "n_distinct"},
    {"column": "label", "fn": "count", "distinct": True, "args": [colref("qty")], "alias": "n_pairs"},
    {"column": "x", "fn": "median", "alias": "med"},
    {"column": "x", "fn": "percentile_approx", "args": [lit(0.5)], "alias": "p50"},
    {"column": "qty", "fn": "collect_set", "alias": "qs"},
    {"column": "label", "fn": "listagg", "args": [lit(",")], "alias": "ls"},
    {"column": "qty", "fn": "approx_count_distinct", "alias": "acd"},
    {"column": "x", "fn": "stddev_samp", "alias": "sd"},
]


def test_a_grouped_node_with_distinct_and_heavy_aggregates_is_one_aggregation(facts) -> None:
    import io
    from contextlib import redirect_stdout

    frame = _grouped_frame(facts, WIDE)
    buffer = io.StringIO()
    with redirect_stdout(buffer):
        frame.explain(mode="formatted")
    plan = buffer.getvalue()
    # Partial + final: one shuffle, and no second grouping that carries the distinct column.
    assert plan.count("Exchange (") + plan.count("Exchange hashpartitioning") <= 1, plan
    assert "count(distinct" not in plan.lower(), plan
    assert "Expand" not in plan and "CollectLimit" not in plan and "BatchEvalPython" not in plan \
        and "ArrowEvalPython" not in plan, plan
    for line in plan.splitlines():
        if line.startswith("Keys"):
            assert "qty" not in line and "label" not in line, line


def test_count_distinct_beside_heavy_aggregates_means_what_it_meant(facts) -> None:
    rows = {r["region"]: r for r in _grouped_frame(facts, WIDE).collect()}
    assert (rows["n"]["n_distinct"], rows["s"]["n_distinct"]) == (2, 1)
    # Several columns: a row with a null in any of them is not counted.
    assert (rows["n"]["n_pairs"], rows["s"]["n_pairs"]) == (2, 0)
    assert rows["n"]["n_distinct"].__class__ is int


def test_count_distinct_beside_cheap_aggregates_keeps_sparks_own_plan(facts) -> None:
    import io
    from contextlib import redirect_stdout

    frame = _grouped_frame(facts, [
        {"column": "qty", "fn": "count", "distinct": True, "alias": "n"},
        {"column": "x", "fn": "sum", "alias": "s"},
    ])
    buffer = io.StringIO()
    with redirect_stdout(buffer):
        frame.explain(mode="formatted")
    assert "collect_set" not in buffer.getvalue()
