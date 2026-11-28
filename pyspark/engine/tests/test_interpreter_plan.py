"""Row 12 check: the planner matrix from blueprint §16.

Ordering, consumer counting and cache decisions are asserted exactly, because
the plan is a golden artifact: any drift here shows up as noise in every plan
diff downstream.
"""

import json
from pathlib import Path

import pytest

from etl_engine.errors import ErrorCode, SemanticValidationError
from etl_engine.interpreter.plan import build_plan
from etl_engine.models import parse_pipeline

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
ARTIO_ROOT = Path(__file__).resolve().parents[3]


def load(name: str = "customer_dim_load"):
    return json.loads((ARTIO_ROOT / "examples/{}.pipeline.json".format(name)).read_text())


def plan(document):
    return build_plan(parse_pipeline(document))


def block(name: str, **extra):
    source = {"kind": "file", "connection": "c", "format": "parquet", "path": "{}/*.parquet".format(name)}
    return {"name": name, "source": source, **extra}


def join(name: str, left: str, right: str, using=("k",)):
    return {"name": name, "left": left, "right": right, "type": "left", "using": list(using)}


def target(block_name: str):
    return {
        "block": block_name, "format": "iceberg", "catalog": "c",
        "table": "t_" + block_name, "load": {"mode": "append"},
    }


def document(blocks, joins, targets):
    return {"version": "1.0", "pipeline": {
        "name": "p", "blocks": blocks, "joins": joins, "targets": targets,
    }}


# --- ordering ---------------------------------------------------------------

def test_sources_precede_the_joins_that_consume_them() -> None:
    result = plan(load())

    assert result.order == ("df_customers", "df_accounts", "df_cust_acct")


def test_declaration_index_breaks_ties_deterministically() -> None:
    # Three independent sources have no ordering constraint between them; the
    # plan must still be identical on every run.
    doc = document([block("df_c"), block("df_a"), block("df_b")], [], [target("df_a")])

    assert plan(doc).order == ("df_c", "df_a", "df_b")
    assert plan(doc).order == plan(doc).order


def test_forward_declared_join_is_ordered_correctly() -> None:
    doc = document(
        [block("df_a"), block("df_b")],
        [join("df_second", "df_first", "df_b"), join("df_first", "df_a", "df_b")],
        [target("df_second")],
    )
    order = plan(doc).order

    assert order.index("df_first") < order.index("df_second")


def test_chained_joins_are_ordered_by_dependency() -> None:
    doc = document(
        [block("df_a"), block("df_b"), block("df_c")],
        [join("df_ab", "df_a", "df_b"), join("df_abc", "df_ab", "df_c")],
        [target("df_abc")],
    )

    assert plan(doc).order == ("df_a", "df_b", "df_c", "df_ab", "df_abc")


# --- consumers and caching --------------------------------------------------

def test_source_consumed_by_one_join_and_one_target_is_cached() -> None:
    doc = document(
        [block("df_a"), block("df_b")],
        [join("df_ab", "df_a", "df_b")],
        [target("df_ab"), target("df_a")],
    )
    result = plan(doc)

    assert result.node("df_a").consumer_count == 2
    assert result.node("df_a").cache is True
    assert result.node("df_a").cache_reason == "consumed 2 times"


def test_single_consumer_is_not_cached() -> None:
    result = plan(load())

    assert result.node("df_customers").consumer_count == 1
    assert result.node("df_customers").cache is False
    assert result.node("df_customers").cache_reason is None


def test_self_join_counts_two_consumers() -> None:
    doc = document([block("df_a")], [join("df_self", "df_a", "df_a")], [target("df_self")])
    result = plan(doc)

    assert result.node("df_self").dependencies == ("df_a", "df_a")
    assert result.node("df_a").consumer_count == 2
    assert result.node("df_a").cache is True


def test_explicit_cache_overrides_a_single_consumer() -> None:
    doc = document([block("df_a", cache=True)], [], [target("df_a")])
    result = plan(doc)

    assert result.node("df_a").consumer_count == 1
    assert result.node("df_a").cache is True
    assert result.node("df_a").cache_reason == "explicit"


def test_explicit_false_does_not_disable_caching_for_multiple_consumers() -> None:
    # Auto-caching exists to avoid recomputing a shared dataframe; an explicit
    # false must not reintroduce that cost silently.
    doc = document(
        [block("df_a", cache=False), block("df_b")],
        [join("df_ab", "df_a", "df_b")],
        [target("df_ab"), target("df_a")],
    )

    assert plan(doc).node("df_a").cache is True


def test_unconsumed_node_has_no_consumers() -> None:
    doc = document([block("df_a"), block("df_used")], [], [target("df_used")])
    result = plan(doc)

    assert result.node("df_a").consumer_count == 0
    assert result.node("df_a").cache is False


def test_multiple_targets_on_one_block_count_separately() -> None:
    doc = document([block("df_a")], [], [target("df_a"), dict(target("df_a"), table="t2")])

    assert plan(doc).node("df_a").consumer_count == 2


# --- cycles and references --------------------------------------------------

def test_self_cycle_is_reported_with_a_path() -> None:
    doc = document([block("df_a")], [join("df_x", "df_x", "df_a")], [target("df_x")])

    with pytest.raises(SemanticValidationError) as failure:
        plan(doc)

    error = failure.value.errors[0]
    assert error.code is ErrorCode.DEPENDENCY_CYCLE
    assert error.details["cycle"] == ["df_x", "df_x"]


def test_multi_node_cycle_reports_one_concrete_path() -> None:
    doc = document(
        [block("df_seed")],
        [join("df_a", "df_c", "df_seed"), join("df_b", "df_a", "df_seed"), join("df_c", "df_b", "df_seed")],
        [target("df_a")],
    )

    with pytest.raises(SemanticValidationError) as failure:
        plan(doc)

    cycle = failure.value.errors[0].details["cycle"]
    assert cycle[0] == cycle[-1]
    assert set(cycle) == {"df_a", "df_b", "df_c"}
    assert "->" in failure.value.errors[0].message


def test_unknown_join_reference_is_reported_before_sorting() -> None:
    doc = document([block("df_a")], [join("df_x", "df_a", "df_missing")], [target("df_x")])

    with pytest.raises(SemanticValidationError) as failure:
        plan(doc)

    assert failure.value.errors[0].code is ErrorCode.JOIN_REFERENCE_NOT_FOUND


def test_unknown_target_reference_is_reported() -> None:
    doc = document([block("df_a")], [], [target("df_missing")])

    with pytest.raises(SemanticValidationError) as failure:
        plan(doc)

    assert failure.value.errors[0].code is ErrorCode.TARGET_REFERENCE_NOT_FOUND


# --- plan shape -------------------------------------------------------------

def test_targets_keep_declaration_order() -> None:
    result = plan(load("orders_cdc_load"))

    assert [item.table for item in result.targets] == ["gold.orders", "gold.region_snapshot"]
    assert [item.mode for item in result.targets] == ["cdc", "overwrite"]


def test_node_kinds_are_recorded() -> None:
    result = plan(load())

    assert result.node("df_customers").kind == "block"
    assert result.node("df_cust_acct").kind == "join"


def test_blocks_have_no_dependencies() -> None:
    result = plan(load())

    assert result.node("df_customers").dependencies == ()
    assert result.node("df_cust_acct").dependencies == ("df_customers", "df_accounts")


def test_plan_is_reproducible() -> None:
    doc = load("orders_cdc_load")

    assert plan(doc) == plan(doc)


def test_cached_lists_only_cached_nodes() -> None:
    doc = document(
        [block("df_a"), block("df_b")],
        [join("df_ab", "df_a", "df_b")],
        [target("df_ab"), target("df_a")],
    )

    assert plan(doc).cached() == ("df_a",)
