"""Row 13 check: plan output is stable and carries nothing secret."""

import json
import os
from pathlib import Path

import pytest

from etl_engine.errors import ErrorCode, ValidationError
from etl_engine.interpreter.plan import build_plan
from etl_engine.interpreter.render import (
    plan_document,
    render_plan_json,
    render_plan_text,
)
from etl_engine.models import parse_pipeline

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
SNOOK_ROOT = Path(__file__).resolve().parents[3]
GOLDEN = Path(__file__).parent / "golden"


def load(name: str = "customer_dim_load"):
    return json.loads((SNOOK_ROOT / "examples/{}.pipeline.json".format(name)).read_text())


def plan_for(name: str = "customer_dim_load"):
    return build_plan(parse_pipeline(load(name)))


@pytest.mark.parametrize("name", ["customer_dim_load", "orders_cdc_load"])
def test_plan_json_matches_the_golden_file(name) -> None:
    rendered = render_plan_json(plan_for(name), pipeline_version="1.0", commit_sha="abc123")
    golden = GOLDEN / "{}.plan.json".format(name)

    if os.environ.get("UPDATE_GOLDEN") == "1":  # pragma: no cover - maintenance path
        golden.parent.mkdir(parents=True, exist_ok=True)
        golden.write_text(rendered, encoding="utf-8")

    # A missing baseline must fail rather than regenerate: silently recreating it
    # would turn a deleted golden file into a passing test.
    assert golden.exists(), (
        "missing baseline {}; regenerate deliberately with UPDATE_GOLDEN=1".format(golden.name)
    )
    assert rendered == golden.read_text(encoding="utf-8"), (
        "plan output changed; review the diff, then re-record with UPDATE_GOLDEN=1"
    )


def test_rendering_is_byte_stable_across_calls() -> None:
    first = render_plan_json(plan_for(), "1.0", "abc123")
    second = render_plan_json(plan_for(), "1.0", "abc123")

    assert first == second


def test_object_keys_are_sorted() -> None:
    rendered = render_plan_json(plan_for(), "1.0", "abc123")
    document = json.loads(rendered)

    assert list(document) == sorted(document)
    for node in document["nodes"]:
        assert list(node) == sorted(node)


def test_arrays_keep_declaration_and_execution_order() -> None:
    document = plan_document(plan_for("orders_cdc_load"), "1.0")

    # Nodes are in execution order; targets stay as the author declared them.
    assert [node["name"] for node in document["nodes"]] == list(plan_for("orders_cdc_load").order)
    assert [target["table"] for target in document["targets"]] == [
        "gold.orders", "gold.region_snapshot"
    ]


def test_no_timestamp_appears_anywhere() -> None:
    rendered = render_plan_json(plan_for(), "1.0", "abc123")

    # A generated-at field would make every plan differ from the last.
    assert "generatedAt" not in rendered
    assert "timestamp" not in rendered.lower()


def test_no_connection_or_sql_detail_is_rendered() -> None:
    # The plan is printed into CI logs; rendered SQL would carry substituted
    # parameter values, and a connection name invites carrying credentials next.
    document = load()
    document["pipeline"]["blocks"][0]["source"]["sql"] = "SELECT secret_column FROM crm.customers"
    document["pipeline"]["blocks"][0]["source"]["connection"] = "oracle_crm_prod"
    rendered = render_plan_json(build_plan(parse_pipeline(document)), "1.0", "abc123")

    assert "secret_column" not in rendered
    assert "oracle_crm_prod" not in rendered
    assert "SELECT" not in rendered


def test_commit_sha_is_recorded_and_may_be_absent() -> None:
    assert json.loads(render_plan_json(plan_for(), "1.0", "abc123"))["commitSha"] == "abc123"
    assert json.loads(render_plan_json(plan_for(), "1.0"))["commitSha"] is None


def test_warnings_are_included_in_the_envelope_shape() -> None:
    warning = ValidationError(
        ErrorCode.TARGET_REFERENCE_NOT_FOUND,
        "/pipeline/blocks/0/name",
        "Block 'df_x' is never joined or written; it will be read for nothing.",
        {"name": "df_x"},
    )
    document = json.loads(render_plan_json(plan_for(), "1.0", "abc123", warnings=[warning]))

    assert document["warnings"] == [warning.to_dict()]


def test_cache_reason_is_carried_for_operators_to_read() -> None:
    document = load()
    document["pipeline"]["targets"].append({
        "block": "df_customers", "format": "iceberg", "catalog": "c",
        "table": "gold.customers", "load": {"mode": "append"},
    })
    rendered = json.loads(render_plan_json(build_plan(parse_pipeline(document)), "1.0"))
    node = next(item for item in rendered["nodes"] if item["name"] == "df_customers")

    assert node["cache"] is True
    assert node["cacheReason"] == "consumed 2 times"


def test_text_rendering_shows_order_inputs_and_cache() -> None:
    text = render_plan_text(plan_for(), "1.0", "abc123")

    assert "pipeline: customer_dim_load" in text
    assert "commit: abc123" in text
    assert "1. df_customers (block) <- -" in text
    assert "3. df_cust_acct (join) <- df_customers, df_accounts" in text
    assert "df_cust_acct -> polaris_prod.gold.customer_dim (iceberg, scd2)" in text


def test_text_rendering_reports_no_commit_explicitly() -> None:
    assert "commit: (not pinned)" in render_plan_text(plan_for(), "1.0")


def test_text_rendering_lists_warnings() -> None:
    warning = ValidationError(
        ErrorCode.TARGET_REFERENCE_NOT_FOUND, "/pipeline/blocks/0/name", "Never written."
    )
    text = render_plan_text(plan_for(), "1.0", warnings=[warning])

    assert "warnings:" in text
    assert "/pipeline/blocks/0/name Never written." in text
