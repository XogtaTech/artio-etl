"""Contract 1.13 `deliver`: the shared schema accepts a delivery target, and this
engine refuses it by name. Deliveries (a database table, a file, a Kafka topic,
staged then committed) run on the Go engine, artio-etl; see docs/DELIVER.md."""

from __future__ import annotations

import copy

import pytest

from etl_engine.errors import ErrorCode
from etl_engine.models import parse_pipeline
from etl_engine.validation.schema import structural_errors
from etl_engine.validation.semantic import validate_semantics

DELIVERIES = [
    {"connection": "settlement_pg", "kind": "database", "table": "settlement.chargebacks", "mode": "append"},
    {"connection": "settlement_files", "kind": "file", "path": "chargebacks/${business_date}.csv",
     "format": "csv", "mode": "create"},
    {"connection": "settlement_files", "kind": "file", "path": "x.txt", "format": "fixed-width",
     "widths": {"txn_id": 12, "card_number": 19}, "mode": "replace"},
    {"connection": "settlement_kafka", "kind": "kafka", "topic": "chargebacks", "key": "txn_id"},
]

DOCUMENT = {
    "version": "1.13",
    "pipeline": {
        "name": "chargebacks_out",
        "parameters": [{"name": "business_date", "type": "string"}],
        "blocks": [{
            "name": "out",
            "source": {"kind": "iceberg", "catalog": "lake", "table": "raw.card_txn"},
            "columns": [
                {"name": "txn_id", "type": "bigint", "keep": True},
                {"name": "card_number", "type": "string", "keep": True,
                 "reveal": {"protection": "vault-token", "purpose": "chargeback", "class": "pci"}},
            ],
        }],
        "targets": [],
    },
}


def document(deliver, version="1.13"):
    doc = copy.deepcopy(DOCUMENT)
    doc["version"] = version
    doc["pipeline"]["targets"] = [{"block": "out", "deliver": deliver}]
    return doc


@pytest.mark.parametrize("deliver", DELIVERIES)
def test_the_schema_accepts_every_delivery_form(deliver) -> None:
    assert structural_errors(document(deliver)) == []


@pytest.mark.parametrize("deliver", DELIVERIES)
def test_this_engine_refuses_a_delivery_by_name(deliver) -> None:
    report = validate_semantics(parse_pipeline(document(deliver)))
    assert [(e.code, e.path) for e in report.errors] == [
        (ErrorCode.DELIVERY_REQUIRES_GO_ENGINE, "/pipeline/targets/0/deliver")
    ]
    assert "Delivery targets run on the Go engine" in report.errors[0].message


def test_a_delivery_before_1_13_is_also_undeclared() -> None:
    report = validate_semantics(parse_pipeline(document(DELIVERIES[0], version="1.12")))
    assert {e.code for e in report.errors} == {ErrorCode.UNDECLARED_FEATURE, ErrorCode.DELIVERY_REQUIRES_GO_ENGINE}


def test_a_delivery_round_trips_through_the_model() -> None:
    doc = document(DELIVERIES[2])
    assert parse_pipeline(doc).to_dict()["pipeline"]["targets"] == doc["pipeline"]["targets"]


@pytest.mark.parametrize("deliver, path", [
    ({"connection": "c", "kind": "file", "path": "x.txt", "format": "fixed-width", "mode": "create"},
     "/pipeline/targets/0/deliver"),
    ({"connection": "c", "kind": "file", "path": "../x.csv", "format": "csv", "mode": "create"},
     "/pipeline/targets/0/deliver/path"),
    ({"connection": "c", "kind": "database", "table": "t", "mode": "overwrite"},
     "/pipeline/targets/0/deliver/mode"),
    ({"connection": "c", "kind": "kafka", "topic": "t", "mode": "replace"},
     "/pipeline/targets/0/deliver/mode"),
])
def test_the_schema_refuses_a_malformed_delivery(deliver, path) -> None:
    assert [e.path for e in structural_errors(document(deliver))] == [path]


def test_a_table_form_field_beside_deliver_is_refused() -> None:
    doc = document(DELIVERIES[0])
    doc["pipeline"]["targets"][0]["table"] = "x"
    assert [e.path for e in structural_errors(doc)] == ["/pipeline/targets/0"]
