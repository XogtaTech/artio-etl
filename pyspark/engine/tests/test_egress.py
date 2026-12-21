"""Egress in reverse on the PySpark engine (etl_engine.egress).

A revealed column reaches only a table whose catalog's entry states egress
permitted; `--egress protected` (or $ARTIO_EGRESS) tightens. `validate` and
`run` refuse before a Spark session exists, so before any vault is asked.
The catalog cases are the conformance list the Go engine runs too.
"""

from __future__ import annotations

import copy
import io
import json
from pathlib import Path

import pytest

from etl_engine import egress
from etl_engine.cli import EXIT_INVALID, EXIT_OK, main
from etl_engine.models import parse_pipeline

ARTIO_ROOT = Path(__file__).resolve().parents[3]
CONFORMANCE = json.loads((ARTIO_ROOT / "testdata/egress/conformance.json").read_text(encoding="utf-8"))

DOCUMENT = {
    "version": "1.12",
    "pipeline": {
        "name": "reveal_out",
        "blocks": [{
            "name": "cards",
            "source": {"kind": "iceberg", "catalog": "lake", "table": "raw.cards"},
            "columns": [
                {"name": "id", "type": "bigint", "keep": True},
                {"name": "region", "type": "string", "keep": True},
                {"name": "card_number", "type": "string", "keep": True,
                 "reveal": {"protection": "vault-token", "purpose": "chargeback", "class": "pci"}},
            ],
        }],
        "targets": [{
            "block": "cards", "format": "iceberg", "catalog": "lake",
            "table": "gold.cards", "load": {"mode": "append"},
        }],
    },
}

CATALOGS = {
    "catalogs": {
        "lake": {"kind": "iceberg-hadoop", "warehouse": "/srv/lake"},
        "onsite": {"kind": "iceberg-hadoop", "warehouse": "/srv/onsite", "egress": "permitted"},
    }
}

COLUMN = '"card_number" (pci, revealed from vault-token)'


@pytest.mark.parametrize("case", CONFORMANCE["catalogs"], ids=lambda case: case["name"])
def test_catalogs_conformance(case) -> None:
    catalogs = {} if case["entry"] is None else {"lake": case["entry"]}
    try:
        policy, _ = egress.for_catalog(catalogs, "lake", case.get("runEgress", ""))
        got = "allowed" if policy == egress.PERMITTED else "refused"
    except egress.EgressError:
        got = "refused"
    assert got == case["clear"]


def test_revealed_columns_are_followed_through_transforms_and_joins() -> None:
    doc = copy.deepcopy(DOCUMENT)
    pipeline = doc["pipeline"]
    pipeline["blocks"][0]["columns"].append(
        {"name": "card_number", "type": "string", "keep": True, "alias": "card_upper", "transform": {"fn": "upper"}})
    pipeline["blocks"][0]["columns"].append(
        {"name": "region", "type": "string", "keep": True, "alias": "tagged",
         "transform": {"fn": "concat", "args": [{"kind": "column", "value": "card_number"}]}})
    pipeline["blocks"].append({
        "name": "accounts", "source": {"kind": "iceberg", "catalog": "lake", "table": "raw.accounts"},
        "columns": [{"name": "id", "type": "bigint", "keep": True}, {"name": "owner", "type": "string", "keep": True}],
    })
    pipeline["joins"] = [
        {"name": "joined", "left": "accounts", "right": "cards", "type": "inner", "using": ["id"]},
        {"name": "kept", "left": "accounts", "right": "cards", "type": "semi", "using": ["id"]},
        {"name": "grouped", "left": "cards", "type": "passthrough", "filters": ["id > 0"], "groupBy": ["region"],
         "aggregates": [{"column": "card_number", "fn": "count"}, {"column": "id", "fn": "sum"}]},
    ]
    nodes = egress.revealed(parse_pipeline(doc))
    names = {node: [c.name for c in cols] for node, cols in nodes.items()}
    assert names["cards"] == ["card_number", "card_upper", "tagged"]
    assert names["accounts"] == []
    assert names["joined"] == ["card_number", "card_upper", "tagged"]
    assert names["kept"] == []
    assert names["grouped"] == ["count_card_number"]
    assert str(nodes["cards"][2]) == '"tagged" (pci, revealed from vault-token, computed from "card_number")'


def test_a_document_that_reveals_nothing_is_not_checked() -> None:
    doc = copy.deepcopy(DOCUMENT)
    del doc["pipeline"]["blocks"][0]["columns"][2]["reveal"]
    assert egress.check(parse_pipeline(doc), {}, "anything") == []


def test_a_dead_letter_is_held_to_its_own_catalog() -> None:
    doc = copy.deepcopy(DOCUMENT)
    target = doc["pipeline"]["targets"][0]
    target["catalog"] = "onsite"
    target["quality"] = {"deadLetter": {"format": "iceberg", "catalog": "lake", "table": "dq.cards"},
                         "columns": [{"column": "id", "kind": "notNull"}]}
    with pytest.raises(egress.EgressError) as refused:
        egress.check(parse_pipeline(doc), egress.catalog_entries(CATALOGS), "")
    assert refused.value.path == "/pipeline/targets/0/quality/deadLetter"
    assert "dead letter table dq.cards in catalog lake is protected" in refused.value.message


def test_egress_is_not_a_spark_setting() -> None:
    from etl_engine.catalogs import load

    configuration = load(CATALOGS, environ={})
    assert not [key for key in configuration if key.endswith(".egress")]


# --- the commands --------------------------------------------------------------


def run(*argv, env=None):
    out, err = io.StringIO(), io.StringIO()
    code = main(list(argv), out=out, err=err)
    return code, out.getvalue(), err.getvalue()


def write(tmp_path: Path, name: str, document) -> str:
    path = tmp_path / name
    path.write_text(json.dumps(document), encoding="utf-8")
    return str(path)


def document_to(catalog: str):
    doc = copy.deepcopy(DOCUMENT)
    doc["pipeline"]["targets"][0]["catalog"] = catalog
    return doc


REFUSED = [
    ("unstated catalog", "lake", (), None,
     'iceberg table gold.cards in catalog lake is protected (from the default, as catalogs entry "lake" does not state it is on premises)'),
    ("catalog not in the file", "elsewhere", (), None,
     'iceberg table gold.cards in catalog elsewhere is protected (from the default, as catalog "elsewhere" is not in the catalogs file)'),
    ("--egress protected", "onsite", ("--egress", "protected"), None,
     "iceberg table gold.cards in catalog onsite is protected (from the run's --egress)"),
    ("ARTIO_EGRESS=protected", "onsite", (), "protected",
     "iceberg table gold.cards in catalog onsite is protected (from the run's --egress)"),
]


@pytest.mark.parametrize("name,catalog,extra,environment,why", REFUSED, ids=[case[0] for case in REFUSED])
def test_validate_refuses_a_revealed_column_bound_for_a_protected_table(
    tmp_path, monkeypatch, name, catalog, extra, environment, why
) -> None:
    if environment is not None:
        monkeypatch.setenv(egress.ENV, environment)
    else:
        monkeypatch.delenv(egress.ENV, raising=False)
    code, _, err = run("validate", "--file", write(tmp_path, "p.json", document_to(catalog)),
                       "--catalogs-file", write(tmp_path, "c.json", CATALOGS), *extra)
    assert code == EXIT_INVALID
    assert "EGRESS_REFUSED /pipeline/targets/0 egress in reverse: " + why in err
    assert COLUMN in err


def test_validate_without_a_catalogs_file_refuses(tmp_path, monkeypatch) -> None:
    monkeypatch.delenv(egress.ENV, raising=False)
    code, _, err = run("validate", "--file", write(tmp_path, "p.json", document_to("onsite")))
    assert code == EXIT_INVALID
    assert 'catalog "onsite" is not in the catalogs file' in err


def test_validate_allows_a_permitted_catalog(tmp_path, monkeypatch) -> None:
    monkeypatch.delenv(egress.ENV, raising=False)
    code, out, err = run("validate", "--file", write(tmp_path, "p.json", document_to("onsite")),
                         "--catalogs-file", write(tmp_path, "c.json", CATALOGS), "--egress", "permitted")
    assert code == EXIT_OK, err
    assert 'egress: iceberg table gold.cards in catalog onsite: permitted (catalogs entry "onsite")' in out


def test_validate_refuses_an_egress_that_is_neither(tmp_path, monkeypatch) -> None:
    monkeypatch.delenv(egress.ENV, raising=False)
    code, _, err = run("validate", "--file", write(tmp_path, "p.json", document_to("onsite")),
                       "--catalogs-file", write(tmp_path, "c.json", CATALOGS), "--egress", "open")
    assert code == EXIT_INVALID
    assert "EGRESS_INVALID" in err


class SessionBuilt(Exception):
    pass


@pytest.fixture
def no_session(monkeypatch):
    """Record whether `run` got as far as building a Spark session."""
    import etl_engine.session as session

    calls = []

    def build_session(**_):
        calls.append(True)
        raise SessionBuilt()

    monkeypatch.setattr(session, "build_session", build_session)
    monkeypatch.delenv(egress.ENV, raising=False)
    return calls


@pytest.mark.parametrize("name,catalog,extra,environment,why", REFUSED, ids=[case[0] for case in REFUSED])
def test_run_refuses_before_a_session_exists(
    tmp_path, monkeypatch, no_session, name, catalog, extra, environment, why
) -> None:
    if environment is not None:
        monkeypatch.setenv(egress.ENV, environment)
    code, _, err = run("run", "--file", write(tmp_path, "p.json", document_to(catalog)),
                       "--catalogs-file", write(tmp_path, "c.json", CATALOGS), *extra)
    assert code == EXIT_INVALID
    assert "EGRESS_REFUSED /pipeline/targets/0 egress in reverse: " + why in err
    assert no_session == [], "a Spark session was built, so a vault could have been asked"


def test_run_goes_on_to_the_session_for_a_permitted_catalog(tmp_path, no_session) -> None:
    with pytest.raises(SessionBuilt):
        run("run", "--file", write(tmp_path, "p.json", document_to("onsite")),
            "--catalogs-file", write(tmp_path, "c.json", CATALOGS))
    assert no_session == [True]


# --- B-02: a revealed column that decides rows ------------------------------------
#
# A table that receives no revealed column can still learn a clear value from
# which rows it receives, how many, or in what order. A revealed column in a
# deciding position is refused for a protected table, naming the column and
# the position; a permitted table is unaffected. The same cases as the Go
# engine's internal/egress/decides_test.go.


def _oracle(joins, extra_columns=(), block_extra=None, block="by_region"):
    doc = copy.deepcopy(DOCUMENT)
    pipeline = doc["pipeline"]
    columns = pipeline["blocks"][0]["columns"]
    columns.append({"name": "holder", "type": "string", "keep": True, "alias": "card",
                    "reveal": {"protection": "vault-token", "purpose": "chargeback", "class": "pii"}})
    columns.append({"name": "card_number", "type": "string", "keep": True, "alias": "card_lower",
                    "transform": {"fn": "lower"}})
    columns.extend(copy.deepcopy(list(extra_columns)))
    pipeline["blocks"][0].update(block_extra or {})
    pipeline["blocks"].append({
        "name": "accounts", "source": {"kind": "iceberg", "catalog": "lake", "table": "raw.accounts"},
        "columns": [{"name": "id", "type": "bigint", "keep": True}, {"name": "region", "type": "string", "keep": True},
                    {"name": "card_number", "type": "string", "keep": True}],
    })
    pipeline["joins"] = joins
    pipeline["targets"][0]["block"] = block
    return doc


def _regroup(source):
    return {"name": "by_region", "left": source, "type": "passthrough", "filters": ["region IS NOT NULL"],
            "groupBy": ["region"], "aggregates": [{"column": "region", "fn": "count", "alias": "n"}]}


def _grouping(name, filters=("region IS NOT NULL",), group_by=("region",), aggregates=None, **more):
    join = {"name": name, "left": "cards", "type": "passthrough", "filters": list(filters), "groupBy": list(group_by),
            "aggregates": aggregates or [{"column": "id", "fn": "count", "alias": "n"}]}
    join.update(more)
    return join


ORACLES = [
    ("filter", _oracle([_grouping("f", filters=["card_number LIKE '4111%'"])], block="f"),
     "card_number", "filter", "/pipeline/joins/0/filters/0"),
    ("filter on an alias", _oracle([_grouping("f", filters=["card = 'Ada'"])], block="f"),
     "card", "filter", "/pipeline/joins/0/filters/0"),
    ("filter on a computed column", _oracle([_grouping("f", filters=["card_lower = '4111'"])], block="f"),
     "card_lower", "filter", "/pipeline/joins/0/filters/0"),
    ("having", _oracle([_grouping("g", aggregates=[{"column": "card_number", "fn": "max", "alias": "top"},
                                                    {"column": "id", "fn": "count", "alias": "n"}],
                                  having=["top > '5'"]), _regroup("g")]),
     "top", "having", "/pipeline/joins/0/having/0"),
    ("group by", _oracle([_grouping("g", group_by=["card_number"]),
                          {"name": "sizes", "left": "g", "type": "passthrough", "filters": ["n >= 0"], "groupBy": ["n"],
                           "aggregates": [{"column": "n", "fn": "count", "alias": "groups"}]}], block="sizes"),
     "card_number", "group by", "/pipeline/joins/0/groupBy/0"),
    ("distinct", _oracle([_grouping("g", aggregates=[{"column": "card_number", "fn": "count", "alias": "distinct_cards",
                                                      "distinct": True}]), _regroup("g")]),
     "card_number", "distinct", "/pipeline/joins/0/aggregates/0"),
    ("semi join key", _oracle([{"name": "k", "left": "accounts", "right": "cards", "type": "semi", "using": ["card_number"]}],
                              block="k"),
     "card_number", "join key", "/pipeline/joins/0/using/0"),
    ("anti join key", _oracle([{"name": "k", "left": "accounts", "right": "cards", "type": "anti", "using": ["card_number"]}],
                              block="k"),
     "card_number", "join key", "/pipeline/joins/0/using/0"),
    ("inner join key", _oracle([{"name": "k", "left": "accounts", "right": "cards", "type": "inner",
                                 "using": ["card_number"]}, _regroup("k")]),
     "card_number", "join key", "/pipeline/joins/0/using/0"),
    ("window order", _oracle([_regroup("cards")], extra_columns=[
        {"name": "id", "type": "bigint", "keep": True, "alias": "rank",
         "transform": {"fn": "row_number", "window": {"orderBy": [{"column": "card_number"}]}}}]),
     "card_number", "window orderBy", "/pipeline/blocks/0/columns/5/transform/window/orderBy/0"),
    ("window partition", _oracle([_regroup("cards")], extra_columns=[
        {"name": "id", "type": "bigint", "keep": True, "alias": "per_card",
         "transform": {"fn": "count", "window": {"partitionBy": ["card"]}}}]),
     "card", "window partitionBy", "/pipeline/blocks/0/columns/5/transform/window/partitionBy/0"),
    ("generator", _oracle([_regroup("cards")], extra_columns=[
        {"name": "card_number", "type": "array<string>", "keep": True, "alias": "parts", "transform": {"fn": "split"}}],
        block_extra={"generator": {"fn": "explode", "column": "parts", "as": ["part"], "dropInput": True}}),
     "parts", "generator", "/pipeline/blocks/0/generator/column"),
    ("quality gate", _oracle([_regroup("cards")], block_extra={"quality": {
        "onFailure": "quarantine", "deadLetter": {"format": "iceberg", "catalog": "onsite", "table": "dq.cards"},
        "rows": [{"name": "visa", "expression": "card_number LIKE '4%'"}]}}),
     "card_number", "quality rule", "/pipeline/blocks/0/quality/rows/0"),
    ("a filter downstream of a decision", _oracle([
        {"name": "k", "left": "accounts", "right": "cards", "type": "semi", "using": ["card_number"]},
        {"name": "later", "left": "k", "type": "passthrough", "filters": ["id > 0"]}], block="later"),
     "card_number", "join key", "/pipeline/joins/0/using/0"),
]


@pytest.mark.parametrize("name,doc,column,position,where", ORACLES, ids=[case[0] for case in ORACLES])
def test_a_revealed_column_that_decides_rows_is_refused_for_a_protected_table(name, doc, column, position, where) -> None:
    pipeline = parse_pipeline(doc)
    target = doc["pipeline"]["targets"][0]["block"]
    assert egress.revealed(pipeline)[target] == [], "the fixture delivers a revealed column"
    with pytest.raises(egress.EgressError) as refused:
        egress.check(pipeline, egress.catalog_entries(CATALOGS), "")
    assert refused.value.code.value == "EGRESS_REFUSED"
    assert refused.value.path == "/pipeline/targets/0"
    message = refused.value.message
    assert "is protected" in message
    assert '"{}"'.format(column) in message
    assert "in the {} at {}".format(position, where) in message
    permitted = copy.deepcopy(doc)
    permitted["pipeline"]["targets"][0]["catalog"] = "onsite"
    decisions = egress.check(parse_pipeline(permitted), egress.catalog_entries(CATALOGS), "")
    assert decisions and decisions[0].decided_by


def test_a_guard_counting_a_decided_node_decides_the_target() -> None:
    doc = _oracle([{"name": "k", "left": "accounts", "right": "cards", "type": "semi", "using": ["card_number"]}],
                  block="accounts")
    doc["pipeline"]["targets"][0]["when"] = {"kind": "rowCount", "dataframe": "k", "operator": "greaterThan", "value": 0}
    with pytest.raises(egress.EgressError) as refused:
        egress.check(parse_pipeline(doc), egress.catalog_entries(CATALOGS), "")
    assert "in the when guard" in refused.value.message and "at /pipeline/targets/0/when" in refused.value.message


def test_plain_columns_in_deciding_positions_are_not_refused() -> None:
    doc = _oracle([
        {"name": "k", "left": "accounts", "right": "cards", "type": "semi", "using": ["id"],
         "filters": ["region = 'card_number'"]},
        {"name": "g", "left": "k", "type": "passthrough", "filters": ["region IS NOT NULL"], "groupBy": ["region"],
         "aggregates": [{"column": "id", "fn": "count", "distinct": True, "alias": "n"}], "having": ["n > 1"]},
    ], extra_columns=[{"name": "id", "type": "bigint", "keep": True, "alias": "rank",
                       "transform": {"fn": "row_number", "window": {"partitionBy": ["region"], "orderBy": [{"column": "id"}]}}}],
        block="g")
    assert egress.check(parse_pipeline(doc), egress.catalog_entries(CATALOGS), "") == []


def test_validate_names_the_deciding_column(tmp_path, monkeypatch) -> None:
    monkeypatch.delenv(egress.ENV, raising=False)
    doc = ORACLES[0][1]
    code, _, err = run("validate", "--file", write(tmp_path, "p.json", doc),
                       "--catalogs-file", write(tmp_path, "c.json", CATALOGS))
    assert code == EXIT_INVALID
    assert "EGRESS_REFUSED /pipeline/targets/0 egress in reverse: iceberg table gold.cards in catalog lake is protected" in err
    assert '"card_number" (pci, revealed from vault-token) in the filter at /pipeline/joins/0/filters/0' in err


def test_run_refuses_a_deciding_column_before_a_session_exists(tmp_path, no_session) -> None:
    code, _, err = run("run", "--file", write(tmp_path, "p.json", ORACLES[0][1]),
                       "--catalogs-file", write(tmp_path, "c.json", CATALOGS))
    assert code == EXIT_INVALID
    assert "in the filter at /pipeline/joins/0/filters/0" in err
    assert no_session == []
