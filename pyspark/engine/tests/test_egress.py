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
