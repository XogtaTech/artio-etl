"""Contract 1.12 `reveal`: the model, its validation, and the step on Spark.

The Spark tests run the real interpreter over parquet files and a fake vault
(reveal_fake.py), through the Artio reveal jar's JVM functions. They are
skipped where Spark is missing or the jar has not been built
(jvm/reveal/build.sh); the functions themselves are tested in
test_reveal_floor.py.
"""

from __future__ import annotations

import copy

import pytest

from etl_engine.errors import ErrorCode, RuntimeExecutionError
from etl_engine.models import ColumnSpec, parse_pipeline
from etl_engine.validation.schema import structural_errors
from etl_engine.validation.semantic import validate_semantics
from reveal_fake import FakeVault

CARDS = {"tokA": "4111111111111111", "tokB": "5500005555555559"}

DOCUMENT = {
    "version": "1.12",
    "pipeline": {
        "name": "reveal_smoke",
        "blocks": [{
            "name": "df_txn",
            "source": {"kind": "file", "connection": "lake", "format": "parquet", "path": "txn"},
            "columns": [
                {"name": "txn_id", "type": "bigint", "keep": True},
                {"name": "customer_id", "type": "bigint", "keep": True},
                {"name": "card_number", "type": "string", "keep": True,
                 "reveal": {"protection": "vault-token", "purpose": "chargeback", "class": "pci",
                            "column": "raw.card_txn.card_number"}},
                {"name": "email", "type": "string", "keep": True,
                 "transform": {"fn": "upper"},
                 "reveal": {"protection": "encrypt", "purpose": "chargeback", "class": "pii",
                            "subjectColumn": "customer_id", "subjectType": "customer"}},
            ],
        }],
        "targets": [{
            "block": "df_txn", "format": "iceberg", "catalog": "lake",
            "table": "lake.out.revealed", "load": {"mode": "append"},
        }],
    },
}


def document(**changes):
    copied = copy.deepcopy(DOCUMENT)
    for key, value in changes.items():
        copied["pipeline"]["blocks"][0][key] = value
    return copied


def codes(doc):
    return [error.code for error in validate_semantics(parse_pipeline(doc)).errors]


# --- model and validation ----------------------------------------------------


def test_reveal_round_trips_through_the_model() -> None:
    pipeline = parse_pipeline(DOCUMENT)
    columns = pipeline.blocks[0].columns
    assert columns[2].reveal.protection == "vault-token"
    assert columns[3].reveal.subject_column == "customer_id"
    assert columns[0].reveal is None
    for raw, parsed in zip(DOCUMENT["pipeline"]["blocks"][0]["columns"], columns):
        assert parsed.to_dict() == raw
    assert ColumnSpec.parse(parsed.to_dict()) == parsed


def test_the_schema_accepts_reveal_and_refuses_what_cannot_be_reversed() -> None:
    assert structural_errors(DOCUMENT) == []
    for protection in ("pseudonymize", "mask", "fpe"):
        doc = copy.deepcopy(DOCUMENT)
        doc["pipeline"]["blocks"][0]["columns"][2]["reveal"]["protection"] = protection
        assert structural_errors(doc), protection
    doc = copy.deepcopy(DOCUMENT)
    del doc["pipeline"]["blocks"][0]["columns"][3]["reveal"]["subjectType"]
    assert structural_errors(doc)


def test_a_valid_reveal_passes_semantic_checks() -> None:
    assert codes(DOCUMENT) == []


def test_reveal_needs_version_1_12() -> None:
    doc = copy.deepcopy(DOCUMENT)
    doc["version"] = "1.11"
    report = validate_semantics(parse_pipeline(doc))
    undeclared = [e for e in report.errors if e.code == ErrorCode.UNDECLARED_FEATURE]
    assert [e.path for e in undeclared] == [
        "/pipeline/blocks/0/columns/2/reveal", "/pipeline/blocks/0/columns/3/reveal",
    ]


def test_a_revealed_column_is_text() -> None:
    doc = copy.deepcopy(DOCUMENT)
    doc["pipeline"]["blocks"][0]["columns"][2]["type"] = "bigint"
    report = validate_semantics(parse_pipeline(doc))
    assert [(e.code, e.path) for e in report.errors] == [
        (ErrorCode.REVEAL_INVALID, "/pipeline/blocks/0/columns/2/type")
    ]


def test_an_encrypt_reveal_names_a_declared_subject_column() -> None:
    doc = copy.deepcopy(DOCUMENT)
    doc["pipeline"]["blocks"][0]["columns"][3]["reveal"]["subjectColumn"] = "nobody"
    report = validate_semantics(parse_pipeline(doc))
    assert [(e.code, e.path) for e in report.errors] == [
        (ErrorCode.REVEAL_INVALID, "/pipeline/blocks/0/columns/3/reveal/subjectColumn")
    ]


def test_a_block_filter_on_a_revealed_column_is_refused() -> None:
    assert codes(document(filters=["card_number = '4111111111111111'"])) == [ErrorCode.REVEAL_INVALID]
    # Inside a string literal, or on another column, it is not a reference.
    assert codes(document(filters=["txn_id > 5", "customer_id <> 'card_number'"])) == []


# --- on Spark ------------------------------------------------------------------


@pytest.fixture
def reveal_spark(spark):
    try:
        spark._jvm.com.xogtatech.artio.reveal.Reveal.functions()
    except Exception:
        pytest.skip("the Artio reveal jar is not built (jvm/reveal/build.sh)")
    return spark


@pytest.fixture
def vault():
    fake = FakeVault(CARDS)
    yield fake
    fake.close()


@pytest.fixture
def environment(vault, tmp_path, monkeypatch):
    token = tmp_path / "token"
    token.write_text("workload-token")
    monkeypatch.setenv("ARTIO_VAULT_URI", vault.uri)
    monkeypatch.setenv("ARTIO_KEYRING_URI", vault.uri)
    monkeypatch.setenv("ARTIO_REVEAL_TOKEN_FILE", str(token))
    # The fake vault is plain http on 127.0.0.1.
    monkeypatch.setenv("ARTIO_ALLOW_LOOPBACK_HTTP", "1")
    return token


@pytest.fixture
def lake(reveal_spark, tmp_path):
    reveal_spark.createDataFrame(
        [(1, 7, "tokA", "enc:ada@example.com"), (2, 8, "tokB", None),
         (3, 7, None, "enc:ada@example.com"), (4, 9, "tokA", "")],
        "txn_id bigint, customer_id bigint, card_number string, email string",
    ).write.mode("overwrite").parquet(str(tmp_path / "lake" / "txn"))
    return tmp_path / "lake"


def run(spark, doc, root, run_id="run-42", **options):
    from etl_engine.interpreter.execute import execute_plan
    from etl_engine.interpreter.plan import build_plan
    from etl_engine.repository import load_default_registry
    from etl_engine.sources.connections import Connection, MappingConnectionResolver
    from etl_engine.sources.files import FileSourceReader
    from etl_engine.interpreter.execute import WriteResult

    class MaterialisingWriter:
        """Writes the way a target does: every column of every row is produced."""

        def __init__(self) -> None:
            self.frames = []

        def write(self, dataframe, target):
            rows = dataframe.collect()
            self.frames.append(dataframe)
            return WriteResult(rows_written=len(rows))

    pipeline = parse_pipeline(doc)
    reader = FileSourceReader(spark, MappingConnectionResolver({"lake": Connection(name="lake", url=str(root))}))
    writer = MaterialisingWriter()
    execute_plan(build_plan(pipeline), pipeline, reader, writer, load_default_registry(), run_id=run_id, **options)
    return writer


def test_the_step_reveals_where_it_reads(reveal_spark, lake, vault, environment) -> None:
    writer = run(reveal_spark, DOCUMENT, lake)
    rows = sorted(writer.frames[0].collect(), key=lambda row: row.txn_id)
    assert [row.card_number for row in rows] == [CARDS["tokA"], CARDS["tokB"], None, CARDS["tokA"]]
    # The transform ran on the clear value, after the reveal.
    assert [row.email for row in rows] == [
        "ADA@EXAMPLE.COM|CUSTOMER:7", None, "ADA@EXAMPLE.COM|CUSTOMER:7", "",
    ]
    detokenize = vault.bodies("/v1/reveal/detokenize")
    assert detokenize and all(
        (body["purpose"], body["column"], body["class"], body["query_id"])
        == ("chargeback", "raw.card_txn.card_number", "pci", "run-42") for body in detokenize
    )
    decrypt = vault.bodies("/v1/reveal/decrypt")
    # No source table, so the column is named by the block: <block>.<column>.
    assert decrypt and decrypt[0]["column"] == "df_txn.email" and decrypt[0]["class"] == "pii"
    assert decrypt[0]["subjects"] == ["customer:7"]


def test_a_refusal_fails_the_run_and_writes_nothing(reveal_spark, lake, vault, environment) -> None:
    vault.refuse = (403, "purpose")
    with pytest.raises(RuntimeExecutionError) as raised:
        run(reveal_spark, DOCUMENT, lake)
    error = raised.value.errors[0]
    assert error.code == ErrorCode.REVEAL_REFUSED
    assert "403" in error.message and "purpose" in error.message
    assert "tokA" not in error.message and CARDS["tokA"] not in error.message


def test_an_unreachable_vault_fails_the_run(reveal_spark, lake, vault, environment, monkeypatch) -> None:
    vault.close()
    monkeypatch.setenv("ARTIO_REVEAL_TIMEOUT", "2")
    with pytest.raises(RuntimeExecutionError) as raised:
        run(reveal_spark, DOCUMENT, lake)
    assert raised.value.errors[0].code == ErrorCode.REVEAL_FAILED


def test_no_identity_fails_before_spark_reads(reveal_spark, lake, vault, environment, monkeypatch) -> None:
    monkeypatch.delenv("ARTIO_REVEAL_TOKEN_FILE")
    reveal_spark.conf.unset("spark.artio.reveal.tokenFile")
    with pytest.raises(RuntimeExecutionError) as raised:
        run(reveal_spark, DOCUMENT, lake)
    assert raised.value.errors[0].code == ErrorCode.REVEAL_FAILED
    assert raised.value.errors[0].path == "/pipeline/blocks/0"
    assert vault.requests == []


def test_a_dry_run_calls_no_vault(reveal_spark, lake, vault, environment) -> None:
    writer = run(reveal_spark, DOCUMENT, lake, reveal=False)
    rows = sorted(writer.frames[0].collect(), key=lambda row: row.txn_id)
    assert rows[0].card_number == "tokA"
    assert vault.requests == []
