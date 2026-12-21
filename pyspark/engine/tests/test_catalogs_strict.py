"""This engine's catalogs file is read strictly: the entry keys are closed, a
TLS skip option takes true or false only, and a file that is not an object
of catalogs is an error, never taken for none."""

from __future__ import annotations

import io
import json
from pathlib import Path

import pytest

from etl_engine import catalogs
from etl_engine.cli import EXIT_INVALID, main
from etl_engine.errors import SemanticValidationError


def message(raised) -> str:
    return " ".join(error.message for error in raised.value.errors)


@pytest.mark.parametrize("document,expected", [
    ({"lake": {"kind": "iceberg-hadoop", "warehous": "/w"}}, 'catalogs entry "lake": unknown key "warehous"'),
    ({"lake": {"kind": "iceberg-rest", "io-impl": "x"}}, 'unknown key "io-impl"'),
    ({"lake": {"kind": "iceberg-rest", "egress": "yes"}}, 'catalogs entry "lake": egress "yes"'),
    ({"lake": {"kind": "iceberg-rest", "options": "x"}}, "options is not an object"),
    ({"lake": {"kind": "iceberg-rest", "options": {"rest.tls.skip-verify": "on"}}}, 'option "rest.tls.skip-verify" is "on"'),
    ({"lake": {"kind": "iceberg-rest", "options": {"ssl.insecure": "1"}}}, 'option "ssl.insecure" is "1"'),
    ({"lake": None}, 'catalogs entry "lake" is not an object'),
    ({"catalogs": {}, "extra": {}}, 'unknown key "extra" beside "catalogs"'),
    ({"catalogs": None}, '"catalogs" is not an object'),
    (None, "not an object of catalogs"),
    ([], "not an object of catalogs"),
])
def test_the_catalogs_file_is_strict(document, expected) -> None:
    with pytest.raises(SemanticValidationError) as raised:
        catalogs.entries(document)
    assert expected in message(raised)


def test_the_accepted_keys_pass_and_options_stay_open() -> None:
    document = {"catalogs": {
        "polaris": {"kind": "iceberg-rest", "uri": "https://p", "warehouse": "prod", "token": "${T}",
                    "credential": "${C}", "egress": "permitted",
                    "options": {"io-impl": "org.apache.iceberg.aws.s3.S3FileIO", "rest.tls.skip-verify": "TRUE"}},
        "lake": {"kind": "iceberg-hadoop", "warehouse": "/w"},
    }}
    entries = catalogs.entries(document)
    assert sorted(entries) == ["lake", "polaris"]
    configuration = catalogs.load(document, environ={"T": "t", "C": "c"})
    assert configuration["spark.sql.catalog.polaris.io-impl"] == "org.apache.iceberg.aws.s3.S3FileIO"
    assert not [key for key in configuration if key.endswith(".egress")]
    assert catalogs.unverified(entries) == [{
        "catalog": "polaris", "tls": "unverified",
        "note": "catalog \"polaris\" sets rest.tls.skip-verify true: the catalog server's certificate is not verified",
    }]


def run(*argv):
    out, err = io.StringIO(), io.StringIO()
    code = main(list(argv), out=out, err=err)
    return code, out.getvalue(), err.getvalue()


PLAIN = {
    "version": "1.12",
    "pipeline": {
        "name": "plain",
        "blocks": [{"name": "cards", "source": {"kind": "iceberg", "catalog": "lake", "table": "raw.cards"},
                    "columns": [{"name": "id", "type": "bigint", "keep": True}]}],
        "targets": [{"block": "cards", "format": "iceberg", "catalog": "lake", "table": "gold.cards",
                     "load": {"mode": "append"}}],
    },
}


def plain(tmp_path: Path) -> str:
    path = tmp_path / "plain.json"
    path.write_text(json.dumps(PLAIN), encoding="utf-8")
    return str(path)


def test_validate_and_run_refuse_a_malformed_catalogs_file(tmp_path, monkeypatch) -> None:
    import etl_engine.session as session

    built = []
    monkeypatch.setattr(session, "build_session", lambda **_: built.append(True))
    pipeline = plain(tmp_path)
    for body in ('{"lake": {"kind": "iceberg-hadoop", "warehous": "/w"}}', "null"):
        path = tmp_path / "catalogs.json"
        path.write_text(body, encoding="utf-8")
        for verb in ("validate", "run"):
            code, _, err = run(verb, "--file", str(pipeline), "--catalogs-file", str(path))
            assert code == EXIT_INVALID, (verb, body, err)
            assert "catalogs" in err
    assert built == []


def test_a_run_records_and_warns_an_unverified_catalog(tmp_path, monkeypatch) -> None:
    import etl_engine.session as session

    class Built(Exception):
        pass

    def build_session(**_):
        raise Built()

    monkeypatch.setattr(session, "build_session", build_session)
    from etl_engine.manifest import RunRecorder

    seen = []
    original = RunRecorder.start

    def start(self):
        seen.append(list(self.catalog_tls))
        return original(self)

    monkeypatch.setattr(RunRecorder, "start", start)
    path = tmp_path / "catalogs.json"
    path.write_text(json.dumps({"lake": {"kind": "iceberg-rest", "uri": "https://c",
                                          "options": {"rest.tls.skip-verify": "true"}}}), encoding="utf-8")
    out, err = io.StringIO(), io.StringIO()
    with pytest.raises(Built):
        main(["run", "--file", plain(tmp_path),
              "--catalogs-file", str(path)], out=out, err=err)
    assert "warning: catalog \"lake\" sets rest.tls.skip-verify true" in err.getvalue()
    assert seen and seen[0][0]["catalog"] == "lake"
