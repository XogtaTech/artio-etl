"""The connections file is read strictly, with the same closed key lists the
Go engine and artio-run read (testdata/config/config-keys.json, a copy of
artio-ingest's docs/config-keys.json): a misspelled egress or TLS setting is
refused, naming the key and the file, never quietly left out."""

from __future__ import annotations

import io
import json
from pathlib import Path

import pytest

from etl_engine.cli import EXIT_INVALID, main
from etl_engine.errors import ErrorCode, SemanticValidationError
from etl_engine.sources import connections as conns
from etl_engine.sources import parse_connections

KEYS = Path(__file__).resolve().parents[3] / "testdata" / "config" / "config-keys.json"


def test_the_key_lists_are_the_shared_schema() -> None:
    shared = json.loads(KEYS.read_text(encoding="utf-8"))["connections"]
    assert list(conns.FILE_KEYS) == shared["file_keys"]
    assert list(conns.ENTRY_KEYS) == shared["entry_keys"]
    assert list(conns.EGRESS) == shared["egress"]
    assert {driver: list(keys) for driver, keys in conns.DRIVER_PROPERTIES.items()} == shared["driver_properties"]


def refused(document, source="conn.json"):
    with pytest.raises(SemanticValidationError) as raised:
        parse_connections(document, source=source)
    (error,) = raised.value.errors
    assert error.code == ErrorCode.MALFORMED_CONNECTIONS
    return error


@pytest.mark.parametrize("document,expected", [
    # The reviewer's case: a typo'd egress was dropped and the entry read as
    # if it said nothing.
    ({"connections": {"out": {"url": "/srv/out", "egres": "protected"}}},
     'connections entry "out": unknown key "egres"'),
    ({"connections": {"k": {"driver": "kafka", "properties": {"brokers": "b:9093", "tsl": "true"}}}},
     'unknown properties key "tsl" for driver "kafka"'),
    ({"connections": {"k": {"driver": "Kafka", "propertiesRef": {"tls_cert": "env:X"}}}},
     'unknown propertiesRef key "tls_cert" for driver "kafka"'),
    ({"connections": {"s": {"driver": "sftp", "properties": {"known_host": "/k"}}}},
     'unknown properties key "known_host" for driver "sftp"'),
    ({"connections": {"out": {"url": "/srv/out", "egress": "yes"}}}, 'connections entry "out": egress "yes"'),
    ({"connections": {"out": {"url": "/srv/out", "egress": 1}}}, 'connections entry "out": egress is not a string'),
    ({"connections": {"db": {"url": "jdbc:x", "properties": {"ssl": True}}}}, 'properties: "ssl" is not a string'),
    ({"connections": {"db": {"url": "jdbc:x", "properties": "ssl=true"}}}, "properties is not an object"),
    ({"connections": {"db": None}}, 'connections entry "db" is not an object'),
    ({"connections": {}, "extra": {}}, 'the connections file: unknown key "extra"'),
    # The bare mapping is not the shape the Go engine reads, so it is refused
    # here too, naming the first entry as the unknown key.
    ({"db": {"url": "jdbc:x"}}, 'the connections file: unknown key "db"'),
    ({"connections": []}, '"connections" is not an object'),
    (None, "the connections file is not an object"),
    ([], "the connections file is not an object"),
    ({"connections": {"db": {"urlRef": "vault:secret/db#url"}}},
     'connections entry "db": urlRef names a secret reference, which this engine does not resolve'),
    ({"connections": {"db": {"url": "jdbc:x", "propertiesRef": {"password": "env:PW"}}}},
     'connections entry "db": propertiesRef names a secret reference'),
])
def test_the_connections_file_is_strict(document, expected) -> None:
    error = refused(document)
    assert error.message.startswith("conn.json: ")
    assert expected in error.message
    assert error.details["file"] == "conn.json"


def test_the_accepted_keys_pass() -> None:
    parsed = parse_connections({"connections": {
        "db": {"url": "jdbc:postgresql://h/d", "driver": "org.postgresql.Driver",
               "properties": {"user": "u", "sslmode": "verify-full"}, "egress": "protected"},
        "files": {"driver": "file", "url": "s3a://bucket/landing", "basePath": "/srv/landing",
                  "properties": {"file_mode": "0640"}, "egress": "permitted"},
        "k": {"driver": "kafka", "properties": {"brokers": "b:9093", "tls": "true"}},
        "bare": {},
        "nulls": {"url": None, "driver": None, "properties": None},
    }})
    assert parsed["db"].properties == {"user": "u", "sslmode": "verify-full"}
    assert parsed["db"].egress == "protected"
    # basePath wins over url for a file source, as on the Go engine.
    assert parsed["files"].location == "/srv/landing"
    assert parsed["db"].location == "jdbc:postgresql://h/d"
    assert parsed["bare"].driver is None and parsed["bare"].url == ""
    assert parsed["nulls"].properties == {}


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


def test_run_and_lineage_refuse_a_typo_naming_the_key_and_the_file(tmp_path, monkeypatch) -> None:
    import etl_engine.session as session

    built = []
    monkeypatch.setattr(session, "build_session", lambda **_: built.append(True))
    pipeline = tmp_path / "plain.json"
    pipeline.write_text(json.dumps(PLAIN), encoding="utf-8")
    path = tmp_path / "connections.json"
    path.write_text(json.dumps({"connections": {"out": {"url": "/srv/out", "egres": "protected"}}}),
                    encoding="utf-8")
    for verb in ("run", "lineage"):
        code, out, err = run(verb, "--file", str(pipeline), "--connections-file", str(path))
        assert code == EXIT_INVALID, (verb, err)
        assert "MALFORMED_CONNECTIONS" in err
        assert 'unknown key "egres"' in err
        assert str(path) in err
        assert out == ""
    code, _, err = run("run", "--json", "--file", str(pipeline), "--connections-file", str(path))
    assert code == EXIT_INVALID
    (reported,) = json.loads(err)
    assert reported["code"] == "MALFORMED_CONNECTIONS"
    assert reported["details"] == {"connection": "out", "key": "egres", "file": str(path)}
    assert built == []


def test_a_refused_catalogs_file_is_named(tmp_path) -> None:
    pipeline = tmp_path / "plain.json"
    pipeline.write_text(json.dumps(PLAIN), encoding="utf-8")
    path = tmp_path / "catalogs.json"
    path.write_text(json.dumps({"lake": {"kind": "iceberg-hadoop", "warehous": "/w"}}), encoding="utf-8")
    code, _, err = run("validate", "--file", str(pipeline), "--catalogs-file", str(path))
    assert code == EXIT_INVALID
    assert '{}: catalogs entry "lake": unknown key "warehous"'.format(path) in err
