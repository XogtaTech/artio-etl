"""The Artio reveal jar's SQL functions, on whichever Spark is installed.

`artio_detokenize` and `artio_decrypt` are JVM functions (jvm/reveal), so this
module needs only pyspark, the jar and the in-process fake vault. It does not
use the engine's conftest or models, and it builds its data with SQL VALUES, so
no Python function is pickled. It runs on the platform floor (Cloudera Base
7.3.1 SP3: Spark 3.5.4, Python 3.11, Java 17) as well as on the engine's
Spark 4. On the floor:

    ARTIO_REVEAL_JAR=.../artio-reveal-spark_2.12.jar \\
        pytest --noconftest tests/test_reveal_floor.py

In the ordinary suite the shared session already carries the jar and the
extension when `jvm/reveal/build.sh` has been run; without the jar the module
is skipped.
"""

from __future__ import annotations

import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(__file__))

pytest.importorskip("pyspark")

from reveal_fake import FakeVault  # noqa: E402

from etl_engine.reveal.spark import EXTENSIONS, MARKER, installed_scala, register, session_jar  # noqa: E402

CARDS = {"tokA": "4111111111111111", "tokB": "5555555555554444"}

ROWS = (
    "SELECT * FROM VALUES "
    "(1L, 7L, 'tokA', 'enc:ada'), (2L, 8L, 'tokB', CAST(NULL AS STRING)), "
    "(3L, 7L, CAST(NULL AS STRING), 'enc:ada'), (4L, 9L, 'tokA', ''), (5L, 9L, 'tokA', 'enc:bo') "
    "AS t(id, cid, pan, email)"
)
QUERY = (
    "SELECT id, artio_detokenize(pan, 'chargeback', 'raw.t.pan') AS pan, "
    "artio_decrypt(email, concat('customer:', CAST(cid AS STRING)), 'chargeback', 'raw.t.email', 'pii') AS email "
    "FROM reveal_rows ORDER BY id"
)


def _jar():
    return os.environ.get("ARTIO_REVEAL_JAR") or session_jar()


@pytest.fixture(scope="module")
def session():
    from pyspark.sql import SparkSession

    active = SparkSession.getActiveSession()
    if active is None:
        jar = _jar()
        if not jar:
            pytest.skip("no Artio reveal jar for Scala {} (run jvm/reveal/build.sh)".format(installed_scala()))
        try:
            active = (
                SparkSession.builder.master("local[2]").appName("reveal-jvm")
                .config("spark.ui.enabled", "false")
                .config("spark.sql.shuffle.partitions", "2")
                .config("spark.jars", jar)
                .config("spark.sql.extensions", EXTENSIONS)
                .getOrCreate()
            )
        except Exception as failure:  # no JVM on this machine
            pytest.skip("no Spark session: {}".format(failure))
    try:
        active._jvm.com.xogtatech.artio.reveal.Reveal.functions()
    except Exception:
        pytest.skip("the Artio reveal jar is not on this session's classpath (run jvm/reveal/build.sh)")
    active.sql(ROWS).createOrReplaceTempView("reveal_rows")
    yield active


@pytest.fixture
def vault():
    fake = FakeVault(CARDS)
    yield fake
    fake.close()


@pytest.fixture
def token(tmp_path):
    path = tmp_path / "token"
    path.write_text("workload-token-1")
    return path


@pytest.fixture
def reveal(session, vault, token):
    register(session, custody_uri=vault.uri, keyring_uri=vault.uri, token_file=str(token),
             query_id="jvm-test", batch="3", timeout="2", allow_loopback_http="1")
    return session


def _failure(run):
    with pytest.raises(Exception) as raised:
        run()
    text = str(raised.value)
    assert MARKER in text
    return text[text.find(MARKER):].splitlines()[0]


def test_reveals_positionally_in_batches(reveal, vault) -> None:
    rows = reveal.sql(QUERY).collect()
    assert [row.pan for row in rows] == [CARDS["tokA"], CARDS["tokB"], None, CARDS["tokA"], CARDS["tokA"]]
    assert [row.email for row in rows] == [
        "ada|customer:7", None, "ada|customer:7", "", "bo|customer:9",
    ]
    detokenize = vault.bodies("/v1/reveal/detokenize")
    # Nulls and empties are never sent; each request is deduplicated and no
    # larger than the batch; every request names purpose, column, class, query.
    assert detokenize and all(len(body["tokens"]) <= 3 for body in detokenize)
    assert all(len(set(body["tokens"])) == len(body["tokens"]) for body in detokenize)
    assert all(None not in body["tokens"] and "" not in body["tokens"] for body in detokenize)
    assert {(b["purpose"], b["column"], b["class"], b["query_id"]) for b in detokenize} == {
        ("chargeback", "raw.t.pan", "pci", "jvm-test")}
    decrypt = vault.bodies("/v1/reveal/decrypt")
    assert {(b["column"], b["class"]) for b in decrypt} == {("raw.t.email", "pii")}
    assert all(len(b["subjects"]) == len(b["values"]) for b in decrypt)


def test_the_plan_reveals_in_a_batching_operator(reveal) -> None:
    plan = reveal.sql(QUERY)._jdf.queryExecution().executedPlan().toString()
    assert "RevealEval" in plan


def test_the_identity_token_is_read_for_every_request(reveal, vault, token) -> None:
    reveal.sql(QUERY).collect()
    token.write_text("workload-token-2")
    reveal.sql(QUERY).collect()
    seen = {request["authorization"] for request in vault.requests}
    assert seen == {"Bearer workload-token-1", "Bearer workload-token-2"}


def test_a_busy_vault_is_retried(reveal, vault) -> None:
    vault.script = [503]
    assert reveal.sql(QUERY).collect()[0].pan == CARDS["tokA"]


def test_a_batch_keeps_its_number_at_each_try(reveal, vault) -> None:
    """The vault charges a grant once for a batch that is asked for again, and
    knows it by its number."""
    vault.script = [503, 503]
    reveal.sql(QUERY).collect()
    # Two tasks can ask for the same values: those are two batches.
    sent = {}
    for request in vault.requests:
        sent.setdefault(request["number"], []).append(request["body"])
    assert None not in sent
    assert all(body == bodies[0] for bodies in sent.values() for body in bodies)
    assert sum(len(bodies) - 1 for bodies in sent.values()) == 2


def test_a_session_for_reveals_encrypts_what_it_spills(monkeypatch, tmp_path) -> None:
    from etl_engine.reveal import spark as module

    jar = tmp_path / "reveal.jar"
    jar.write_bytes(b"")
    monkeypatch.setattr(module, "session_jar", lambda environ=None: str(jar))
    assert module.session_configuration({})[module.IO_ENCRYPTION] == "true"
    # Somebody who set it decides.
    assert module.IO_ENCRYPTION not in module.session_configuration({module.IO_ENCRYPTION: "false"})
    monkeypatch.setattr(module, "session_jar", lambda environ=None: None)
    assert module.session_configuration({}) == {}


def test_a_session_that_spills_in_the_clear_is_named(caplog) -> None:
    from types import SimpleNamespace

    from etl_engine.reveal import spark as module

    for value, warned in (("true", False), ("false", True), (None, True)):
        conf = SimpleNamespace(get=lambda key, default, value=value: default if value is None else value)
        caplog.clear()
        module._warn_if_spills_are_clear(SimpleNamespace(sparkContext=SimpleNamespace(getConf=lambda conf=conf: conf)))
        assert ("REVEAL_SPILL_NOT_ENCRYPTED" in caplog.text) is warned


def test_a_refusal_is_not_retried_and_fails_the_query(reveal, vault) -> None:
    vault.refuse = (403, "no-grant")
    line = _failure(lambda: reveal.sql(
        "SELECT artio_detokenize(pan, 'chargeback', 'c') AS pan FROM reveal_rows").collect())
    assert "HTTP 403" in line and "no-grant" in line
    assert CARDS["tokA"] not in line and "tokA" not in line
    # At most one request per task (two partitions), none of them retried.
    assert len(vault.requests) <= 2


def test_an_unreachable_vault_fails_closed(reveal, vault) -> None:
    vault.close()
    line = _failure(lambda: reveal.sql(QUERY).collect())
    assert "gave up" in line or "unreachable" in line


def test_a_redirect_is_never_followed(reveal, vault) -> None:
    vault.redirect_to = "http://127.0.0.1:9/elsewhere"
    line = _failure(lambda: reveal.sql(QUERY).collect())
    assert "redirect" in line


def test_a_short_answer_fails(reveal, vault) -> None:
    vault.short = True
    line = _failure(lambda: reveal.sql(QUERY).collect())
    assert "short answer" in line


def test_no_identity_fails_before_any_request(session, vault) -> None:
    session.conf.unset("spark.artio.reveal.tokenFile")
    register(session, custody_uri=vault.uri, keyring_uri=vault.uri, allow_loopback_http="1", environ={})
    line = _failure(lambda: session.sql(QUERY).collect())
    assert "ARTIO_REVEAL_TOKEN_FILE" in line
    assert vault.requests == []


def test_plain_http_to_a_remote_host_is_refused(session, vault, token) -> None:
    # Even with the development flag: it covers loopback only.
    register(session, custody_uri="http://vault.example.test:8443", keyring_uri=vault.uri, token_file=str(token),
             allow_loopback_http="1")
    line = _failure(lambda: session.sql(QUERY).collect())
    assert "not loopback" in line and "https only" in line


def test_plain_http_to_loopback_needs_the_development_flag(session, vault, token) -> None:
    session.conf.unset("spark.artio.reveal.allowLoopbackHttp")
    register(session, custody_uri=vault.uri, keyring_uri=vault.uri, token_file=str(token), environ={})
    line = _failure(lambda: session.sql(QUERY).collect())
    assert "ARTIO_ALLOW_LOOPBACK_HTTP=1" in line
    assert vault.requests == []
