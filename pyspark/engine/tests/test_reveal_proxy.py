"""HTTPS_PROXY, HTTP_PROXY and NO_PROXY reach the Artio reveal jar's HTTP client.

The JDK client reads only its own proxy properties, and http.nonProxyHosts
cannot say the estate's proxy rule, so the jar applies the rule itself
(com.xogtatech.artio.reveal.ProxyEnv): read where the plan is made, carried in
it without credentials, and given to each executor's client as a
ProxySelector. The rule is artio-ingest's docs/PROXY.md; testdata/
proxy-conformance.json is this repository's copy of its test vectors, and the
jar passes every case for the jvm runtime. Like test_reveal_floor, this needs
only pyspark and the jar:

    ARTIO_REVEAL_JAR=.../artio-reveal-spark_2.12.jar \\
        pytest --noconftest tests/test_reveal_proxy.py
"""

from __future__ import annotations

import json
import os
import pathlib
import socket
import sys
import threading

import pytest

sys.path.insert(0, os.path.dirname(__file__))

pytest.importorskip("pyspark")

from etl_engine.reveal.spark import EXTENSIONS, MARKER, installed_scala, register, session_jar  # noqa: E402

PROPERTIES = ("https.proxyHost", "https.proxyPort", "http.nonProxyHosts")


@pytest.fixture(scope="module")
def session():
    from pyspark.sql import SparkSession

    active = SparkSession.getActiveSession()
    if active is None:
        jar = os.environ.get("ARTIO_REVEAL_JAR") or session_jar()
        if not jar:
            pytest.skip("no Artio reveal jar for Scala {} (run jvm/reveal/build.sh)".format(installed_scala()))
        try:
            active = (
                SparkSession.builder.master("local[2]").appName("reveal-proxy")
                .config("spark.ui.enabled", "false")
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
    yield active


@pytest.fixture
def clean_properties(session):
    system = session._jvm.java.lang.System
    saved = {key: system.getProperty(key) for key in PROPERTIES}
    for key in PROPERTIES:
        system.clearProperty(key)
    yield system
    for key, value in saved.items():
        if value is None:
            system.clearProperty(key)
        else:
            system.setProperty(key, value)


SPEC = json.loads((pathlib.Path(__file__).resolve().parents[3] / "testdata" / "proxy-conformance.json")
                  .read_text(encoding="utf-8"))
RUNTIME = "jvm"


def _jmap(session, values):
    jmap = session._jvm.java.util.HashMap()
    for key, value in (values or {}).items():
        jmap.put(key, value)
    return jmap


def test_the_jvm_reaches_proxies_over_the_schemes_the_spec_names(session) -> None:
    proxy_env = session._jvm.com.xogtatech.artio.reveal.ProxyEnv
    assert list(proxy_env.schemesJava()) == SPEC["runtimes"][RUNTIME]["proxy_schemes"]


@pytest.mark.parametrize("case", SPEC["cases"], ids=[c["name"] for c in SPEC["cases"]])
def test_conformance(session, case) -> None:
    proxy_env = session._jvm.com.xogtatech.artio.reveal.ProxyEnv
    want = case.get("expect_by_runtime", {}).get(RUNTIME, case["expect"])
    got = proxy_env.decideJava(_jmap(session, case["env"]), case["url"])
    if got.startswith("refused "):
        message = got[len("refused "):]
        assert MARKER in message
        if case.get("must_not_contain"):
            assert case["must_not_contain"] not in message
        assert want.startswith("refused "), "refused ({}); want {}".format(message, want)
        assert want.split(" ", 1)[1] in message
        return
    assert got == want
    if "record" in case:
        assert proxy_env.recordJava(_jmap(session, case["env"])) == case["record"]


def test_a_jvm_property_that_disagrees_is_warned(session) -> None:
    proxy_env = session._jvm.com.xogtatech.artio.reveal.ProxyEnv
    warned = list(proxy_env.disagreementsJava("http://proxy.corp:3128", _jmap(session, {"https.proxyHost": "other.corp"})))
    assert warned == ["-Dhttps.proxyHost=other.corp is set and is not used for vault requests: HTTPS_PROXY (proxy.corp) is"]
    # The JDK's own default for https.proxyPort is 443; the rule's is the scheme's, 80.
    assert list(proxy_env.disagreementsJava("http://proxy.corp", _jmap(session, {"https.proxyPort": "443"}))) == [
        "-Dhttps.proxyPort=443 is set and is not used for vault requests: HTTPS_PROXY (80) is"]
    assert list(proxy_env.disagreementsJava("http://proxy.corp:3128", _jmap(session, {
        "https.proxyHost": "proxy.corp", "https.proxyPort": "3128"}))) == []


class ConnectRecorder:
    """Records each CONNECT and refuses it, so no vault is ever reached."""

    def __init__(self):
        self.requests = []
        self.server = socket.socket()
        self.server.bind(("127.0.0.1", 0))
        self.server.listen()
        self.port = self.server.getsockname()[1]
        threading.Thread(target=self.serve, daemon=True).start()

    def serve(self):
        while True:
            try:
                conn, _ = self.server.accept()
            except OSError:
                return
            with conn:
                data = b""
                while b"\r\n\r\n" not in data:
                    chunk = conn.recv(4096)
                    if not chunk:
                        break
                    data += chunk
                self.requests.append(data.decode("latin-1"))
                conn.sendall(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n")


def test_the_vault_request_goes_through_the_connect_tunnel(session, clean_properties, tmp_path) -> None:
    proxy = ConnectRecorder()
    token = tmp_path / "token"
    token.write_text("workload-token")
    session.conf.set("spark.artio.reveal.httpsProxy", "http://ops:pa55word@127.0.0.1:{}".format(proxy.port))
    session.conf.set("spark.artio.reveal.noProxy", "vault.direct.test")
    try:
        register(session, custody_uri="https://vault.example.test:8200", keyring_uri="https://vault.example.test:8200",
                 token_file=str(token), timeout="2", environ={})
        with pytest.raises(Exception) as raised:
            session.sql("SELECT artio_detokenize(t, 'chargeback', 'c') AS v FROM VALUES ('tokA') AS x(t)").collect()
        assert MARKER in str(raised.value)
        assert proxy.requests, "the reveal client never asked the proxy"
        assert all(r.startswith("CONNECT vault.example.test:8200 HTTP/1.1") for r in proxy.requests)
        # The vault token travels inside the TLS tunnel, never to the proxy.
        assert not any("workload-token" in r or "Authorization: Bearer" in r for r in proxy.requests)
        # Applied to the reveal client only: the JVM's own proxy properties,
        # which every other client in this JVM reads, are left alone.
        for key in PROPERTIES:
            assert clean_properties.getProperty(key) is None
    finally:
        session.conf.unset("spark.artio.reveal.httpsProxy")
        session.conf.unset("spark.artio.reveal.noProxy")
        proxy.server.close()
