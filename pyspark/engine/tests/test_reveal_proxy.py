"""HTTPS_PROXY and NO_PROXY reach the Artio reveal jar's HTTP client.

The JDK client reads only its own proxy properties, so the jar maps the
variables onto them (com.xogtatech.artio.reveal.ProxyEnv): read where the plan
is made, carried in it without credentials, applied on each executor unless the
JVM was given its own -Dhttps.proxyHost. Like test_reveal_floor, this needs only
pyspark and the jar:

    ARTIO_REVEAL_JAR=.../artio-reveal-spark_2.12.jar \\
        pytest --noconftest tests/test_reveal_proxy.py
"""

from __future__ import annotations

import os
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


def _plan(session, proxy, no_proxy=None, kubernetes=None, current=None):
    jmap = session._jvm.java.util.HashMap()
    for key, value in (current or {}).items():
        jmap.put(key, value)
    return dict(session._jvm.com.xogtatech.artio.reveal.ProxyEnv.planJava(proxy, no_proxy, kubernetes, jmap))


def test_the_proxy_maps_onto_the_jvm_properties(session) -> None:
    plan = _plan(session, "http://ops:pa55word@proxy.corp:3128", ".corp.example,vault.local:8200,10.0.0.0/8",
                 kubernetes="10.96.0.1")
    assert plan["https.proxyHost"] == "proxy.corp"
    assert plan["https.proxyPort"] == "3128"
    hosts = plan["http.nonProxyHosts"].split("|")
    # NO_PROXY, in the JDK's pattern language.
    for pattern in ("*.corp.example", "corp.example", "vault.local", "*.vault.local", "10.*"):
        assert pattern in hosts
    # Always direct: loopback, link-local, metadata and the in-cluster API.
    for pattern in ("localhost", "127.*", "[::1]", "169.254.*", "metadata.google.internal",
                    "[fd00:ec2::254]", "10.96.0.1"):
        assert pattern in hosts
    assert not any("pa55word" in value for value in plan.values())
    assert _plan(session, None) == {}
    assert _plan(session, "http://proxy.corp:3128", "*") == {}


def test_an_explicit_property_wins_and_a_disagreement_is_warned(session) -> None:
    plan = _plan(session, "http://proxy.corp:3128", current={"https.proxyHost": "other.corp"})
    assert "https.proxyHost" not in plan
    assert plan["https.proxyPort"] == "3128"
    assert any("-Dhttps.proxyHost=other.corp is set explicitly and wins" in value
               for key, value in plan.items() if key.startswith("warning."))
    agreeing = _plan(session, "http://proxy.corp:3128", current={"https.proxyHost": "proxy.corp"})
    assert "https.proxyHost" not in agreeing
    assert not [key for key in agreeing if key.startswith("warning.")]


@pytest.mark.parametrize("value", ["http://", "http://proxy.corp:99999", "http://proxy.corp:port",
                                   "https://proxy.corp:443", "http://proxy.corp:3128/path",
                                   "http://ops:pa55word@proxy.corp:0"])
def test_a_malformed_proxy_is_refused_naming_the_variable(session, value) -> None:
    with pytest.raises(Exception) as raised:
        _plan(session, value)
    text = str(raised.value)
    assert MARKER + " HTTPS_PROXY is not a valid proxy URL" in text
    assert "pa55word" not in text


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
        assert clean_properties.getProperty("https.proxyHost") == "127.0.0.1"
        assert "vault.direct.test" in clean_properties.getProperty("http.nonProxyHosts").split("|")
    finally:
        session.conf.unset("spark.artio.reveal.httpsProxy")
        session.conf.unset("spark.artio.reveal.noProxy")
        proxy.server.close()
