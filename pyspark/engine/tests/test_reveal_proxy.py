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

PROPERTIES = ("https.proxyHost", "https.proxyPort", "http.proxyHost", "http.proxyPort", "http.nonProxyHosts")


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
    # An explicit -D wins (artio-ingest docs/PROXY.md, rule 9a), so the
    # warning says the environment's value is the one not used.
    warned = list(proxy_env.disagreementsJava("http://proxy.corp:3128", _jmap(session, {"https.proxyHost": "other.corp"})))
    assert warned == ["-Dhttps.proxyHost=other.corp is set explicitly and wins over the value from the environment "
                      "(proxy.corp) for vault requests"]
    # The JDK's own default for https.proxyPort is 443; the rule's is the scheme's, 80.
    assert list(proxy_env.disagreementsJava("http://proxy.corp", _jmap(session, {"https.proxyPort": "443"}))) == [
        "-Dhttps.proxyPort=443 is set explicitly and wins over the value from the environment (80) for vault requests"]
    assert list(proxy_env.disagreementsJava("http://proxy.corp:3128", _jmap(session, {
        "https.proxyHost": "proxy.corp", "https.proxyPort": "3128"}))) == []
    # HTTP_PROXY against -Dhttp.proxyHost too.
    assert list(proxy_env.disagreementsJava(None, "http://web.corp:8080", _jmap(session, {
        "http.proxyHost": "other.corp", "http.proxyPort": "8080"}))) == [
        "-Dhttp.proxyHost=other.corp is set explicitly and wins over the value from the environment "
        "(web.corp) for vault requests"]


def test_an_explicit_jvm_proxy_wins_over_the_variables(session, clean_properties) -> None:
    proxy_env = session._jvm.com.xogtatech.artio.reveal.ProxyEnv
    env = _jmap(session, {"HTTPS_PROXY": "http://env.proxy.test:3128", "NO_PROXY": "direct.example.test"})
    vault = "https://vault.example.test:8200/v1/reveal"
    # No -D: the variables decide.
    assert proxy_env.selectJava(env, vault) == "proxy env.proxy.test:3128"
    clean_properties.setProperty("https.proxyHost", "jvm.proxy.test")
    clean_properties.setProperty("https.proxyPort", "8443")
    # An explicit -Dhttps.proxyHost wins, as in artio-dr and Orchestra's runners.
    assert proxy_env.selectJava(env, vault) == "proxy jvm.proxy.test:8443"
    # Under the JVM's selector, NO_PROXY is the JVM's http.nonProxyHosts, not the variable.
    assert proxy_env.selectJava(env, "https://direct.example.test/") == "proxy jvm.proxy.test:8443"
    clean_properties.setProperty("http.nonProxyHosts", "*.example.test")
    assert proxy_env.selectJava(env, vault) == "direct"
    clean_properties.clearProperty("http.nonProxyHosts")
    # The always-direct destinations stay direct whatever the JVM says.
    for url in ("https://169.254.169.254/latest", "https://2852039166/", "https://metadata.google.internal/",
                "https://[fe80::1]/", "https://localhost:8200/"):
        assert proxy_env.selectJava(env, url) == "direct", url
    # With no variables at all, the -D proxy is still used.
    assert proxy_env.selectJava(_jmap(session, {}), vault) == "proxy jvm.proxy.test:8443"
    # -Dhttp.proxyHost alone is explicit too: https keeps no proxy (the JVM's
    # own https.proxyHost is unset), never the variable's.
    clean_properties.clearProperty("https.proxyHost")
    clean_properties.clearProperty("https.proxyPort")
    clean_properties.setProperty("http.proxyHost", "jvm.web.test")
    assert proxy_env.selectJava(env, vault) == "direct"
    assert proxy_env.selectJava(env, "http://vault.example.test:8200/") == "proxy jvm.web.test:80"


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


def test_an_explicit_jvm_proxy_carries_the_vault_request(session, clean_properties, tmp_path) -> None:
    env_proxy, jvm_proxy = ConnectRecorder(), ConnectRecorder()
    token = tmp_path / "token"
    token.write_text("workload-token")
    session.conf.set("spark.artio.reveal.httpsProxy", "http://127.0.0.1:{}".format(env_proxy.port))
    clean_properties.setProperty("https.proxyHost", "127.0.0.1")
    clean_properties.setProperty("https.proxyPort", str(jvm_proxy.port))
    try:
        register(session, custody_uri="https://vault.explicit.test:8200", keyring_uri="https://vault.explicit.test:8200",
                 token_file=str(token), timeout="2", environ={})
        with pytest.raises(Exception) as raised:
            session.sql("SELECT artio_detokenize(t, 'chargeback', 'c') AS v FROM VALUES ('tokB') AS x(t)").collect()
        assert MARKER in str(raised.value)
        # The JVM's explicit -Dhttps.proxyHost carried it; HTTPS_PROXY's proxy was never asked.
        assert jvm_proxy.requests, "the reveal client never asked the -Dhttps.proxyHost proxy"
        assert all(r.startswith("CONNECT vault.explicit.test:8200 HTTP/1.1") for r in jvm_proxy.requests)
        assert not env_proxy.requests
        assert not any("workload-token" in r for r in jvm_proxy.requests)
    finally:
        session.conf.unset("spark.artio.reveal.httpsProxy")
        env_proxy.server.close()
        jvm_proxy.server.close()
