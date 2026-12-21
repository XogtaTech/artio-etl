"""egressproxy (the local API's proxy rule) against testdata/proxy-conformance.json,
this repository's copy of artio-ingest's docs/proxy-conformance.json: the test
vectors every implementation of the proxy rule in the estate passes
(artio-ingest's docs/PROXY.md). ci/check.sh keeps the copy equal to artio-ingest's."""
import io
import json
import pathlib
import unittest
from unittest.mock import patch

try:
    from . import egressproxy, remotes
except ImportError:
    import egressproxy
    import remotes

SPEC = json.loads((pathlib.Path(__file__).resolve().parents[2] / "testdata" / "proxy-conformance.json")
                  .read_text(encoding="utf-8"))
RUNTIME = "python"


class ProxyConformance(unittest.TestCase):
    def test_the_runtime_reaches_proxies_over_the_schemes_the_spec_names(self):
        self.assertEqual(list(egressproxy.PROXY_SCHEMES), SPEC["runtimes"][RUNTIME]["proxy_schemes"])

    def test_every_case(self):
        self.assertTrue(SPEC["cases"])
        for case in SPEC["cases"]:
            with self.subTest(case["name"]):
                want = case.get("expect_by_runtime", {}).get(RUNTIME, case["expect"])
                try:
                    cfg = egressproxy.load(dict(case["env"]))
                except egressproxy.ProxyConfigError as e:
                    msg = str(e)
                    if case.get("must_not_contain"):
                        self.assertNotIn(case["must_not_contain"], msg)
                    self.assertTrue(want.startswith("refused "), "refused (%s); want %s" % (msg, want))
                    self.assertIn(want.split(" ", 1)[1], msg)
                    refused = True
                else:
                    refused = False
                    p = cfg.proxy_for(case["url"])
                    got = "direct" if p is None else "proxy " + egressproxy.canonical(p)
                    self.assertEqual(got, want)
                    if "record" in case:
                        self.assertEqual(cfg.redacted(), case["record"])
                # The git publishing path takes its proxy from the same rule:
                # an https destination gets the same answer, a refusal is a 422
                # naming the variable.
                if case["url"].startswith("https://"):
                    host = case["url"].split("://", 1)[1].split("/", 1)[0]
                    if host.startswith("[") or ":" in host:
                        continue
                    try:
                        with patch.object(remotes.sys, "stderr", io.StringIO()):
                            proxy = remotes.https_proxy(host, dict(case["env"]))
                    except remotes.RemoteError as e:
                        self.assertTrue(refused, e.detail)
                        self.assertEqual(e.status, 422)
                        self.assertIn(want.split(" ", 1)[1], e.detail)
                        continue
                    self.assertFalse(refused)
                    got = "direct" if proxy is None else "proxy http://%s:%d" % (
                        "[%s]" % proxy.host if ":" in proxy.host else proxy.host, proxy.port)
                    self.assertEqual(got, want)


if __name__ == "__main__":
    unittest.main()
