"""Offline provider/transport tests. No test permits a real provider connection."""
import base64
import io
import json
import os
import ssl
import stat
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

if __package__:
    from . import remotes
else:
    import remotes

HEAD = "a" * 40
BLOB = "b" * 40
COMMIT = "c" * 40
COMMIT_URLS = {"github": "https://github.com/team/project/commit/" + COMMIT,
               "bitbucket": "https://bitbucket.org/team/project/commits/" + COMMIT}
SNAPSHOT_URLS = {"github": "https://github.com/team/project/blob/" + COMMIT + "/",
                 "bitbucket": "https://bitbucket.org/team/project/src/" + COMMIT + "/"}
RAW = b'{ "pipeline": {"name": "saved"} }\n'
NAME = "customer data.pipeline.json"
SECRET = "ghp_do_not_persist_or_log_this_test_token"


def config(provider="github", **changes):
    return {"provider": provider, "repo": "team/project", "branch": "main",
            "directory": "pipelines", "token_env": "ETL_GIT_TOKEN", **changes}


def ui_config(provider="github", **changes):
    # The UI sends all seven fields, including empty inactive/optional values.
    return {"provider": provider, "repo": "team/project", "branch": "main",
            "directory": "pipelines", "token_env": "ETL_GIT_TOKEN",
            "token_file": "", "username": "", **changes}


class ScriptedTransport:
    def __init__(self, test, steps):
        self.test = test
        self.steps = list(steps)
        self.calls = []

    def request(self, method, path, body=None, content_type="application/json"):
        self.calls.append((method, path, body, content_type))
        self.test.assertTrue(self.steps, "unexpected provider call")
        expected_method, fragment, status, result = self.steps.pop(0)
        self.test.assertEqual(method, expected_method)
        self.test.assertIn(fragment, path)
        return status, result


def branch_response(provider, sha=HEAD):
    return {"object": {"sha": sha}} if provider == "github" else {"target": {"hash": sha}}


def steps_for(provider, mode, *, existing_pr=False, partial=False, new_file=False, directory="pipelines"):
    ref = "/git/ref/heads/" if provider == "github" else "/refs/branches/"
    steps = []
    if mode == "pr":
        steps += [("GET", ref, 404, {}), ("GET", ref + "main", 200, branch_response(provider)),
                  ("POST", "/git/refs" if provider == "github" else "/refs/branches", 201, {}),
                  ("GET", ref, 200, branch_response(provider))]
    else:
        steps += [("GET", ref + "main", 200, branch_response(provider))]
    if provider == "github":
        contents = "/contents/" + (directory + "/" if directory else "") + "customer%20data.pipeline.json"
        steps += [("GET", contents, 404 if new_file else 200, {"sha": BLOB}),
                  ("PUT", contents, 201, {"commit": {"sha": COMMIT, "html_url": "https://evil.invalid/"}})]
    else:
        steps += [("POST", "/src", 201, {"hash": COMMIT, "links": {"html": {"href": "https://evil.invalid/"}}})]
    if mode == "pr":
        pulls = "/pulls" if provider == "github" else "/pullrequests"
        pr = {"number": 7, "id": 7, "html_url": "http://evil.invalid/", "links": {"html": {"href": "https://evil.invalid/"}}}
        listing = ([pr] if existing_pr else [])
        if provider == "bitbucket":
            listing = {"values": listing}
        steps += [("GET", pulls + "?", 200, listing)]
        if not existing_pr:
            steps += [("POST", pulls, 403 if partial else 201, pr)]
    return steps


class SettingsTests(unittest.TestCase):
    def test_root_directory_survives_save_load_and_public_config(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "remote.json"
            settings = remotes.Settings(str(path))
            for provider in ("github", "bitbucket"):
                for source in ("env", "file"):
                    for explicit_root in (True, False):
                        with self.subTest(provider=provider, source=source, explicit_root=explicit_root):
                            payload = ui_config(provider, directory="",
                                                token_env="ETL_GIT_TOKEN" if source == "env" else "",
                                                token_file="/run/secrets/git" if source == "file" else "")
                            if not explicit_root:
                                del payload["directory"]
                            original = dict(payload)
                            expected = config(provider, directory="")
                            if source == "file":
                                del expected["token_env"]
                                expected["token_file"] = "/run/secrets/git"
                            with patch.object(remotes, "resolve_token", side_effect=AssertionError("settings must not resolve tokens")):
                                saved = settings.save(payload)
                                self.assertEqual(payload, original)
                                self.assertEqual(saved, expected)
                                self.assertEqual(json.loads(path.read_text()), expected)
                                loaded = settings.load()
                                self.assertEqual(loaded, expected)
                                self.assertEqual(remotes.public_config(loaded), {
                                    "configured": True, **expected, "revision": remotes.revision(expected),
                                })
                                # Existing settings without directory must also load as root.
                                path.write_text(json.dumps(payload))
                                self.assertEqual(settings.load(), expected)
                                self.assertEqual(remotes.public_config(settings.load())["directory"], "")

    def test_atomic_reference_only_permissions_and_get_without_lookup(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "settings" / "remote.json"
            settings = remotes.Settings(str(path))
            with patch.dict(os.environ, {"ETL_GIT_TOKEN": SECRET}), patch.object(remotes, "resolve_token", side_effect=AssertionError):
                self.assertIsNone(settings.load())
                stored = settings.save(config())
                self.assertEqual(settings.load(), stored)
                self.assertNotIn(SECRET, path.read_text())
                self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
                first = remotes.revision(stored)
                self.assertEqual(first, remotes.revision(dict(reversed(list(stored.items())))))
                self.assertNotEqual(first, remotes.revision(settings.save(config(branch="release"))))
                self.assertEqual(list(path.parent.iterdir()), [path])
                settings.delete()
                settings.delete()
                self.assertIsNone(settings.load())

    def test_corrupt_and_symlink_settings_are_errors(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "remote.json"
            settings = remotes.Settings(str(path))
            for raw in (b"{bad " + SECRET.encode(), b"[]", b'{"provider":{}}', b"x" * (remotes.JSON_LIMIT + 1)):
                path.write_bytes(raw)
                with self.assertRaises(remotes.RemoteError) as caught:
                    settings.load()
                self.assertEqual(caught.exception.status, 500)
                self.assertNotIn(SECRET, str(caught.exception))
            path.unlink()
            path.symlink_to(Path(directory) / "missing")
            with self.assertRaises(remotes.RemoteError):
                settings.load()

    def test_settings_failed_replace_preserves_previous_and_cleans_temp(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "remote.json"
            settings = remotes.Settings(str(path))
            settings.save(config())
            with patch.object(remotes.os, "replace", side_effect=OSError(SECRET)):
                with self.assertRaises(remotes.RemoteError) as caught:
                    settings.save(config(branch="other"))
            self.assertNotIn(SECRET, str(caught.exception))
            self.assertEqual(settings.load(), config())
            self.assertEqual(list(Path(directory).iterdir()), [path])

    def test_reject_values_unknown_fields_and_unsafe_refs(self):
        cases = [[], {**config(), "token": SECRET}, {**config(), "api_base": "https://evil.invalid"},
                 {**config(), "token_file": "/tmp/token"}, {k: v for k, v in config().items() if k != "token_env"}]  # nosec B108 -- test fixture
        for field, values in {
            "provider": ["gitlab", {}, None], "repo": ["https://github.com/a/b", "../b", "a/b/c", "a/b?x"],
            "branch": ["-x", "a..b", "a.lock", "a/.b", "a//b", "a/", "a@{x", "a\n"],
            "directory": ["../pipelines", "/pipelines", "a//b", ".git", "a\\b"],
            "token_env": [SECRET, "secretref://vault/token", "Bearer abc", "x=y", "", None],
            "username": ["u:password", "x\r\ny", None],
        }.items():
            cases.extend({**config(), field: value} for value in values)
        for candidate in cases:
            with self.subTest(candidate=candidate), self.assertRaises(remotes.RemoteError):
                remotes.validate_config(candidate)
        for value in (SECRET, "vault://token", "/tmp/../token", "/tmp/token\n", "/tmp/", "/tmp//token"):  # nosec B108 -- test fixture
            candidate = config()
            del candidate["token_env"]
            candidate["token_file"] = value
            with self.subTest(value=value), self.assertRaises(remotes.RemoteError):
                remotes.validate_config(candidate)

    def test_full_ui_payload_rejects_nonstring_fields_and_invalid_reference_choices(self):
        for source in ("env", "file"):
            payload = ui_config(token_env="ETL_GIT_TOKEN" if source == "env" else "",
                                token_file="/run/secrets/git" if source == "file" else "")
            for field in payload:
                for value in (None, False, 0, [], {}):
                    with self.subTest(source=source, field=field, value=value):
                        with self.assertRaises(remotes.RemoteError) as caught:
                            remotes.validate_config({**payload, field: value})
                        self.assertEqual(caught.exception.status, 422)
        for refs in ({"token_env": "", "token_file": ""},
                     {"token_env": "ETL_GIT_TOKEN", "token_file": "/run/secrets/git"}):
            with self.subTest(refs=refs), self.assertRaises(remotes.RemoteError):
                remotes.validate_config(ui_config(**refs))

    def test_token_file_bounded_trimmed_and_nonregular_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "token"
            cfg = config()
            del cfg["token_env"]
            cfg["token_file"] = str(path)
            path.write_text("  " + SECRET + "\n")
            self.assertEqual(remotes.resolve_token(cfg), SECRET)
            for data in ("", "x\ny", "x\x00y", "é", "x" * (remotes.TOKEN_LIMIT + 1)):
                path.write_text(data)
                with self.assertRaises(remotes.RemoteError):
                    remotes.resolve_token(cfg)
            path.unlink()
            os.mkfifo(path)
            with self.assertRaises(remotes.RemoteError):
                remotes.resolve_token(cfg)

    def test_token_missing_never_constructs_transport(self):
        for value in ("", "a\rb", "a b", "a" * (remotes.TOKEN_LIMIT + 1)):
            with patch.dict(os.environ, {"ETL_GIT_TOKEN": value}), patch.object(remotes, "Transport") as transport:
                with self.assertRaises(remotes.RemoteError):
                    remotes.publish(config(), NAME, RAW, "push", "publish")
                transport.assert_not_called()


class ProviderTests(unittest.TestCase):
    def setUp(self):
        self.network = patch.object(remotes.http.client, "HTTPSConnection", side_effect=AssertionError("live network forbidden"))
        self.network.start()
        self.addCleanup(self.network.stop)

    def test_both_providers_and_modes_exact_bytes_concurrency_and_safe_links(self):
        for provider in ("github", "bitbucket"):
            for mode in ("push", "pr"):
                with self.subTest(provider=provider, mode=mode):
                    transport = ScriptedTransport(self, steps_for(provider, mode))
                    result = remotes.Publisher(config(provider), transport).publish(NAME, RAW, mode, "Publish saved")
                    self.assertFalse(transport.steps)
                    self.assertEqual(result["commit"], COMMIT_URLS[provider])
                    self.assertEqual(result["url"], SNAPSHOT_URLS[provider] + "pipelines/customer%20data.pipeline.json")
                    self.assertEqual(result["path"], "pipelines/" + NAME)
                    branch = "main" if mode == "push" else remotes.pipeline_branch(NAME, "main")
                    self.assertEqual(result["branch"], branch)
                    self.assertEqual(result["mode"], mode)
                    self.assertNotIn("warning", result)
                    self.assertNotIn("evil", json.dumps(result))
                    self.assertTrue(result["url"].startswith("https://" + remotes.WEB_HOSTS[provider] + "/team/project/"))
                    if provider == "github":
                        write = next(c for c in transport.calls if c[0] == "PUT")
                        self.assertEqual(base64.b64decode(write[2]["content"]), RAW)
                        self.assertEqual(write[2]["sha"], BLOB)
                        self.assertEqual(write[2]["branch"], branch)
                    else:
                        write = next(c for c in transport.calls if c[1].endswith("/src"))
                        self.assertIn(b'name="parents"\r\n\r\n' + HEAD.encode(), write[2])
                        self.assertIn(b'name="/pipelines/customer data.pipeline.json"', write[2])
                        self.assertIn(b"\r\n\r\n" + RAW + b"\r\n--", write[2])
                    self.assertEqual("pull_request" in result, mode == "pr")

    def test_existing_pr_reused_and_partial_success_is_truthful(self):
        for provider in ("github", "bitbucket"):
            for existing in (True, False):
                with self.subTest(provider=provider, existing=existing):
                    transport = ScriptedTransport(self, steps_for(provider, "pr", existing_pr=existing, partial=not existing))
                    result = remotes.Publisher(config(provider), transport).publish(NAME, RAW, "pr", "Publish")
                    self.assertEqual(result["commit"], COMMIT_URLS[provider])
                    self.assertEqual(result["url"], SNAPSHOT_URLS[provider] + "pipelines/customer%20data.pipeline.json")
                    self.assertFalse(transport.steps)
                    self.assertEqual("warning" in result, not existing)
                    self.assertEqual("pull_request" in result, existing)

    def test_new_github_file_does_not_send_blob_sha(self):
        transport = ScriptedTransport(self, steps_for("github", "push", new_file=True))
        remotes.Publisher(config(), transport).publish(NAME, RAW, "push", "Publish")
        self.assertNotIn("sha", transport.calls[-1][2])

    def test_branch_creation_race_checks_existing_without_retrying_writes(self):
        for provider, race_code in (("github", 422), ("bitbucket", 400)):
            steps = steps_for(provider, "pr")
            method, path, _, _ = steps[2]
            steps[2] = (method, path, race_code, {"error": SECRET})
            transport = ScriptedTransport(self, steps)
            remotes.Publisher(config(provider), transport).publish(NAME, RAW, "pr", "Publish")
            self.assertFalse(transport.steps)
            steps = steps[:4]
            method, path, _, _ = steps[3]
            steps[3] = (method, path, 404, {})
            transport = ScriptedTransport(self, steps)
            with self.assertRaises(remotes.RemoteError) as caught:
                remotes.Publisher(config(provider), transport).publish(NAME, RAW, "pr", "Publish")
            self.assertNotIn(SECRET, str(caught.exception))
            self.assertFalse(transport.steps)

    def test_existing_branch_is_not_created_again(self):
        for provider in ("github", "bitbucket"):
            steps = steps_for(provider, "pr")
            steps = [(steps[0][0], steps[0][1], 200, branch_response(provider))] + steps[4:]
            transport = ScriptedTransport(self, steps)
            remotes.Publisher(config(provider), transport).publish(NAME, RAW, "pr", "Publish")
            self.assertFalse(transport.steps)

    def test_write_conflict_and_unknown_outcome_are_not_retried(self):
        for provider in ("github", "bitbucket"):
            for status in (409, 412, 403, 500):
                steps = steps_for(provider, "push")
                method, path, _, _ = steps[-1]
                steps[-1] = (method, path, status, {"error": SECRET, "url": "https://evil.invalid"})
                transport = ScriptedTransport(self, steps)
                with self.assertRaises(remotes.RemoteError) as caught:
                    remotes.Publisher(config(provider), transport).publish(NAME, RAW, "push", "Publish")
                self.assertEqual(caught.exception.status, 409 if status in (409, 412) else 502)
                self.assertNotIn(SECRET, str(caught.exception))
                self.assertFalse(transport.steps)

    def test_invalid_commit_identifier_is_not_exposed(self):
        transport = ScriptedTransport(self, [("GET", "/git/ref/heads/", 200, {"object": {"sha": "https://evil.invalid/" + SECRET}})])
        with self.assertRaises(remotes.RemoteError) as caught:
            remotes.Publisher(config(), transport).publish(NAME, RAW, "push", "Publish")
        self.assertNotIn(SECRET, str(caught.exception))

    def test_deterministic_safe_collision_resistant_branch(self):
        first = remotes.pipeline_branch("a b.pipeline.json", "main")
        self.assertEqual(first, remotes.pipeline_branch("a b.pipeline.json", "main"))
        self.assertNotEqual(first, remotes.pipeline_branch("a-b.pipeline.json", "main"))
        self.assertNotEqual(first, remotes.pipeline_branch("a b.pipeline.json", "other"))
        self.assertTrue(remotes.valid_branch(first))


PROXY_VARIABLES = ("HTTPS_PROXY", "https_proxy", "NO_PROXY", "no_proxy", "HTTP_PROXY", "http_proxy")


def without_proxy_environment():
    return patch.dict(os.environ, {k: v for k, v in os.environ.items() if k not in PROXY_VARIABLES}, clear=True)


class TransportTests(unittest.TestCase):
    def setUp(self):
        environment = without_proxy_environment()
        environment.start()
        self.addCleanup(environment.stop)

    def connection(self, status=200, data=b"{}"):
        response = Mock(status=status)
        response.read1.side_effect = io.BytesIO(data).read1
        conn = Mock()
        conn.getresponse.return_value = response
        return conn, response

    def test_tls_public_host_auth_and_direct_without_a_proxy(self):
        for provider in ("github", "bitbucket"):
            conn, _ = self.connection()
            cfg = config(provider, username="user@example.org")
            with patch.object(remotes.http.client, "HTTPSConnection", return_value=conn) as factory:
                status, result = remotes.Transport(cfg, SECRET).request("GET", "/safe")
            self.assertEqual((status, result), (200, {}))
            self.assertEqual(factory.call_args.args, (remotes.API_HOSTS[provider],))
            context = factory.call_args.kwargs["context"]
            self.assertGreaterEqual(context.minimum_version, ssl.TLSVersion.TLSv1_2)
            self.assertTrue(context.check_hostname)
            self.assertEqual(context.verify_mode, ssl.CERT_REQUIRED)
            self.assertEqual(factory.call_args.kwargs["timeout"], 15)
            auth = conn.request.call_args.kwargs["headers"]["Authorization"]
            self.assertEqual(auth, "Bearer " + SECRET if provider == "github" else "Basic " + base64.b64encode(("user@example.org:" + SECRET).encode()).decode())
            conn.close.assert_called_once()

    def test_redirects_blocked_without_reading_or_following_location(self):
        for code in (301, 302, 303, 307, 308):
            conn, response = self.connection(code, SECRET.encode())
            response.getheader.return_value = "https://evil.invalid/" + SECRET
            with patch.object(remotes.http.client, "HTTPSConnection", return_value=conn) as factory:
                with self.assertRaises(remotes.RemoteError) as caught:
                    remotes.Transport(config(), SECRET).request("PUT", "/safe", {"content": "data"})
            self.assertNotIn(SECRET, str(caught.exception))
            self.assertEqual(factory.call_count, 1)
            response.read1.assert_not_called()
            conn.request.assert_called_once()

    def test_provider_error_body_never_read_and_exception_redacted(self):
        conn, response = self.connection(403, SECRET.encode())
        with patch.object(remotes.http.client, "HTTPSConnection", return_value=conn):
            self.assertEqual(remotes.Transport(config(), SECRET).request("GET", "/safe"), (403, {}))
        response.read1.assert_not_called()
        conn.request.side_effect = OSError("https://evil.invalid/" + SECRET)
        with patch.object(remotes.http.client, "HTTPSConnection", return_value=conn):
            with self.assertRaises(remotes.RemoteError) as caught:
                remotes.Transport(config(), SECRET).request("GET", "/safe")
        self.assertNotIn(SECRET, str(caught.exception))

    def test_oversized_malformed_and_timed_out_responses(self):
        for data in (b"x" * (remotes.RESPONSE_LIMIT + 1), b"not JSON " + SECRET.encode(), b'{"a":1,"a":2}'):
            conn, _ = self.connection(data=data)
            with patch.object(remotes.http.client, "HTTPSConnection", return_value=conn):
                with self.assertRaises(remotes.RemoteError):
                    remotes.Transport(config(), SECRET).request("GET", "/safe")
        conn, response = self.connection()
        response.read1.side_effect = TimeoutError(SECRET)
        with patch.object(remotes.http.client, "HTTPSConnection", return_value=conn):
            with self.assertRaises(remotes.RemoteError) as caught:
                remotes.Transport(config(), SECRET).request("GET", "/safe")
        self.assertNotIn(SECRET, str(caught.exception))

    def test_absolute_or_network_path_never_opens_connection(self):
        for path in ("https://evil.invalid/path", "//evil.invalid/path", "/safe\r\nInjected: yes"):
            with patch.object(remotes.http.client, "HTTPSConnection") as factory:
                with self.assertRaises(remotes.RemoteError):
                    remotes.Transport(config(), SECRET).request("GET", path)
                factory.assert_not_called()


class ConnectProxy:
    """A CONNECT proxy that records each tunnel request and refuses it."""

    def __init__(self):
        import socket
        import threading
        self.requests = []
        self.server = socket.socket()
        self.server.bind(("127.0.0.1", 0))
        self.server.listen()
        self.port = self.server.getsockname()[1]
        self.thread = threading.Thread(target=self.serve, daemon=True)
        self.thread.start()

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

    def close(self):
        self.server.close()


class ProxyTests(unittest.TestCase):
    def setUp(self):
        environment = without_proxy_environment()
        environment.start()
        self.addCleanup(environment.stop)
        remotes._PROXY_WARNED = False

    def test_https_proxy_tunnel_carries_the_request_and_never_the_token(self):
        proxy = ConnectProxy()
        self.addCleanup(proxy.close)
        os.environ["HTTPS_PROXY"] = "http://ops:pa55word@127.0.0.1:%d" % proxy.port
        with patch.object(remotes.sys, "stderr", io.StringIO()):
            with self.assertRaises(remotes.RemoteError) as caught:
                remotes.Transport(config(), SECRET).request("GET", "/safe")
        self.assertEqual(caught.exception.status, 502)
        self.assertEqual(len(proxy.requests), 1)
        connect = proxy.requests[0]
        self.assertTrue(connect.startswith("CONNECT api.github.com:443 HTTP/1."), connect)
        self.assertIn("Proxy-Authorization: Basic " + base64.b64encode(b"ops:pa55word").decode(), connect)
        # The provider token travels inside the TLS tunnel, never to the proxy.
        self.assertNotIn(SECRET, connect)
        self.assertNotIn("Authorization: Bearer", connect)

    def test_tls_inside_the_tunnel_is_verified_against_the_provider(self):
        os.environ["https_proxy"] = "proxy.corp:3128"
        conn = Mock()
        response = Mock(status=200)
        response.read1.side_effect = io.BytesIO(b"{}").read1
        conn.getresponse.return_value = response
        with patch.object(remotes.sys, "stderr", io.StringIO()):
            with patch.object(remotes.http.client, "HTTPSConnection", return_value=conn) as factory:
                remotes.Transport(config("bitbucket"), SECRET).request("GET", "/safe")
        self.assertEqual(factory.call_args.args, ("proxy.corp", 3128))
        context = factory.call_args.kwargs["context"]
        self.assertTrue(context.check_hostname)
        self.assertEqual(context.verify_mode, ssl.CERT_REQUIRED)
        self.assertGreaterEqual(context.minimum_version, ssl.TLSVersion.TLSv1_2)
        conn.set_tunnel.assert_called_once_with("api.bitbucket.org", 443, headers=None)

    def test_no_proxy_bypasses_the_proxy(self):
        environ = {"HTTPS_PROXY": "http://proxy.corp:3128", "NO_PROXY": "localhost,.github.com"}
        self.assertIsNone(remotes.https_proxy("api.github.com", environ))
        self.assertIsNone(remotes.https_proxy("api.github.com", {**environ, "NO_PROXY": "*"}))
        with patch.object(remotes.sys, "stderr", io.StringIO()):
            self.assertEqual(remotes.https_proxy("api.bitbucket.org", environ).host, "proxy.corp")
        self.assertIsNone(remotes.https_proxy("api.github.com", {}))

    def test_malformed_proxy_is_refused_naming_the_variable(self):
        for name, value in (("HTTPS_PROXY", "http://ops:pa55word@proxy.corp:99999"),
                            ("HTTPS_PROXY", "http://proxy.corp:port"),
                            ("HTTPS_PROXY", "http://"),
                            ("HTTPS_PROXY", "http://proxy.corp:3128/path"),
                            ("HTTPS_PROXY", "socks5://proxy.corp:1080"),
                            ("https_proxy", "http://proxy.corp:"),
                            ("HTTP_PROXY", "socks5://proxy.corp:1080")):
            with self.assertRaises(remotes.RemoteError) as caught:
                remotes.https_proxy("api.github.com", {name: value})
            self.assertTrue(caught.exception.detail.startswith(name + " is not a usable proxy URL"), caught.exception.detail)
            self.assertNotIn("pa55word", caught.exception.detail)
            if len(value) > len("http://"):
                self.assertNotIn(value, caught.exception.detail)
        # Refused when the Transport is made, before a token is sent anywhere.
        os.environ["HTTPS_PROXY"] = "http://proxy.corp:0"
        with patch.object(remotes.http.client, "HTTPSConnection") as factory:
            with self.assertRaises(remotes.RemoteError):
                remotes.Transport(config(), SECRET)
        factory.assert_not_called()

    def test_warned_once_without_credentials(self):
        environ = {"HTTPS_PROXY": "http://ops:pa55word@proxy.corp:3128", "NO_PROXY": "vault.corp"}
        with patch.object(remotes.sys, "stderr", io.StringIO()) as stderr:
            remotes.https_proxy("api.github.com", environ)
            remotes.https_proxy("api.github.com", environ)
        said = stderr.getvalue()
        self.assertEqual(said.count("WARNING"), 1)
        self.assertIn("http://REDACTED@proxy.corp:3128 (HTTPS_PROXY)", said)
        self.assertIn("NO_PROXY=vault.corp", said)
        self.assertIn("verified against the provider", said)
        self.assertNotIn("pa55word", said)
        self.assertNotIn("ops:", said)


if __name__ == "__main__":
    unittest.main()