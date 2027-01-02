"""Real loopback HTTP contract tests with strictly offline provider doubles."""
import base64
import http.client
import io
import json
import os
import subprocess
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch
from urllib.parse import quote

if __package__:
    from . import control_plane as api, remotes
    from .test_remotes import COMMIT, COMMIT_URLS, SNAPSHOT_URLS, NAME, RAW, SECRET, ScriptedTransport, config, steps_for, ui_config
else:
    import control_plane as api
    import remotes
    from test_remotes import COMMIT, COMMIT_URLS, SNAPSHOT_URLS, NAME, RAW, SECRET, ScriptedTransport, config, steps_for, ui_config


class HttpTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.pipeline = self.root / NAME
        self.pipeline.write_bytes(RAW)
        self.settings_path = self.root / "remote.json"
        self.settings = remotes.Settings(str(self.settings_path))
        args = SimpleNamespace(pipelines=str(self.root), git_settings=str(self.settings_path),
                               artio_etl="artio-etl", connections=None, manifests=None)
        self.logs = io.StringIO()
        for patcher in (patch.object(api, "ARGS", args), patch.object(api.sys, "stderr", self.logs),
                        patch.dict(os.environ, {"ETL_GIT_TOKEN": SECRET}),
                        patch.object(remotes.http.client, "HTTPSConnection", side_effect=AssertionError("live network forbidden"))):
            patcher.start()
            self.addCleanup(patcher.stop)
        self.validator = patch.object(api, "validate", return_value=None)
        self.validate = self.validator.start()
        self.addCleanup(self.validator.stop)
        self.server = api.ThreadingHTTPServer(("127.0.0.1", 0), api.Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
        self.thread.start()
        self.addCleanup(self.stop_server)

    def stop_server(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)

    def request(self, method, path, body=None, headers=None, raw=None):
        data = raw if raw is not None else (json.dumps(body).encode() if body is not None else None)
        headers = {"Content-Type": "application/json", **(headers or {})}
        conn = http.client.HTTPConnection("127.0.0.1", self.server.server_port, timeout=5)
        try:
            conn.request(method, path, body=data, headers=headers)
            response = conn.getresponse()
            content = response.read()
            return response.status, json.loads(content) if content else None
        finally:
            conn.close()

    def configured(self, provider="github"):
        status, result = self.request("PUT", "/v1/remote", config(provider))
        self.assertEqual(status, 200)
        return result

    def publish_body(self, revision=None, **changes):
        return {"mode": "push", "message": "Publish saved pipeline", "expectedCommitSha": api.sha_of(self.pipeline.read_bytes()),
                "expectedRemoteRevision": revision or remotes.revision(config()), **changes}

    def publish_path(self, name=NAME):
        return "/v1/pipelines/" + quote(name, safe="") + "/publish"

    def test_config_contract_no_lookup_no_secret_persistence_or_logging(self):
        with patch.object(remotes, "resolve_token", side_effect=AssertionError("GET must not resolve credentials")):
            self.assertEqual(self.request("GET", "/v1/remote"), (200, {"configured": False}))
            configured = self.configured()
            self.assertEqual(configured, {"configured": True, **config(), "revision": remotes.revision(config())})
            self.assertEqual(self.request("GET", "/v1/remote"), (200, configured))
            self.assertNotIn(SECRET, self.settings_path.read_text())
            self.assertEqual(self.request("DELETE", "/v1/remote"), (204, None))
            self.assertEqual(self.request("GET", "/v1/remote"), (200, {"configured": False}))
        self.request("GET", "/v1/remote?token=" + SECRET)
        self.request("PUT", "/v1/remote", {**config(), "token": SECRET})
        self.assertNotIn(SECRET, self.logs.getvalue())

    def test_full_ui_payload_save_reload_and_publish_env_file_and_root(self):
        token_file = self.root / "token"
        token_file.write_text(SECRET + "\n")
        for provider in ("github", "bitbucket"):
            for source in ("env", "file"):
                for directory in ("pipelines", ""):
                    with self.subTest(provider=provider, source=source, directory=directory):
                        payload = ui_config(provider, directory=directory,
                                            token_env="ETL_GIT_TOKEN" if source == "env" else "",
                                            token_file=str(token_file) if source == "file" else "")
                        expected = {"provider": provider, "repo": "team/project", "branch": "main",
                                    "directory": directory,
                                    "token_env" if source == "env" else "token_file":
                                    "ETL_GIT_TOKEN" if source == "env" else str(token_file)}
                        with patch.object(remotes, "resolve_token", side_effect=AssertionError("settings must not resolve tokens")):
                            status, saved = self.request("PUT", "/v1/remote", payload)
                            self.assertEqual(status, 200, saved)
                            self.assertEqual(saved["directory"], directory)
                            self.assertEqual(self.request("GET", "/v1/remote"), (200, saved))
                            self.assertEqual(self.settings.load(), expected)
                            self.assertEqual(json.loads(self.settings_path.read_text()), expected)
                            self.assertEqual(saved["revision"], remotes.revision(expected))
                        for mode in ("push", "pr"):
                            with self.subTest(mode=mode):
                                transport = ScriptedTransport(self, steps_for(provider, mode, directory=directory))
                                # Resolve real env/file credentials; mock only provider I/O.
                                with patch.object(remotes.Transport, "request", side_effect=transport.request):
                                    status, result = self.request("POST", self.publish_path(), self.publish_body(saved["revision"], mode=mode))
                                self.assertEqual(status, 200, result)
                                self.assertFalse(transport.steps)
                                path = (directory + "/" if directory else "") + NAME
                                self.assertEqual(result["path"], path)
                                self.assertEqual(result["commit"], COMMIT_URLS[provider])
                                self.assertEqual(result["url"], SNAPSHOT_URLS[provider] + quote(path, safe="/"))
                                self.assertEqual(result["mode"], mode)
                                self.assertEqual("pull_request" in result, mode == "pr")
                                self.assertNotIn("warning", result)
                                if provider == "github":
                                    write = next(call for call in transport.calls if call[0] == "PUT")
                                    self.assertEqual(write[1], "/repos/team/project/contents/" + quote(path, safe="/"))
                                    self.assertEqual(base64.b64decode(write[2]["content"]), RAW)
                                else:
                                    write = next(call for call in transport.calls if call[1].endswith("/src"))
                                    self.assertIn(('name="/' + path + '"; filename="pipeline.json"').encode(), write[2])
                                    self.assertIn(b"\r\n\r\n" + RAW + b"\r\n--", write[2])
                        self.assertNotIn(SECRET, self.settings_path.read_text() + self.logs.getvalue())

    def test_full_ui_payload_both_nonempty_references_refused_without_changing_settings(self):
        saved = self.configured()
        status, _ = self.request("PUT", "/v1/remote", ui_config(token_file="/run/secrets/git"))
        self.assertEqual(status, 422)
        self.assertEqual(self.request("GET", "/v1/remote"), (200, saved))

    def test_corrupt_get_is_explicit_generic_error(self):
        self.settings_path.write_text("broken " + SECRET)
        status, result = self.request("GET", "/v1/remote")
        self.assertEqual(status, 500)
        self.assertEqual(set(result), {"detail"})
        self.assertNotIn(SECRET, json.dumps(result) + self.logs.getvalue())

    def test_token_file_reference_get_does_not_read_file_publish_reads_at_use_time(self):
        token_file = self.root / "token"
        cfg = config("bitbucket", username="user@example.org")
        del cfg["token_env"]
        cfg["token_file"] = str(token_file)
        status, saved = self.request("PUT", "/v1/remote", cfg)
        self.assertEqual(status, 200)
        self.assertEqual(self.request("GET", "/v1/remote"), (200, saved))
        with patch.object(remotes, "Transport") as transport:
            self.assertEqual(self.request("POST", self.publish_path(), self.publish_body(saved["revision"]))[0], 422)
            transport.assert_not_called()
        token_file.write_text(SECRET + "\n")
        transport = ScriptedTransport(self, steps_for("bitbucket", "push"))
        with patch.object(remotes, "Transport", return_value=transport) as factory:
            self.assertEqual(self.request("POST", self.publish_path(), self.publish_body(saved["revision"]))[0], 200)
        self.assertEqual(factory.call_args.args[1], SECRET)
        self.assertNotIn(SECRET, self.settings_path.read_text() + self.logs.getvalue())

    def test_provider_redirect_and_network_exception_are_generic_http_errors(self):
        self.configured()
        connection = Mock()
        connection.getresponse.return_value.status = 307
        connection.getresponse.return_value.getheader.return_value = "https://evil.invalid/" + SECRET
        with patch.object(remotes.http.client, "HTTPSConnection", return_value=connection) as factory:
            status, result = self.request("POST", self.publish_path(), self.publish_body())
        self.assertEqual(status, 502)
        self.assertNotIn(SECRET, json.dumps(result))
        self.assertEqual(factory.call_count, 1)
        connection.getresponse.return_value.read1.assert_not_called()
        connection.request.side_effect = OSError("https://evil.invalid/" + SECRET)
        with patch.object(remotes.http.client, "HTTPSConnection", return_value=connection):
            status, result = self.request("POST", self.publish_path(), self.publish_body())
        self.assertEqual(status, 502)
        self.assertNotIn(SECRET, json.dumps(result) + self.logs.getvalue())

    def test_endpoint_publish_both_modes_and_providers(self):
        for provider in ("github", "bitbucket"):
            revision = self.configured(provider)["revision"]
            for mode in ("push", "pr"):
                with self.subTest(provider=provider, mode=mode):
                    transport = ScriptedTransport(self, steps_for(provider, mode))
                    with patch.object(remotes, "Transport", return_value=transport) as factory:
                        status, result = self.request("POST", self.publish_path(), self.publish_body(revision, mode=mode))
                    self.assertEqual(status, 200, result)
                    self.assertEqual(result["commit"], COMMIT_URLS[provider])
                    self.assertEqual(result["url"], SNAPSHOT_URLS[provider] + "pipelines/customer%20data.pipeline.json")
                    self.assertEqual(result["mode"], mode)
                    self.assertFalse(transport.steps)
                    self.assertEqual(factory.call_args.args[1], SECRET)
                    self.validate.assert_called_with(json.loads(RAW))
                    self.assertNotIn(SECRET, json.dumps(result) + self.logs.getvalue())

    def test_pipeline_and_config_hash_conflicts_never_validate_or_publish(self):
        self.configured()
        for changes in ({"expectedCommitSha": "0" * 40}, {"expectedRemoteRevision": "0" * 64}):
            with patch.object(remotes, "publish") as publish:
                status, result = self.request("POST", self.publish_path(), self.publish_body(**changes))
                self.assertEqual(status, 409)
                self.assertEqual(set(result), {"detail"})
                publish.assert_not_called()
        self.validate.assert_not_called()

    def test_missing_config_missing_pipeline_and_missing_token(self):
        with patch.object(remotes, "Transport") as transport:
            self.assertEqual(self.request("POST", self.publish_path(), self.publish_body())[0], 404)
            self.configured()
            self.assertEqual(self.request("POST", self.publish_path("missing.pipeline.json"), self.publish_body())[0], 404)
            with patch.dict(os.environ, {"ETL_GIT_TOKEN": ""}):
                self.assertEqual(self.request("POST", self.publish_path(), self.publish_body())[0], 422)
            transport.assert_not_called()

    def test_invalid_saved_json_and_engine_findings_never_publish(self):
        self.configured()
        with patch.object(remotes, "publish") as publish:
            self.pipeline.write_bytes(b"{invalid " + SECRET.encode())
            status, result = self.request("POST", self.publish_path(), self.publish_body())
            self.assertEqual(status, 422)
            self.assertNotIn(SECRET, json.dumps(result))
            self.pipeline.write_bytes(RAW)
            findings = {"stage": "validate", "errors": [{"code": "INVALID", "path": "", "message": "bad pipeline"}]}
            self.validate.return_value = findings
            self.assertEqual(self.request("POST", self.publish_path(), self.publish_body()), (422, findings))
            publish.assert_not_called()

    def test_exact_snapshot_even_when_external_files_change_during_validation(self):
        self.configured()
        original = config()
        def validate_snapshot(document):
            self.assertEqual(document, json.loads(RAW))
            self.pipeline.write_bytes(b'{"pipeline":{"name":"external update"}}')
            self.settings.save(config(branch="external-update"))
            return None
        self.validate.side_effect = validate_snapshot
        with patch.object(remotes, "publish", return_value={"commit": COMMIT}) as publish:
            status, _ = self.request("POST", self.publish_path(), self.publish_body())
            self.assertEqual(status, 200)
            publish.assert_called_once_with(original, NAME, RAW, "push", "Publish saved pipeline")

    def test_publish_holds_lock_against_config_update_and_other_publish(self):
        self.configured()
        entered, release, put_started = threading.Event(), threading.Event(), threading.Event()
        def blocking_publish(*_args):
            entered.set()
            if not release.wait(4):
                raise AssertionError("test timeout")
            return {"commit": COMMIT}
        def update():
            put_started.set()
            return self.request("PUT", "/v1/remote", config(branch="new"))
        body = self.publish_body()
        with patch.object(remotes, "publish", side_effect=blocking_publish), ThreadPoolExecutor(max_workers=2) as pool:
            publishing = pool.submit(self.request, "POST", self.publish_path(), body)
            try:
                self.assertTrue(entered.wait(2))
                self.assertFalse(remotes.OPERATIONS.acquire(blocking=False))
                updating = pool.submit(update)
                self.assertTrue(put_started.wait(2))
                self.assertFalse(updating.done())
            finally:
                release.set()
            self.assertEqual(publishing.result()[0], 200)
            self.assertEqual(updating.result()[0], 200)
        self.assertEqual(self.settings.load()["branch"], "new")

    def test_symlink_escape_and_invalid_filenames_are_rejected(self):
        self.configured()
        body = self.publish_body()
        self.pipeline.unlink()
        outside = self.root / "outside.json"
        outside.write_bytes(RAW)
        self.pipeline.symlink_to(outside)
        with patch.object(remotes, "publish") as publish:
            self.assertEqual(self.request("POST", self.publish_path(), body)[0], 422)
            for name in ("../outside.pipeline.json", "sub/name.pipeline.json", "x\\y.pipeline.json", "nul\0.pipeline.json", ".pipeline.json", 'quote".pipeline.json'):
                with self.subTest(name=name):
                    self.assertEqual(self.request("POST", self.publish_path(name), body)[0], 422)
            publish.assert_not_called()

    def test_unknown_fields_empty_hashes_and_bad_values(self):
        self.configured()
        invalid = [[], {}, {**self.publish_body(), "document": {}}, {**self.publish_body(), "mode": "force"},
                   {**self.publish_body(), "message": ""}, {**self.publish_body(), "message": "a\r\nb"}]
        for field in ("expectedCommitSha", "expectedRemoteRevision"):
            invalid.extend({**self.publish_body(), field: value} for value in ("", None, [], "not-a-hash"))
        with patch.object(remotes, "publish") as publish:
            for body in invalid:
                self.assertEqual(self.request("POST", self.publish_path(), body)[0], 422)
            publish.assert_not_called()
        for changes in ({"api_base": "https://evil.invalid"}, {"provider": {}}, {"token": SECRET}):
            self.assertEqual(self.request("PUT", "/v1/remote", {**config(), **changes})[0], 422)

    def test_json_limits_duplicate_keys_content_type_and_length(self):
        for method, path in (("PUT", "/v1/remote"), ("POST", self.publish_path())):
            self.assertEqual(self.request(method, path, raw=b"x" * (remotes.JSON_LIMIT + 1))[0], 413)
            self.assertEqual(self.request(method, path, raw=b"{bad")[0], 400)
            self.assertEqual(self.request(method, path, raw=b'{"mode":"push","mode":"pr"}')[0], 400)
            self.assertEqual(self.request(method, path, {}, headers={"Content-Type": "text/plain"})[0], 415)
            self.assertEqual(self.request(method, path, {}, headers={"Content-Length": "nope"})[0], 400)
            self.assertEqual(self.request(method, path, {}, headers={"Transfer-Encoding": "chunked"})[0], 400)

    def test_host_origin_guard_all_mutations_and_vite_proxy_allowed(self):
        for method, path, body in (("PUT", "/v1/remote", config()), ("POST", self.publish_path(), self.publish_body()), ("DELETE", "/v1/remote", None)):
            for origin in ("https://evil.invalid", "null", "http://localhost.evil.invalid:5173", "http://localhost:5173/path", "http://user@localhost:5173"):
                self.assertEqual(self.request(method, path, body, headers={"Origin": origin})[0], 403)
            self.assertEqual(self.request(method, path, body, headers={"Sec-Fetch-Site": "cross-site"})[0], 403)
        for host in ("evil.invalid:8000", "localhost.evil.invalid", "127.0.0.1.evil.invalid", "user@localhost", "127.0.0.1:99999"):
            self.assertEqual(self.request("GET", "/v1/remote", headers={"Host": host})[0], 403)
        for origin in ("http://localhost:5173", "http://127.0.0.1:5180", "http://[::1]:5173"):
            self.assertEqual(self.request("PUT", "/v1/remote", config(), headers={"Origin": origin})[0], 200)

    def test_ambiguous_duplicate_headers_are_rejected(self):
        for duplicated, expected in (("Host", 403), ("Origin", 403), ("Content-Length", 400)):
            conn = http.client.HTTPConnection("127.0.0.1", self.server.server_port, timeout=5)
            try:
                conn.putrequest("PUT", "/v1/remote", skip_host=True)
                for name, value in (("Host", "localhost:8000"), ("Origin", "http://localhost:5173"),
                                    ("Content-Length", "2"), ("Content-Type", "application/json")):
                    conn.putheader(name, value)
                    if name == duplicated:
                        conn.putheader(name, value)
                conn.endheaders(b"{}")
                response = conn.getresponse()
                self.assertEqual(response.status, expected)
                response.read()
            finally:
                conn.close()

    def test_partial_pr_failure_returns_success_with_commit(self):
        for provider in ("github", "bitbucket"):
            revision = self.configured(provider)["revision"]
            transport = ScriptedTransport(self, steps_for(provider, "pr", partial=True))
            with patch.object(remotes, "Transport", return_value=transport):
                status, result = self.request("POST", self.publish_path(), self.publish_body(revision, mode="pr"))
            self.assertEqual(status, 200)
            self.assertEqual(result["commit"], COMMIT_URLS[provider])
            self.assertEqual(result["url"], SNAPSHOT_URLS[provider] + "pipelines/customer%20data.pipeline.json")
            self.assertIn("Commit published", result["warning"])
            self.assertNotIn("pull_request", result)

    def test_existing_save_sha_contract_and_publish_new_saved_bytes(self):
        document = {"pipeline": {"name": "saved edit"}}
        status, saved = self.request("PUT", "/v1/pipelines/" + quote(NAME), {"document": document, "expectedCommitSha": api.sha_of(RAW)})
        self.assertEqual(status, 200)
        self.assertEqual(saved["commitSha"], api.sha_of(self.pipeline.read_bytes()))
        self.assertEqual(self.request("PUT", "/v1/pipelines/" + quote(NAME), {"document": document, "expectedCommitSha": api.sha_of(RAW)})[0], 409)
        self.configured()
        with patch.object(remotes, "publish", return_value={"commit": COMMIT}) as publish:
            self.assertEqual(self.request("POST", self.publish_path(), self.publish_body())[0], 200)
        self.assertEqual(publish.call_args.args[2], self.pipeline.read_bytes())

    def test_real_validate_function_is_called_with_engine_command(self):
        self.validator.stop()
        self.configured()
        def engine(command, **kwargs):
            self.assertEqual(command[:3], ["artio-etl", "validate", "--file"])
            self.assertEqual(json.loads(Path(command[3]).read_bytes()), json.loads(RAW))
            self.assertEqual(kwargs["timeout"], 120)
            return subprocess.CompletedProcess(command, 1, "INVALID: test finding", "")
        with patch.object(api.subprocess, "run", side_effect=engine), patch.object(remotes, "publish") as publish:
            status, result = self.request("POST", self.publish_path(), self.publish_body())
        self.assertEqual(status, 422)
        self.assertEqual(result["stage"], "validate")
        self.assertEqual(result["errors"][0]["code"], "INVALID")
        publish.assert_not_called()

    @unittest.skipUnless(os.environ.get("ARTIO_ETL_TEST_BIN"), "optional local artio-etl validator integration")
    def test_real_engine_accepts_saved_snapshot_and_rejects_invalid_document(self):
        self.validator.stop()
        api.ARGS.artio_etl = os.environ["ARTIO_ETL_TEST_BIN"]
        document = {"version": "1.0", "pipeline": {"name": "offline_validation", "blocks": [
            {"name": "rows", "source": {"kind": "jdbc", "connection": "unused", "mode": "table", "table": "example"},
             "columns": [{"name": "id", "type": "bigint", "keep": True}]}], "targets": [
            {"block": "rows", "format": "iceberg", "catalog": "unused", "table": "example", "load": {"mode": "append"}}]}}
        self.pipeline.write_bytes((json.dumps(document, indent=3) + "\n").encode())
        self.configured()
        with patch.object(remotes, "publish", return_value={"commit": COMMIT}) as publish:
            status, result = self.request("POST", self.publish_path(), self.publish_body())
            self.assertEqual(status, 200, result)
            self.assertEqual(publish.call_args.args[2], self.pipeline.read_bytes())
            publish.reset_mock()
            self.pipeline.write_text("{}")
            status, result = self.request("POST", self.publish_path(), self.publish_body())
            self.assertEqual(status, 422)
            self.assertEqual(result["stage"], "validate")
            publish.assert_not_called()


if __name__ == "__main__":
    unittest.main()

class AdminGroup(HttpTests):
    """Changing the git remote belongs to an administrator; authoring does not.

    This service binds loopback and authenticates nobody, so on a workstation
    every caller is the one person who started it. The deployable shape is a
    proxy on the same host that signs people in and forwards their groups in
    X-Forwarded-Groups. ARTIO_ETL_ADMIN_GROUP declares that arrangement exists
    and names the group; unset is the workstation case.
    """

    GROUP = "etl-admins"

    def as_group(self, *groups):
        return {"X-Forwarded-Groups": ",".join(groups)} if groups else {}

    def test_without_the_variable_the_local_user_administers_their_own_tool(self):
        os.environ.pop("ARTIO_ETL_ADMIN_GROUP", None)

        status, _ = self.request("PUT", "/v1/remote", config())

        self.assertEqual(status, 200)

    def test_a_member_may_change_the_remote(self):
        os.environ["ARTIO_ETL_ADMIN_GROUP"] = self.GROUP
        try:
            status, _ = self.request("PUT", "/v1/remote", config(),
                                     headers=self.as_group(self.GROUP))
            self.assertEqual(status, 200)
            status, _ = self.request("DELETE", "/v1/remote", headers=self.as_group(self.GROUP))
            self.assertEqual(status, 204)
        finally:
            os.environ.pop("ARTIO_ETL_ADMIN_GROUP", None)

    def test_someone_outside_it_may_not(self):
        os.environ["ARTIO_ETL_ADMIN_GROUP"] = self.GROUP
        try:
            for method, body in (("PUT", config()), ("DELETE", None)):
                status, detail = self.request(method, "/v1/remote", body,
                                              headers=self.as_group("CN=everyone"))
                self.assertEqual(status, 403, method)
                self.assertIn("etl-admins", json.dumps(detail))
            # And no header at all is not a way past it.
            status, _ = self.request("PUT", "/v1/remote", config())
            self.assertEqual(status, 403)
        finally:
            os.environ.pop("ARTIO_ETL_ADMIN_GROUP", None)

    def test_an_author_may_still_save_and_publish(self):
        """The positive half.

        A gate that refused non-members everything would satisfy the test
        above and leave the editor useless to the people it is for. Saving a
        pipeline is the work; choosing the repository it publishes to is not.
        """
        self.configured()
        os.environ["ARTIO_ETL_ADMIN_GROUP"] = self.GROUP
        try:
            document = json.loads(self.pipeline.read_text())
            status, _ = self.request(
                "PUT", "/v1/pipelines/" + quote(NAME, safe=""),
                {"document": document, "expectedCommitSha": api.sha_of(self.pipeline.read_bytes())},
                headers=self.as_group("CN=everyone"))
            self.assertEqual(status, 200)
        finally:
            os.environ.pop("ARTIO_ETL_ADMIN_GROUP", None)

    def test_reading_the_remote_is_not_restricted(self):
        """An author publishes to it, so an author has to be able to see it."""
        self.configured()
        os.environ["ARTIO_ETL_ADMIN_GROUP"] = self.GROUP
        try:
            status, body = self.request("GET", "/v1/remote", headers=self.as_group("CN=everyone"))
            self.assertEqual(status, 200)
            self.assertTrue(body.get("configured", True))
        finally:
            os.environ.pop("ARTIO_ETL_ADMIN_GROUP", None)

    def test_a_group_matches_regardless_of_case(self):
        os.environ["ARTIO_ETL_ADMIN_GROUP"] = "ETL-Admins"
        try:
            status, _ = self.request("PUT", "/v1/remote", config(),
                                     headers=self.as_group("etl-admins"))
            self.assertEqual(status, 200)
        finally:
            os.environ.pop("ARTIO_ETL_ADMIN_GROUP", None)

    def test_a_lone_distinguished_name_still_matches(self):
        """The header is comma separated and a DN contains commas.

        Splitting on the separator alone would make a DN unmatchable — every
        member refused, with the configuration looking entirely correct. The
        whole header value is compared as well, so the single-DN case works.
        A list containing a DN remains ambiguous by construction and is
        documented as unsupported rather than guessed at.
        """
        dn = "CN=etl-admins,OU=Groups,DC=corp,DC=example"
        os.environ["ARTIO_ETL_ADMIN_GROUP"] = "CN=etl-admins, OU=Groups, DC=corp, DC=example"
        try:
            status, _ = self.request("PUT", "/v1/remote", config(),
                                     headers=self.as_group(dn))
            self.assertEqual(status, 200)
        finally:
            os.environ.pop("ARTIO_ETL_ADMIN_GROUP", None)


class WhoMaySpeakForAProxy(HttpTests):
    """X-Forwarded-Groups is a header that anybody can write. It counts from this
    host, or from a network that ARTIO_ETL_TRUSTED_PROXIES names."""

    def ask(self, peer, method="DELETE", **environ):
        original = api.Handler.setup

        def setup(handler):
            original(handler)
            handler.client_address = (peer, 40000)

        with patch.object(api.Handler, "setup", setup), patch.dict(os.environ, environ):
            return self.request(method, "/v1/remote", headers={"X-Forwarded-Groups": "etl-admins"})[0]

    def test_a_peer_from_elsewhere_cannot_name_its_own_groups(self):
        admin = {"ARTIO_ETL_ADMIN_GROUP": "etl-admins"}
        self.assertEqual(self.ask("127.0.0.1", **admin), 204)
        self.assertEqual(self.ask("::ffff:127.0.0.1", **admin), 204)
        self.assertEqual(self.ask("172.18.0.9", **admin), 403)
        self.assertEqual(self.ask("172.18.0.1", ARTIO_ETL_TRUSTED_PROXIES="172.18.0.1/32", **admin), 204)
        self.assertEqual(self.ask("172.18.0.9", ARTIO_ETL_TRUSTED_PROXIES="172.18.0.1/32", **admin), 403)

    def test_with_proxies_named_nobody_else_is_answered(self):
        named = {"ARTIO_ETL_TRUSTED_PROXIES": "10.0.0.0/8, 172.18.0.1"}
        self.assertEqual(self.ask("172.18.0.9", method="GET", **named), 403)
        self.assertEqual(self.ask("10.1.2.3", method="GET", **named), 200)
        self.assertEqual(self.ask("127.0.0.1", method="GET", **named), 200)


class WhatIsShown(HttpTests):
    PASSWORD = "S3cret-Pw"

    def test_no_credential_of_a_connection_is_shown(self):
        urls = {
            "postgres://app:{}@db.example:5432/x?sslmode=require": "postgres://db.example:5432/x",
            "postgres://app:p@{}@db.example/x": "postgres:...",
            "postgres://app:p/{}@db.example/x": "postgres:...",
            "postgres://app:p?{}@db.example/x": "postgres:...",
            "postgres://db.example/x?user=a@b&password={}": "postgres://db.example/x",
            "jdbc:sqlserver://h:1433;user=sa;password={}": "jdbc:sqlserver://h:1433",
            "jdbc:snowflake://h/?token={}": "jdbc:snowflake://h/",
            "jdbc:oracle:thin:app/{}@//h:1521/S": "jdbc:oracle:...",
            "app:{}@tcp(h:3306)/db": "app:...",
            "HOSTNAME=h;UID=a;PWD={}": "...",
            "mongodb://a:{}@h1:27017,h2:27017/db": "mongodb://h1:27017,h2:27017/db",
            "https://hooks.example/services/{}": "https://hooks.example",
            "kafka://a:{}@[::1]:9092": "kafka://[::1]:9092",
        }
        path = self.root / "connections.json"
        path.write_text(json.dumps({"connections": {
            str(i): {"kind": "jdbc", "url": url.format(self.PASSWORD)} for i, url in enumerate(urls)}}))
        api.ARGS.connections = str(path)
        status, shown = self.request("GET", "/v1/connections")
        self.assertEqual(status, 200)
        self.assertNotIn(self.PASSWORD, json.dumps(shown))
        self.assertEqual([c["target"] for c in shown], list(urls.values()))

    def test_a_reference_and_a_path_are_shown_as_they_are(self):
        path = self.root / "connections.json"
        path.write_text(json.dumps({"connections": {"a": {"dsn_ref": "env:DSN"}, "b": {"path": "/data/x"}}}))
        api.ARGS.connections = str(path)
        self.assertEqual([c["target"] for c in self.request("GET", "/v1/connections")[1]], ["env:DSN", "/data/x"])

    def test_health_names_no_path(self):
        self.assertEqual(self.request("GET", "/health"), (200, {"status": "ready"}))

    def test_only_the_newest_runs_are_read(self):
        runs = self.root / "runs"
        runs.mkdir()
        for i in range(api.RUNS_SHOWN + 30):
            f = runs / "{}.json".format(i)
            f.write_text(json.dumps({"runId": i, "startedAt": "2027-01-01T{:05d}".format(i)}))
            os.utime(f, (i, i))
        (runs / "list.json").write_text("[1]")
        (runs / "broken.json").write_text("{")
        (runs / "link.json").symlink_to(self.settings_path)
        with patch.object(api, "MANIFEST_LIMIT", 100):
            (runs / "large.json").write_text(json.dumps({"runId": "large", "x": "y" * 200}))
            api.ARGS.manifests = str(runs)
            opened = []
            real = json.load
            with patch.object(api.json, "load", side_effect=lambda f: (opened.append(1), real(f))[1]):
                status, answer = self.request("GET", "/v1/runs")
        listed = answer["runs"]
        self.assertEqual(status, 200)
        self.assertLessEqual(len(opened), api.RUNS_SHOWN)
        self.assertEqual(listed[0]["runId"], api.RUNS_SHOWN + 29)
        self.assertNotIn("large", [r["runId"] for r in listed])


class CsrfSurface(HttpTests):
    """What actually stands between a web page and the Git settings.

    The Origin check used to accept any loopback origin, so a page served by
    any other local process passed it. That is the finding, and it is fixed
    with an allowlist.

    But the allowlist was never the thing holding this up, and the two that
    were had not been written down or tested. Every mutation requires
    Content-Type: application/json, which is not a simple request — so a
    cross-origin fetch is preflighted, and the preflight gets 501 because
    there is no do_OPTIONS. A form post needs no preflight but cannot set that
    content type, and _body refuses it.

    Both are pinned here. Adding a do_OPTIONS handler for some unrelated
    convenience would remove one of them and nothing else would notice.
    """

    def test_any_loopback_origin_is_accepted_by_default_and_that_is_deliberate(self):
        """Vite falls back to the next free port, so the default cannot pin one.

        A page on another loopback port is served by a process already running
        as the operator, and that process can reach 127.0.0.1:8000 directly
        without a browser. The origin is not what is holding this up; the two
        tests below are.
        """
        status, _ = self.request("PUT", "/v1/remote", config(),
                                 headers={"Origin": "http://127.0.0.1:9999"})

        self.assertEqual(status, 200)

    def test_a_deployment_can_pin_exact_origins(self):
        os.environ["ARTIO_ETL_ALLOWED_ORIGINS"] = "https://etl.corp.example"
        try:
            self.assertEqual(self.request("PUT", "/v1/remote", config(),
                             headers={"Origin": "https://etl.corp.example"})[0], 200)
            self.assertEqual(self.request("PUT", "/v1/remote", config(),
                             headers={"Origin": "http://localhost:5173"})[0], 403)
        finally:
            os.environ.pop("ARTIO_ETL_ALLOWED_ORIGINS", None)

    def test_a_cross_origin_preflight_does_not_succeed(self):
        """The defence a browser actually runs into.

        A PUT carrying JSON is not a simple request, so the browser asks first.
        No do_OPTIONS means the question is refused and the request is never
        made. If this ever starts answering 2xx, cross-origin mutations become
        reachable and the allowlist above is all that is left.
        """
        # Read the status without parsing a body: the refusal is the server's
        # default error page, which is HTML, and that is part of the point —
        # nothing here answers a preflight.
        conn = http.client.HTTPConnection("127.0.0.1", self.server.server_port, timeout=5)
        try:
            conn.request("OPTIONS", "/v1/remote", headers={
                "Host": "127.0.0.1", "Origin": "http://127.0.0.1:9999",
                "Access-Control-Request-Method": "PUT",
                "Access-Control-Request-Headers": "content-type"})
            status = conn.getresponse().status
        finally:
            conn.close()

        self.assertNotIn(status, range(200, 300))

    def test_a_simple_content_type_cannot_mutate(self):
        """The other one: what a form post can send, this refuses.

        A form needs no preflight, so it is the shape that gets past the check
        above — and it cannot set application/json, which every mutation here
        requires.
        """
        for ctype in ("text/plain", "application/x-www-form-urlencoded",
                      "multipart/form-data"):
            status, _ = self.request(
                "POST", self.publish_path(), raw=b"{}",
                headers={"Content-Type": ctype, "Origin": "http://localhost:5173"})
            self.assertIn(status, (400, 415, 422), ctype)


class UnreadablePipelines(HttpTests):
    """A pipeline file that cannot be read is an answer, not a dropped socket.

    summary() opens and parses a file the service does not control. It could
    be deleted between the listing and the read, replaced with a symlink that
    O_NOFOLLOW refuses, or hold bytes that are not JSON. Unhandled, that
    escaped do_GET, and BaseHTTPRequestHandler answers an unhandled exception
    by closing the connection — the caller gets RemoteDisconnected and the
    reason goes to a log the editor cannot show.
    """

    def test_a_corrupt_pipeline_is_reported_not_dropped(self):
        self.pipeline.write_text("{ not json")

        status, body = self.request("GET", "/v1/pipelines/" + quote(NAME, safe=""))

        self.assertEqual(status, 422)
        self.assertIn("not valid JSON", json.dumps(body))

    def test_the_listing_survives_one_unreadable_file(self):
        """One bad file must not take the whole list with it."""
        self.pipeline.write_text("{ not json")

        status, body = self.request("GET", "/v1/pipelines")

        self.assertEqual(status, 200)
        self.assertTrue(any(item.get("unreadable") for item in body),
                        "the unreadable pipeline vanished from the listing instead "
                        "of being named")
