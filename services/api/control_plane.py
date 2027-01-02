"""The control-plane API the editor talks to, backed by a directory.

    python3 services/api/control_plane.py --pipelines <dir> [--port 8000]
                                          [--connections <connections.json>]
                                          [--manifests <dir>] [--artio-etl <bin>]
                                          [--git-settings <remote.json>]

The editor's contract, exactly: GET /v1/pipelines lists every
*.pipeline.json in the directory with the SHA of its bytes; GET
/v1/pipelines/<path> returns one with its document; PUT /v1/pipelines/<path>
takes {document, expectedCommitSha} and writes the file when the SHA still
matches (409 with the current SHA when it does not, 422 with artio-etl's
findings when the document is not valid). /v1/connections comes from the
connections file the pipelines run with, minus every credential;
/v1/runs lists the manifests artio-etl wrote. The directory remains the
source of saved pipeline truth; /v1/remote configures explicit publishing
of a saved snapshot to public GitHub or Bitbucket Cloud. This unauthenticated
loopback service is for local development, not a production public API.
"""
import argparse
import hashlib
import heapq
import ipaddress
import json
import os
import re
import stat
import subprocess
import sys
import tempfile
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote, urlparse

# Before release this product was called Snook ETL and its variables were
# SNOOKETL_* or SNOOK_*. Each one without its ARTIO_ETL_* or ARTIO_* successor
# is copied across here, before anything reads the environment, with a warning.
for _name, _value in list(os.environ.items()):
    for _old, _new in (("SNOOKETL_", "ARTIO_ETL_"), ("SNOOK_", "ARTIO_")):
        if _name.startswith(_old):
            _target = _new + _name[len(_old):]
            if _target not in os.environ:
                os.environ[_target] = _value
                print(f"warning: {_name} is deprecated and will be removed; set {_target} instead", file=sys.stderr)
            break

if __package__:
    from . import remotes
else:
    import remotes

ARGS = None



# ── who may change settings ───────────────────────────────────────────────────
#
# This service binds 127.0.0.1 and has no authentication of its own, so on a
# workstation there is one caller — the person who started it — and they are
# the administrator. That is the same position artio-ingest-api takes for
# ARTIO_AUTH=none, and for the same reason: roles divide a shared deployment,
# and this is the un-shared one.
#
# It is also deployable, in one shape: something on the same host that
# authenticates and forwards. An oauth2-proxy or Pomerium sidecar can reach
# 127.0.0.1 and passes the signed-in identity's groups on in
# X-Forwarded-Groups. Where that is the arrangement, ARTIO_ETL_ADMIN_GROUP says
# which group may change the git remote, and everybody else authors pipelines.
#
# Setting the variable is what declares that arrangement exists. Unset means
# the workstation case and everybody is the administrator, because there is no
# identity to distinguish and the loopback bind is the boundary. A deployment
# that puts a proxy in front and does not set it gets the workstation rule for
# a shared service, which is why the README says to set it in the same breath
# as the proxy.
ADMIN_GROUP_ENV = "ARTIO_ETL_ADMIN_GROUP"

# Browser origins allowed to make a mutation, mirroring artio-ingest-api's
# ARTIO_API_ORIGINS. The default is the Vite dev server, because that is where
# the editor is served from and it proxies /v1 here.
#
# The check this replaces accepted *any* loopback origin, so a page served by
# any other local process — http://127.0.0.1:9999 — passed it. What has always
# stood between that and a real browser attack is elsewhere and was never
# written down: every mutation requires Content-Type: application/json, which
# is not a simple request, so a cross-origin fetch is preflighted and the
# preflight gets 501 because there is no do_OPTIONS. A form post, which needs
# no preflight, cannot set that content type and is refused by _body.
#
# Those two are the load-bearing defences and they are now tested as such
# (test_control_plane.CsrfSurface), because adding a do_OPTIONS handler for
# some unrelated convenience would remove one of them silently. This
# allowlist is the third, and the only one an attacker can see.
ORIGINS_ENV = "ARTIO_ETL_ALLOWED_ORIGINS"


def allowed_origins():
    """Exact origins permitted to mutate, or None for "any loopback origin".

    The default stays "any loopback", and that is a considered choice rather
    than the old behaviour left alone. Vite serves the editor and falls back to
    the next free port when 5173 is taken — the existing guard test allows
    :5180 and [::1]:5173 for exactly that reason — so pinning two origins by
    default would break the tool the first time somebody had another dev
    server running.

    What it buys, against this service's actual threat model, is also close to
    nothing. A page on another loopback port can only be served by a process
    already running as the operator, and such a process can talk to
    127.0.0.1:8000 directly without a browser. The browser route is closed by
    the two defences pinned in test_control_plane.CsrfSurface, neither of
    which depends on the origin.

    So this is here for the deployment that fronts the service with a proxy
    and wants one exact origin, which is a real thing to want and was not
    expressible before.
    """
    configured = os.environ.get(ORIGINS_ENV, "").strip()
    if not configured:
        return None

    return tuple(o.strip().rstrip("/") for o in configured.split(",") if o.strip())

# oauth2-proxy's header, rather than one invented here, because that is what
# the proxies people actually deploy already send.
#
# It is comma separated, which means it cannot unambiguously carry LDAP
# distinguished names: a DN contains commas, so "CN=a,OU=G" is either one
# group or two and the header does not say which. The proxies that set this
# emit group *names* from an OIDC claim, so name the group by its name here.
# A single DN does work — the whole header value is compared as well as each
# comma-separated part — but a list containing one cannot be represented, and
# nothing here pretends otherwise.
GROUPS_HEADER = "X-Forwarded-Groups"

# Who may set that header. Anybody who reaches the port can write one, so it
# counts only from a proxy on this host, or from an address named here: one or
# more networks, comma separated. In a container the proxy on the host comes
# from the container network's gateway, and that is what to name. With it set,
# nobody else is answered at all.
TRUSTED_PROXIES_ENV = "ARTIO_ETL_TRUSTED_PROXIES"


def trusted_proxies():
    """The networks of TRUSTED_PROXIES_ENV. One that is none is an error, at the start."""
    return [ipaddress.ip_network(part.strip()) for part in os.environ.get(TRUSTED_PROXIES_ENV, "").split(",") if part.strip()]


def from_proxy(address):
    """Whether a peer may speak for somebody else: this host, or a network that was named."""
    ip = ipaddress.ip_address(address.split("%")[0])
    ip = getattr(ip, "ipv4_mapped", None) or ip
    return ip.is_loopback or any(ip in net for net in trusted_proxies())


def admin_group():
    return os.environ.get(ADMIN_GROUP_ENV, "").strip()


def normalise_group(value):
    """Fold case and the spacing around separators, so an LDAP DN compares the
    way a person expects. Deliberately narrow: no DN parsing, no escaping."""
    return ",".join(part.strip() for part in value.strip().casefold().split(","))


def sha_of(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()[:40]


def pipeline_files():
    out = []
    for name in sorted(os.listdir(ARGS.pipelines)):
        if name.endswith(".pipeline.json") and not name.startswith("probe_"):
            out.append(name)
    return out


def summary(name):
    raw = open(os.path.join(ARGS.pipelines, name), "rb").read()
    doc = json.loads(raw)
    return {"path": name, "name": doc.get("pipeline", {}).get("name", name),
            "description": doc.get("pipeline", {}).get("description"), "commitSha": sha_of(raw)}, doc


def validate(document):
    """artio-etl's own verdict on the document, as the editor's 422 body."""
    with tempfile.NamedTemporaryFile("w", suffix=".pipeline.json", delete=False) as f:
        json.dump(document, f)
        path = f.name
    try:
        r = subprocess.run([ARGS.artio_etl, "validate", "--file", path], capture_output=True, text=True, timeout=120)
    finally:
        os.unlink(path)
    if r.returncode == 0:
        return None
    text = (r.stdout + r.stderr).strip()
    errors = []
    for line in text.splitlines():
        code, _, rest = line.partition(":")
        errors.append({"code": code.strip().split()[0] if code.strip() else "INVALID", "path": "", "message": line.strip()})
    return {"stage": "validate", "errors": errors or [{"code": "INVALID", "path": "", "message": text}]}


# What of a connection's url is shown: its scheme, its hosts and its database.
# Everything else can hold a credential: what stands before an @, and the
# properties after ?, # or ;. A url that does not have this form, in full, is
# not taken apart by guess; its scheme alone is shown then.
_URL = re.compile(
    r"(?P<scheme>(?:jdbc:)?[A-Za-z][A-Za-z0-9+.-]*(?::[a-z]+)*://)"
    r"(?:[^@/?#;\s]*@)?"
    r"(?P<hosts>(?:[A-Za-z0-9._-]+|\[[0-9A-Fa-f:.]+\])(?::[0-9]{1,5})?(?:,(?:[A-Za-z0-9._-]+|\[[0-9A-Fa-f:.]+\])(?::[0-9]{1,5})?)*)"
    r"(?P<path>/[A-Za-z0-9._/-]*)?"
    r"(?:[?#;].*)?", re.S)
_SCHEME = re.compile(r"(?:jdbc:)?[A-Za-z][A-Za-z0-9+.-]*(?=:)")


def shown_url(url):
    m = _URL.fullmatch(url)
    if m is None:
        scheme = _SCHEME.match(url)
        return (scheme.group(0) + ":" if scheme and "=" not in scheme.group(0) else "") + "..."
    # The path of a web address can be a secret itself, as a webhook's is.
    web = m.group("scheme").lower() in ("http://", "https://")
    return m.group("scheme") + m.group("hosts") + ("" if web else m.group("path") or "")


def connections():
    if not ARGS.connections or not os.path.exists(ARGS.connections):
        return []
    doc = json.load(open(ARGS.connections))
    out = []
    for name, c in (doc.get("connections") or doc).items():
        if not isinstance(c, dict):
            continue
        kind = c.get("kind", "jdbc")
        props = c.get("properties") or c.get("props") or {}
        out.append({"name": name, "kind": kind, "description": c.get("description"),
                    "target": shown_url(str(c["url"])) if c.get("url") else c.get("dsn_ref") or c.get("path") or "",
                    "driver": c.get("driver"), "propertyNames": sorted(k for k in props if "pass" not in k.lower() and "secret" not in k.lower()),
                    "hasCredentials": any("pass" in k.lower() or "secret" in k.lower() or "ref" in k.lower() for k in list(props) + list(c))})
    return out


#: How many runs are listed, and how large a manifest may be to be read.
RUNS_SHOWN = 200
MANIFEST_LIMIT = 8 << 20


def runs():
    if not ARGS.manifests or not os.path.isdir(ARGS.manifests):
        return []
    # The newest files are found by their dates, and only those are read.
    found = []
    for root, _, files in os.walk(ARGS.manifests):
        for f in files:
            if f.endswith(".json"):
                path = os.path.join(root, f)
                try:
                    st = os.lstat(path)
                except OSError:
                    continue
                if stat.S_ISREG(st.st_mode) and st.st_size <= MANIFEST_LIMIT:
                    found.append((st.st_mtime_ns, path))
    out = []
    for _, path in heapq.nlargest(RUNS_SHOWN, found):
        try:
            with open(path, "rb") as f:
                manifest = json.load(f)
        except (OSError, ValueError, RecursionError):
            continue
        if isinstance(manifest, dict):
            out.append(manifest)
    out.sort(key=lambda m: str(m.get("startedAt", "")), reverse=True)
    return out


class Handler(BaseHTTPRequestHandler):
    def setup(self):
        super().setup()
        self.connection.settimeout(15)

    def _send(self, code, body):
        data = b"" if code == 204 else json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, fmt, *args):
        # Never log request paths, query strings, bodies, or provider exceptions.
        sys.stderr.write("control-plane %s\n" % self.command)

    def _guard(self, mutation=False):
        def loopback(authority, origin=False):
            if not remotes.clean_text(authority, 512):
                return False
            try:
                parsed = urlparse(authority if origin else "//" + authority)
                if (parsed.username is not None or parsed.password is not None or parsed.path
                        or parsed.params or parsed.query or parsed.fragment
                        or (origin and parsed.scheme not in ("http", "https"))
                        or (parsed.port is not None and not 1 <= parsed.port <= 65535)):
                    return False
                host = parsed.hostname
                return host == "localhost" or (host is not None and ipaddress.ip_address(host).is_loopback)
            except ValueError:
                return False

        if trusted_proxies() and not from_proxy(self.client_address[0]):
            raise remotes.RemoteError(403, "Only the proxies of {} are answered.".format(TRUSTED_PROXIES_ENV))
        hosts = self.headers.get_all("Host", [])
        if len(hosts) != 1 or not loopback(hosts[0]):
            raise remotes.RemoteError(403, "A loopback Host is required.")
        if mutation:
            origins = self.headers.get_all("Origin", [])
            permitted = allowed_origins()
            if permitted is None:
                acceptable = loopback(origins[0], origin=True) if origins else True
            else:
                acceptable = (origins[0].strip().rstrip("/") in permitted
                              if origins else True)
            if (len(origins) > 1 or not acceptable
                    or self.headers.get("Sec-Fetch-Site") == "cross-site"):
                raise remotes.RemoteError(403, "Cross-site mutations are not allowed.")

    def _require_admin(self):
        """Refuse a settings change from somebody outside the admin group.

        Called only for the git remote. Saving a pipeline and publishing one
        are an author's work; deciding which repository every publish in this
        installation goes to is not.
        """
        wanted = admin_group()
        if not wanted:
            return
        if not from_proxy(self.client_address[0]):
            raise remotes.RemoteError(
                403, "{} is taken from a proxy on this host, or from one that {} names.".format(
                    GROUPS_HEADER, TRUSTED_PROXIES_ENV))
        raw = self.headers.get(GROUPS_HEADER, "")
        # The whole value as well as each part, so a single distinguished name
        # — which contains the separator — still matches. See GROUPS_HEADER.
        held = {normalise_group(part) for part in raw.split(",") if part.strip()}
        if raw.strip():
            held.add(normalise_group(raw))
        if normalise_group(wanted) not in held:
            raise remotes.RemoteError(
                403, "Changing the git remote requires membership of {!r}.".format(wanted))

    def _body(self, limit=remotes.JSON_LIMIT):
        if self.headers.get_content_type().lower() != "application/json":
            raise remotes.RemoteError(415, "An application/json body is required.")
        lengths = self.headers.get_all("Content-Length", [])
        if self.headers.get_all("Transfer-Encoding") or len(lengths) != 1 or not lengths[0].isascii() or not lengths[0].isdigit():
            raise remotes.RemoteError(400, "A valid Content-Length is required.")
        length = int(lengths[0]) if len(lengths[0]) < 12 else limit + 1
        if length > limit:
            raise remotes.RemoteError(413, "JSON body is too large.")
        try:
            raw = self.rfile.read(length)
            if len(raw) != length:
                raise ValueError("truncated body")
            return remotes.strict_json(raw)
        except (ValueError, OSError, RecursionError):
            raise remotes.RemoteError(400, "Invalid JSON body.") from None

    def _settings(self):
        return remotes.Settings(getattr(ARGS, "git_settings", os.path.expanduser("~/.artio-etl/remote.json")))

    def _remote_error(self, error):
        self.close_connection = True
        return self._send(error.status, {"detail": error.detail})

    def do_GET(self):
        try:
            self._guard()
            if urlparse(self.path).path == "/v1/remote":
                with remotes.OPERATIONS:
                    return self._send(200, remotes.public_config(self._settings().load()))
        except remotes.RemoteError as error:
            return self._remote_error(error)
        p = urlparse(self.path).path
        # A pipeline file can be unreadable between the listing and the read —
        # deleted, replaced by a symlink O_NOFOLLOW refuses, or holding bytes
        # that are not JSON. That used to escape do_GET as an unhandled
        # exception, which BaseHTTPRequestHandler answers by dropping the
        # connection: the caller sees RemoteDisconnected and a traceback goes
        # to the log, where the editor cannot show it and an operator has to
        # go looking. A directory of pipelines is not something this service
        # controls, so an unreadable one is an ordinary outcome and deserves
        # an ordinary answer.
        if p == "/v1/pipelines":
            listed = []
            for n in pipeline_files():
                try:
                    listed.append(summary(n)[0])
                except (OSError, ValueError):
                    # Named, so it is visibly there and visibly unreadable
                    # rather than quietly missing from the list.
                    listed.append({"path": n, "name": n, "description": None,
                                   "commitSha": None, "unreadable": True})
            return self._send(200, listed)
        if p.startswith("/v1/pipelines/"):
            name = unquote(p[len("/v1/pipelines/"):])
            if name not in pipeline_files():
                return self._send(404, {"detail": "no pipeline " + name})
            try:
                s, doc = summary(name)
            except OSError as error:
                return self._send(409, {"detail": "cannot read {}: {}".format(
                    name, error.strerror or "unreadable")})
            except ValueError:
                return self._send(422, {"detail": name + " is not valid JSON"})
            return self._send(200, {**s, "document": doc})
        if p == "/v1/connections":
            return self._send(200, connections())
        if p == "/v1/runs":
            return self._send(200, {"runs": runs()})
        if p in ("/health", "/v1/health"):
            return self._send(200, {"status": "ready"})
        return self._send(404, {"detail": "not found"})

    def do_PUT(self):
        try:
            self._guard(mutation=True)
            with remotes.OPERATIONS:
                if urlparse(self.path).path == "/v1/remote":
                    self._require_admin()
                    return self._send(200, remotes.public_config(self._settings().save(self._body())))
                return self._save_pipeline()
        except remotes.RemoteError as error:
            return self._remote_error(error)

    def do_DELETE(self):
        try:
            self._guard(mutation=True)
            if urlparse(self.path).path != "/v1/remote":
                return self._send(404, {"detail": "not found"})
            self._require_admin()
            with remotes.OPERATIONS:
                self._settings().delete()
            return self._send(204, None)
        except remotes.RemoteError as error:
            return self._remote_error(error)

    def do_POST(self):
        try:
            self._guard(mutation=True)
            p = urlparse(self.path).path
            prefix, suffix = "/v1/pipelines/", "/publish"
            if not p.startswith(prefix) or not p.endswith(suffix):
                return self._send(404, {"detail": "not found"})
            body = remotes.validate_publish(self._body())
            try:
                name = unquote(p[len(prefix):-len(suffix)], errors="strict")
            except UnicodeError:
                raise remotes.RemoteError(422, "Invalid pipeline filename.") from None
            with remotes.OPERATIONS:
                # All later work uses only these immutable bytes and this config.
                config = self._settings().load()
                raw = remotes.saved_snapshot(ARGS.pipelines, name)
                if config is None:
                    raise remotes.RemoteError(404, "Remote is not configured.")
                if sha_of(raw) != body["expectedCommitSha"]:
                    raise remotes.RemoteError(409, "Saved pipeline changed; reload before publishing.")
                if remotes.revision(config) != body["expectedRemoteRevision"]:
                    raise remotes.RemoteError(409, "Remote settings changed; reload before publishing.")
                try:
                    document = remotes.strict_json(raw)
                except (ValueError, RecursionError):
                    raise remotes.RemoteError(422, "Saved pipeline is not valid JSON.") from None
                problems = validate(document)
                if problems:
                    return self._send(422, problems)
                result = remotes.publish(config, name, raw, body["mode"], body["message"])
                return self._send(200, result)
        except remotes.RemoteError as error:
            return self._remote_error(error)
        except (OSError, subprocess.SubprocessError):
            return self._send(500, {"detail": "Pipeline validation could not be completed."})

    def _save_pipeline(self):
        p = urlparse(self.path).path
        if not p.startswith("/v1/pipelines/"):
            return self._send(404, {"detail": "not found"})
        name = unquote(p[len("/v1/pipelines/"):])
        if not remotes.valid_filename(name):
            return self._send(400, {"detail": "a pipeline is <name>.pipeline.json"})
        body = self._body(limit=remotes.PIPELINE_LIMIT)
        if not isinstance(body, dict):
            raise remotes.RemoteError(422, "Invalid pipeline save request.")
        document = body.get("document")
        expected = body.get("expectedCommitSha", "")
        target = os.path.join(ARGS.pipelines, name)
        try:
            current = sha_of(remotes.saved_snapshot(ARGS.pipelines, name))
        except remotes.RemoteError as error:
            if error.status != 404:
                raise
            current = ""
        if current != (expected or ""):
            return self._send(409, {"detail": "the pipeline changed since it was opened", "currentCommitSha": current})
        problems = validate(document)
        if problems:
            return self._send(422, problems)
        data = (json.dumps(document, indent=2) + "\n").encode()
        # Replace atomically so publish never reads a partially written save.
        fd, temporary = tempfile.mkstemp(prefix=".pipeline-", dir=ARGS.pipelines)
        try:
            with os.fdopen(fd, "wb") as f:
                f.write(data)
            os.replace(temporary, target)
        finally:
            if os.path.exists(temporary):
                os.unlink(temporary)
        return self._send(200, {"path": name, "commitSha": sha_of(data)})


def main():
    global ARGS
    ap = argparse.ArgumentParser()
    ap.add_argument("--pipelines", required=True)
    # Loopback unless told otherwise. The container image passes 0.0.0.0,
    # which is its own network namespace; the host side of that is the
    # published port (pyspark/setup/docker-compose.yml binds it to the host's
    # loopback). Either way only loopback Host headers are answered (_guard).
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8000)
    ap.add_argument("--connections")
    ap.add_argument("--manifests")
    ap.add_argument("--artio-etl", default=os.path.expanduser("~/.artio/bin/artio-etl"))
    ap.add_argument("--git-settings", default=os.path.expanduser("~/.artio-etl/remote.json"))
    ARGS = ap.parse_args()
    ARGS.pipelines = os.path.abspath(ARGS.pipelines)
    try:
        trusted_proxies()
    except ValueError as error:
        ap.error("{}: {}".format(TRUSTED_PROXIES_ENV, error))
    ThreadingHTTPServer((ARGS.host, ARGS.port), Handler).serve_forever()


if __name__ == "__main__":
    main()
