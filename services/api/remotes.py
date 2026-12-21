"""Reference-only Git settings and bounded, stdlib public-provider publishing.

No provider response text, exception text, or provider-supplied URL is exposed.
Callers hold OPERATIONS across settings access, snapshot validation and publishing.
"""
import base64
import hashlib
import http.client
import json
import os
import re
import ssl
import stat
import tempfile
import threading
import sys
import time
import urllib.request
import uuid
from urllib.parse import quote, unquote, urlencode, urlsplit

OPERATIONS = threading.RLock()
JSON_LIMIT = 64 * 1024
TOKEN_LIMIT = 16 * 1024
RESPONSE_LIMIT = 2 * 1024 * 1024
PIPELINE_LIMIT = 16 * 1024 * 1024
API_HOSTS = {"github": "api.github.com", "bitbucket": "api.bitbucket.org"}
WEB_HOSTS = {"github": "github.com", "bitbucket": "bitbucket.org"}
FIELDS = {"provider", "repo", "branch", "directory", "token_env", "token_file", "username"}


class RemoteError(Exception):
    def __init__(self, status, detail):
        super().__init__(detail)
        self.status = status
        self.detail = detail


def clean_text(value, maximum):
    return (isinstance(value, str) and len(value) <= maximum
            and not any(ord(c) < 32 or 127 <= ord(c) <= 159 or 0xD800 <= ord(c) <= 0xDFFF for c in value))


def strict_json(raw):
    def pairs(items):
        result = {}
        for key, value in items:
            if key in result:
                raise ValueError("duplicate key")
            result[key] = value
        return result

    def invalid_constant(_):
        raise ValueError("invalid constant")

    return json.loads(raw, object_pairs_hook=pairs, parse_constant=invalid_constant)


def valid_branch(value):
    return (clean_text(value, 240) and bool(value) and value != "HEAD"
            and re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_./-]*", value) is not None
            and ".." not in value and "//" not in value
            and all(part and not part.startswith(".") and not part.endswith((".", ".lock"))
                    for part in value.split("/")))


def validate_config(value):
    bad = RemoteError(422, "Invalid remote settings; use one environment or file token reference.")
    if not isinstance(value, dict) or set(value) - FIELDS:
        raise bad
    # Check supplied values before removing empty optional UI fields; null/false are not empty strings.
    if any(not isinstance(item, str) for item in value.values()):
        raise bad
    value = {key: item for key, item in value.items()
             if item != "" or key not in {"token_env", "token_file", "username"}}
    if not isinstance(value.get("provider"), str) or value["provider"] not in API_HOSTS:
        raise bad
    repo = value.get("repo")
    if (not clean_text(repo, 200) or re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", repo) is None
            or any(p.startswith((".", "-")) or p.endswith(".") for p in repo.split("/"))):
        raise bad
    if not valid_branch(value.get("branch")):
        raise bad
    directory = value.get("directory", "")
    if (not clean_text(directory, 512) or (directory and any(
            re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.-]*", part) is None
            or part.endswith(".") for part in directory.split("/")))):
        raise bad
    value["directory"] = directory  # An omitted or empty directory means repository root.
    if ("token_env" in value) == ("token_file" in value):
        raise bad
    if "token_env" in value:
        ref = value["token_env"]
        if not isinstance(ref, str) or re.fullmatch(r"[A-Z_][A-Z0-9_]{0,127}", ref) is None:
            raise bad
    if "token_file" in value:
        ref = value["token_file"]
        if (not clean_text(ref, 1024) or not ref.startswith(("/", "~/"))
                or "\\" in ref or ":" in ref or ref.endswith("/")
                or any(part in (".", "..", "") for part in ref.split("/")[1:])):
            raise bad
    if "username" in value:
        username = value["username"]
        if (not clean_text(username, 254)
                or re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.@+-]*", username) is None):
            raise bad
    return value


def revision(config):
    return hashlib.sha256(json.dumps(config, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def public_config(config):
    return {"configured": True, **config, "revision": revision(config)} if config is not None else {"configured": False}


def read_regular(path, limit, *, dir_fd=None):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=dir_fd)
    with os.fdopen(fd, "rb") as stream:
        if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
            raise ValueError("not a regular file")
        raw = stream.read(limit + 1)
        if len(raw) > limit:
            raise ValueError("file too large")
        return raw


class Settings:
    def __init__(self, path):
        self.path = os.path.abspath(os.path.expanduser(path))

    def load(self):
        try:
            raw = read_regular(self.path, JSON_LIMIT)
        except FileNotFoundError:
            return None
        except (OSError, ValueError):
            raise RemoteError(500, "Remote settings could not be read.") from None
        try:
            return validate_config(strict_json(raw))
        except (ValueError, RemoteError, TypeError, RecursionError):
            raise RemoteError(500, "Remote settings are invalid.") from None

    def save(self, value):
        config = validate_config(value)
        temporary = None
        try:
            parent = os.path.dirname(self.path)
            os.makedirs(parent, mode=0o700, exist_ok=True)
            fd, temporary = tempfile.mkstemp(prefix=".remote-", dir=parent)
            with os.fdopen(fd, "wb") as stream:
                os.fchmod(stream.fileno(), 0o600)
                stream.write((json.dumps(config, sort_keys=True) + "\n").encode())
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, self.path)
        except OSError:
            raise RemoteError(500, "Remote settings could not be saved.") from None
        finally:
            if temporary and os.path.exists(temporary):
                os.unlink(temporary)
        return config

    def delete(self):
        try:
            os.unlink(self.path)
        except FileNotFoundError:
            pass
        except OSError:
            raise RemoteError(500, "Remote settings could not be deleted.") from None


def valid_filename(name):
    return (clean_text(name, 240) and name.endswith(".pipeline.json")
            and re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_. -]*", name) is not None
            and bool(name[:-len(".pipeline.json")]))


def saved_snapshot(directory, name):
    if not valid_filename(name):
        raise RemoteError(422, "Invalid pipeline filename.")
    try:
        fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
        try:
            return read_regular(name, PIPELINE_LIMIT, dir_fd=fd)
        finally:
            os.close(fd)
    except FileNotFoundError:
        raise RemoteError(404, "Saved pipeline not found.") from None
    except (OSError, ValueError):
        raise RemoteError(422, "Saved pipeline is not a readable regular JSON file.") from None


def validate_publish(value):
    fields = {"mode", "message", "expectedCommitSha", "expectedRemoteRevision"}
    if not isinstance(value, dict) or set(value) != fields:
        raise RemoteError(422, "Invalid publish request.")
    if (value["mode"] not in ("push", "pr") or not clean_text(value["message"], 4096)
            or not value["message"].strip()):
        raise RemoteError(422, "Invalid publish mode or commit message.")
    for field, length in (("expectedCommitSha", 40), ("expectedRemoteRevision", 64)):
        if not isinstance(value[field], str) or re.fullmatch(r"[0-9a-f]{%d}" % length, value[field]) is None:
            raise RemoteError(422, "Publish requires saved pipeline and remote revision hashes.")
    return value


def resolve_token(config):
    try:
        if "token_env" in config:
            token = os.environ.get(config["token_env"], "")
        else:
            token = read_regular(os.path.expanduser(config["token_file"]), TOKEN_LIMIT).decode("utf-8")
        token = token.strip()
        if not token or not clean_text(token, TOKEN_LIMIT) or any(c.isspace() for c in token):
            raise ValueError("invalid token")
        # Provider HTTP authorization headers must be ASCII, not arbitrary Unicode.
        token.encode("ascii")
        return token
    except (OSError, ValueError, UnicodeError):
        raise RemoteError(422, "The configured token reference is unavailable or invalid.") from None


class Proxy:
    """HTTPS_PROXY for the provider APIs, read from the environment as urllib reads it.

    An https request goes through the proxy's CONNECT tunnel: TLS is end to end
    with the provider and verified against the provider's name, never the
    proxy's. The proxy chooses which address the connection reaches, so its use
    is warned once per process. Its credentials are sent to the proxy only, and
    never logged. A malformed value is refused, naming the variable.
    """

    def __init__(self, name, host, port, authorization, redacted):
        self.name = name
        self.host = host
        self.port = port
        self.authorization = authorization
        self.redacted = redacted


_PROXY_WARNED = False
_PROXY_LOCK = threading.Lock()


def https_proxy(host, environ=None):
    """The proxy for an https request to host, or None for a direct connection."""
    environ = os.environ if environ is None else environ
    name, raw = "HTTPS_PROXY", environ.get("HTTPS_PROXY", "")
    if not raw:
        name, raw = "https_proxy", environ.get("https_proxy", "")
    raw = raw.strip()
    if not raw:
        return None
    proxy = parse_proxy(name, raw)
    no_proxy = environ.get("NO_PROXY") or environ.get("no_proxy") or ""
    if no_proxy and urllib.request.proxy_bypass_environment(host, {"no": no_proxy}):
        return None
    warn_proxy(proxy, no_proxy)
    return proxy


def parse_proxy(name, raw):
    def refuse(why):
        # The value is never repeated: it may hold the proxy's password.
        return RemoteError(422, "%s is not a valid proxy URL (http://host:port): %s." % (name, why))
    if "://" not in raw:
        raw = "http://" + raw
    try:
        parts = urlsplit(raw)
        port = parts.port
    except ValueError:
        raise refuse("it does not parse, or its port is not 1-65535") from None
    if parts.scheme != "http":
        raise refuse("this client reaches a proxy over http:// CONNECT only")
    if not parts.hostname:
        raise refuse("it names no host")
    if parts.netloc.endswith(":") or (port is not None and not 1 <= port <= 65535):
        raise refuse("the port is not 1-65535")
    if parts.path not in ("", "/") or parts.query or parts.fragment:
        raise refuse("a proxy URL has no path, query or fragment")
    authorization = None
    credentials = ""
    if parts.username is not None:
        user_pass = unquote(parts.username) + ":" + unquote(parts.password or "")
        authorization = "Basic " + base64.b64encode(user_pass.encode()).decode()
        credentials = "***@"
    port = port or 80
    host = parts.hostname
    shown = "[%s]" % host if ":" in host else host
    return Proxy(name, host, port, authorization, "http://%s%s:%d" % (credentials, shown, port))


def warn_proxy(proxy, no_proxy):
    global _PROXY_WARNED
    with _PROXY_LOCK:
        if _PROXY_WARNED:
            return
        _PROXY_WARNED = True
    sys.stderr.write(
        "WARNING: provider API requests go through the proxy %s (%s); NO_PROXY=%s. The proxy chooses the "
        "address each connection reaches; TLS is still end to end and verified against the provider's "
        "name, never the proxy's.\n" % (proxy.redacted, proxy.name, no_proxy or "(unset)"))


class Transport:
    """No redirects, alternate hosts, response-body errors or retries.

    HTTPS_PROXY and NO_PROXY are honoured (see Proxy); the tunnel is to the
    provider's fixed API host, and TLS is verified against that host.
    """
    def __init__(self, config, token):
        self.host = API_HOSTS[config["provider"]]
        # Read and checked here, before the token is ever sent anywhere.
        self.proxy = https_proxy(self.host)
        if config["provider"] == "bitbucket" and config.get("username"):
            encoded = base64.b64encode((config["username"] + ":" + token).encode()).decode()
            self.authorization = "Basic " + encoded
        else:
            self.authorization = "Bearer " + token

    def request(self, method, path, body=None, content_type="application/json"):
        if not path.startswith("/") or path.startswith("//") or not clean_text(path, 8192):
            raise RemoteError(502, "Invalid provider request.")
        context = ssl.create_default_context()
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        if self.proxy is None:
            conn = http.client.HTTPSConnection(self.host, timeout=15, context=context)  # nosemgrep: python.lang.security.audit.httpsconnection-detected.httpsconnection-detected -- verified HTTPS with an explicit TLS >= 1.2 context
        else:
            # CONNECT to the proxy, then TLS inside the tunnel: http.client
            # verifies the certificate against the tunnel host, the provider.
            conn = http.client.HTTPSConnection(self.proxy.host, self.proxy.port, timeout=15, context=context)  # nosemgrep: python.lang.security.audit.httpsconnection-detected.httpsconnection-detected -- verified HTTPS to the tunnelled provider with an explicit TLS >= 1.2 context
            tunnel_headers = {"Proxy-Authorization": self.proxy.authorization} if self.proxy.authorization else None
            conn.set_tunnel(self.host, 443, headers=tunnel_headers)
        try:
            payload = json.dumps(body).encode() if isinstance(body, dict) else body
            headers = {"Authorization": self.authorization, "Accept": "application/json",
                       "User-Agent": "artio-etl-local-api", "Content-Type": content_type}
            if self.host == "api.github.com":
                headers["X-GitHub-Api-Version"] = "2022-11-28"
            conn.request(method, path, body=payload, headers=headers)
            response = conn.getresponse()
            if 300 <= response.status < 400:
                raise RemoteError(502, "Provider redirect refused; inspect remote before retrying a write.")
            if not 200 <= response.status < 300:
                # Deliberately do not read or parse a provider error body.
                return response.status, {}
            deadline = time.monotonic() + 30
            data = bytearray()
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError
                if conn.sock is not None:
                    conn.sock.settimeout(min(15, remaining))
                chunk = response.read1(min(65536, RESPONSE_LIMIT + 1 - len(data)))
                data.extend(chunk)
                if len(data) > RESPONSE_LIMIT:
                    raise ValueError("large response")
                if not chunk:
                    break
            return response.status, strict_json(data) if data else {}
        except RemoteError:
            raise
        except (OSError, ValueError, http.client.HTTPException, RecursionError):
            raise RemoteError(502, "Provider request failed; inspect remote before retrying a write.") from None
        finally:
            conn.close()


def commit_hash(value):
    if not isinstance(value, str) or re.fullmatch(r"(?:[0-9a-fA-F]{40}|[0-9a-fA-F]{64})", value) is None:
        raise RemoteError(502, "Invalid provider response; inspect remote before retrying a write.")
    return value


def web_url(provider, repo, suffix):
    url = "https://" + WEB_HOSTS[provider] + "/" + repo + "/" + suffix
    parsed = urlsplit(url)
    if (parsed.scheme != "https" or parsed.hostname != WEB_HOSTS[provider]
            or parsed.username or parsed.password or parsed.port is not None):
        raise RemoteError(502, "Invalid provider web URL.")
    return url


def pipeline_branch(name, target):
    slug = re.sub(r"[^a-z0-9]+", "-", name[:-len(".pipeline.json")].lower()).strip("-")[:40] or "pipeline"
    digest = hashlib.sha256((target + "\0" + name).encode()).hexdigest()
    return "artio-etl/" + slug + "-" + digest


class Publisher:
    def __init__(self, config, transport):
        self.config = config
        self.transport = transport
        self.provider = config["provider"]
        self.repo = config["repo"]
        self.root = ("/repos/" if self.provider == "github" else "/2.0/repositories/") + self.repo

    def request(self, method, path, body=None, allowed=(200,), content_type="application/json"):
        code, result = self.transport.request(method, self.root + path, body, content_type)
        if code not in allowed:
            if code in (409, 412):
                raise RemoteError(409, "Remote changed; inspect remote before publishing again.")
            raise RemoteError(502, "Provider operation failed; inspect remote before retrying a write.")
        return code, result

    def branch_head(self, branch, missing=False):
        prefix = "/git/ref/heads/" if self.provider == "github" else "/refs/branches/"
        code, result = self.request("GET", prefix + quote(branch, safe=""), allowed=(200, 404) if missing else (200,))
        if code == 404:
            return None
        return commit_hash(result["object"]["sha"] if self.provider == "github" else result["target"]["hash"])

    def ensure_branch(self, branch, target):
        head = self.branch_head(branch, missing=True)
        if head is not None:
            return head
        base = self.branch_head(target)
        if self.provider == "github":
            self.request("POST", "/git/refs", {"ref": "refs/heads/" + branch, "sha": base},
                         allowed=(201, 409, 422))
        else:
            self.request("POST", "/refs/branches", {"name": branch, "target": {"hash": base}},
                         allowed=(201, 400, 409))
        # A competing creator can win. Check the actual ref, never match error text.
        head = self.branch_head(branch, missing=True)
        if head is None:
            raise RemoteError(502, "Remote branch could not be prepared.")
        return head

    def write(self, branch, path, raw, message, parent):
        if self.provider == "github":
            endpoint = "/contents/" + quote(path, safe="/")
            code, previous = self.request("GET", endpoint + "?" + urlencode({"ref": branch}), allowed=(200, 404))
            body = {"message": message, "branch": branch, "content": base64.b64encode(raw).decode()}
            if code == 200:
                body["sha"] = commit_hash(previous["sha"])
            _, result = self.request("PUT", endpoint, body, allowed=(200, 201))
            return commit_hash(result["commit"]["sha"])
        boundary = "artio-etl-" + uuid.uuid4().hex
        chunks = []
        for key, value in (("branch", branch), ("parents", parent), ("message", message)):
            chunks.append(("--" + boundary + '\r\nContent-Disposition: form-data; name="' + key
                           + '"\r\n\r\n' + value + "\r\n").encode())
        # Leading slash disambiguates file paths from Bitbucket form field names.
        chunks.append(("--" + boundary + '\r\nContent-Disposition: form-data; name="/' + path
                       + '"; filename="pipeline.json"\r\nContent-Type: application/json\r\n\r\n').encode())
        chunks.extend((raw, ("\r\n--" + boundary + "--\r\n").encode()))
        _, result = self.request("POST", "/src", b"".join(chunks), allowed=(201,),
                                 content_type="multipart/form-data; boundary=" + boundary)
        return commit_hash(result["hash"])

    def pull_request(self, branch, target, message):
        if self.provider == "github":
            params = {"state": "open", "head": self.repo.split("/")[0] + ":" + branch,
                      "base": target, "per_page": 100}
            _, existing = self.request("GET", "/pulls?" + urlencode(params))
            if not isinstance(existing, list):
                raise ValueError("invalid PR list")
            if existing:
                result = existing[0]
            else:
                _, result = self.request("POST", "/pulls", {"title": message[:256], "head": branch, "base": target}, allowed=(201,))
            number = result["number"]
            suffix = "pull/"
        else:
            params = {"q": 'state="OPEN" AND source.branch.name="' + branch
                      + '" AND destination.branch.name="' + target + '"', "pagelen": 50}
            _, existing = self.request("GET", "/pullrequests?" + urlencode(params))
            if not isinstance(existing["values"], list):
                raise ValueError("invalid PR list")
            if existing["values"]:
                result = existing["values"][0]
            else:
                _, result = self.request("POST", "/pullrequests", {"title": message[:256],
                    "source": {"branch": {"name": branch}}, "destination": {"branch": {"name": target}}}, allowed=(201,))
            number = result["id"]
            suffix = "pull-requests/"
        if type(number) is not int or number <= 0:
            raise ValueError("invalid PR identifier")
        return web_url(self.provider, self.repo, suffix + str(number))

    def publish(self, name, raw, mode, message):
        target = self.config["branch"]
        branch = target if mode == "push" else pipeline_branch(name, target)
        path = "/".join(p for p in (self.config.get("directory", ""), name) if p)
        try:
            parent = self.branch_head(branch) if mode == "push" else self.ensure_branch(branch, target)
            commit = self.write(branch, path, raw, message, parent)
            commit_url = web_url(self.provider, self.repo, ("commit/" if self.provider == "github" else "commits/") + commit)
            url = web_url(self.provider, self.repo, ("blob/" if self.provider == "github" else "src/")
                          + commit + "/" + quote(path, safe="/"))
        except (KeyError, TypeError, ValueError, IndexError):
            raise RemoteError(502, "Invalid provider response; inspect remote before retrying a write.") from None
        result = {"path": path, "branch": branch, "mode": mode, "commit": commit_url, "url": url}
        if mode == "pr":
            try:
                result["pull_request"] = self.pull_request(branch, target, message)
            except (RemoteError, KeyError, TypeError, ValueError, IndexError):
                result["warning"] = "Commit published, but pull request creation or lookup could not be confirmed. Inspect the remote before retrying."
        return result


def publish(config, name, raw, mode, message):
    token = resolve_token(config)  # No token reads during settings GET/PUT/DELETE.
    return Publisher(config, Transport(config, token)).publish(name, raw, mode, message)