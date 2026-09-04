"""The control-plane API the editor talks to, backed by a directory.

    python3 services/api/control_plane.py --pipelines <dir> [--port 8000]
                                          [--connections <connections.json>]
                                          [--manifests <dir>] [--snook-etl <bin>]

The editor's contract, exactly: GET /v1/pipelines lists every
*.pipeline.json in the directory with the SHA of its bytes; GET
/v1/pipelines/<path> returns one with its document; PUT /v1/pipelines/<path>
takes {document, expectedCommitSha} and writes the file when the SHA still
matches (409 with the current SHA when it does not, 422 with snook-etl's
findings when the document is not valid). /v1/connections comes from the
connections file the pipelines run with, minus every credential;
/v1/runs lists the manifests snook-etl wrote. In production the same
contract is answered by a service that commits to git; here the directory
is the truth and a save is the file changing.
"""
import argparse
import hashlib
import json
import os
import subprocess
import sys
import tempfile
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote, urlparse

ARGS = None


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
    """snook-etl's own verdict on the document, as the editor's 422 body."""
    with tempfile.NamedTemporaryFile("w", suffix=".pipeline.json", delete=False) as f:
        json.dump(document, f)
        path = f.name
    try:
        r = subprocess.run([ARGS.snook_etl, "validate", "--file", path], capture_output=True, text=True, timeout=120)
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
                    "target": c.get("url") or c.get("dsn_ref") or c.get("path") or "",
                    "driver": c.get("driver"), "propertyNames": sorted(k for k in props if "pass" not in k.lower() and "secret" not in k.lower()),
                    "hasCredentials": any("pass" in k.lower() or "secret" in k.lower() or "ref" in k.lower() for k in list(props) + list(c))})
    return out


def runs():
    if not ARGS.manifests or not os.path.isdir(ARGS.manifests):
        return []
    out = []
    for root, _, files in os.walk(ARGS.manifests):
        for f in files:
            if f.endswith(".json"):
                try:
                    out.append(json.load(open(os.path.join(root, f))))
                except Exception:
                    pass
    out.sort(key=lambda m: m.get("startedAt", ""), reverse=True)
    return out[:200]


class Handler(BaseHTTPRequestHandler):
    def _send(self, code, body):
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, fmt, *args):
        sys.stderr.write("control-plane %s %s\n" % (self.command, self.path))

    def do_GET(self):
        p = urlparse(self.path).path
        if p == "/v1/pipelines":
            return self._send(200, [summary(n)[0] for n in pipeline_files()])
        if p.startswith("/v1/pipelines/"):
            name = unquote(p[len("/v1/pipelines/"):])
            if name not in pipeline_files():
                return self._send(404, {"detail": "no pipeline " + name})
            s, doc = summary(name)
            return self._send(200, {**s, "document": doc})
        if p == "/v1/connections":
            return self._send(200, connections())
        if p == "/v1/runs":
            return self._send(200, {"runs": runs()})
        if p in ("/health", "/v1/health"):
            return self._send(200, {"status": "ready", "pipelines": ARGS.pipelines})
        return self._send(404, {"detail": "not found"})

    def do_PUT(self):
        p = urlparse(self.path).path
        if not p.startswith("/v1/pipelines/"):
            return self._send(404, {"detail": "not found"})
        name = unquote(p[len("/v1/pipelines/"):])
        if "/" in name or not name.endswith(".pipeline.json"):
            return self._send(400, {"detail": "a pipeline is <name>.pipeline.json"})
        length = int(self.headers.get("Content-Length", "0"))
        body = json.loads(self.rfile.read(length) or b"{}")
        document = body.get("document")
        expected = body.get("expectedCommitSha", "")
        target = os.path.join(ARGS.pipelines, name)
        current = sha_of(open(target, "rb").read()) if os.path.exists(target) else ""
        if current != (expected or ""):
            return self._send(409, {"detail": "the pipeline changed since it was opened", "currentCommitSha": current})
        problems = validate(document)
        if problems:
            return self._send(422, problems)
        data = (json.dumps(document, indent=2) + "\n").encode()
        with open(target, "wb") as f:
            f.write(data)
        sys.stderr.write("control-plane: saved %s (%s)\n" % (name, sha_of(data)))
        return self._send(200, {"path": name, "commitSha": sha_of(data)})


def main():
    global ARGS
    ap = argparse.ArgumentParser()
    ap.add_argument("--pipelines", required=True)
    ap.add_argument("--port", type=int, default=8000)
    ap.add_argument("--connections")
    ap.add_argument("--manifests")
    ap.add_argument("--snook-etl", default=os.path.expanduser("~/.snook/bin/snook-etl"))
    ARGS = ap.parse_args()
    ARGS.pipelines = os.path.abspath(ARGS.pipelines)
    ThreadingHTTPServer(("127.0.0.1", ARGS.port), Handler).serve_forever()


if __name__ == "__main__":
    main()
