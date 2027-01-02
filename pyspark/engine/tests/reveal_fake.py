"""An in-process stand-in for the two vaults' reveal routes.

It answers the wire shapes in artio-ingest ADR 0004 and records every request,
so a test can check what the engine sent: the purpose, the column, the class,
the query id, the identity token, and the batch it chose. It holds a token-to-
card table for Custody and opens Keyring's values by stripping an `enc:`
prefix, which is enough to prove positions and subjects survive the trip.
"""

from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Dict, List, Optional


class FakeVault:
    def __init__(self, cards: Optional[Dict[str, str]] = None) -> None:
        self.cards = dict(cards or {})
        self.requests: List[dict] = []
        #: Statuses to answer with before answering normally, one per request.
        self.script: List[int] = []
        #: Answer this status, with this reason, to every request.
        self.refuse: Optional[tuple] = None
        self.redirect_to: Optional[str] = None
        #: Answer one value fewer than asked, to prove a short answer fails.
        self.short = False
        self.lock = threading.Lock()
        vault = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):  # quiet
                pass

            def do_POST(self):  # noqa: N802
                length = int(self.headers.get("Content-Length", "0"))
                body = json.loads(self.rfile.read(length) or b"{}")
                with vault.lock:
                    vault.requests.append({
                        "path": self.path,
                        "authorization": self.headers.get("Authorization"),
                        "number": self.headers.get("X-Reveal-Batch"),
                        "body": body,
                    })
                    scripted = vault.script.pop(0) if vault.script else None
                if vault.redirect_to:
                    self.send_response(307)
                    self.send_header("Location", vault.redirect_to)
                    self.end_headers()
                    return
                if scripted is not None:
                    return self._error(scripted, "busy")
                if vault.refuse:
                    return self._error(*vault.refuse)
                if self.path == "/v1/reveal/detokenize":
                    missing = [t for t in body["tokens"] if t not in vault.cards]
                    if missing:
                        return self._error(422, "missing")
                    answer = [vault.cards[t] for t in body["tokens"]]
                    return self._json(200, {"values": answer[:-1] if vault.short else answer})
                if self.path == "/v1/reveal/decrypt":
                    values = []
                    for subject, value in zip(body["subjects"], body["values"]):
                        values.append("{}|{}".format(value[len("enc:"):], subject))
                    return self._json(200, {"values": values})
                return self._error(404, "route")

            def _error(self, status, reason):
                self._json(status, {"error": "refused", "reason": reason})

            def _json(self, status, document):
                raw = json.dumps(document).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                if status == 429:
                    self.send_header("Retry-After", "0")
                self.end_headers()
                self.wfile.write(raw)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.uri = "http://127.0.0.1:{}".format(self.server.server_address[1])
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()

    def bodies(self, path: str) -> List[dict]:
        return [request["body"] for request in self.requests if request["path"] == path]
