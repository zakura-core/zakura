"""The fork's public JSON-RPC: the node's restricted listener without its mining methods.

The restricted listener still serves `getblocktemplate`, `submitblock` and
`submitsolution` without authentication. The fork disables proof of work, so through
them anyone could mine or reorganize the chain. `nu8fork.py rpc-filter` serves this
filter on loopback, Caddy publishes it, and it passes every other call to the node.
"""

from __future__ import annotations

import json
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler

from httpd import BoundedHTTPServer

DENIED = frozenset({"getblocktemplate", "submitblock", "submitsolution"})
MAX_BODY = 4 * 1024 * 1024


def refusal(body: bytes) -> dict | None:
    """The JSON-RPC error for a request or batch that calls a denied method, or that
    this filter cannot parse, or None to pass the request on. A body the filter cannot
    parse is refused rather than passed, so the node never reads a call the filter
    did not."""
    try:
        request = json.loads(body)
    except ValueError:
        return {"code": -32700, "message": "Parse error"}
    for call in request if isinstance(request, list) else [request]:
        if isinstance(call, dict) and call.get("method") in DENIED:
            return {"code": -32601,
                    "message": f"{call['method']} is not available on this public endpoint"}
    return None


def serve(listen: str, upstream: str) -> None:
    """Serves the filter on `listen` until killed, passing allowed requests to the
    node's JSON-RPC at `upstream`."""

    class Handler(BaseHTTPRequestHandler):
        timeout = 10

        def reply(self, status: int, data: bytes) -> None:
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_POST(self) -> None:  # noqa: N802 - http.server's naming
            length = int(self.headers.get("Content-Length") or 0)
            if not 0 < length <= MAX_BODY:
                return self.reply(413, b'{"error": "request body too large or empty"}')
            body = self.rfile.read(length)
            error = refusal(body)
            if error is not None:
                return self.reply(200, json.dumps(
                    {"jsonrpc": "2.0", "id": None, "error": error}).encode())
            request = urllib.request.Request(f"http://{upstream}/", body,
                                             {"content-type": "application/json"})
            try:
                with urllib.request.urlopen(request, timeout=60) as response:
                    self.reply(response.status, response.read())
            except urllib.error.HTTPError as response:
                self.reply(response.code, response.read())
            except OSError:
                self.reply(502, b'{"error": "the node is not answering"}')

        def log_message(self, format: str, *args) -> None:  # noqa: A002
            pass

    host, port = listen.rsplit(":", 1)
    BoundedHTTPServer((host, int(port)), Handler).serve_forever()
