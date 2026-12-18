#!/usr/bin/env python3
"""Temporary Alertmanager webhook receiver for Day 0/1 verification.

Run from the repository root:
    python scripts/webhook_sink.py

It binds 0.0.0.0:18000 so containers (including kind pods) can reach it
through host.docker.internal on Docker Desktop. This is a verification aid,
not the final Go gateway.
"""
from __future__ import annotations

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HOST = "0.0.0.0"
PORT = 18000


class Handler(BaseHTTPRequestHandler):
    def _send(self, status: int, body: bytes) -> None:
        self.send_response(status)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:  # noqa: N802
        if self.path == "/health":
            self._send(200, b"ok")
        else:
            self._send(404, b"not found")

    def do_POST(self) -> None:  # noqa: N802
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length)
        text = raw.decode("utf-8", "replace")
        try:
            payload = json.loads(text) if text else {}
        except json.JSONDecodeError:
            payload = {"raw": text}
        print(json.dumps(payload, ensure_ascii=False), flush=True)
        self._send(200, b"ok")

    def log_message(self, fmt: str, *args: object) -> None:
        print("webhook_sink:", fmt % args, flush=True)


def main() -> None:
    server = ThreadingHTTPServer((HOST, PORT), Handler)
    print(f"webhook sink listening on http://{HOST}:{PORT}/webhook", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
