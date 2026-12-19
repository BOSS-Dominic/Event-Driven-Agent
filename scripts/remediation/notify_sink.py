#!/usr/bin/env python
"""Local webhook sink for the executor's optional notification webhook.

The executor (EXECUTOR_NOTIFY_WEBHOOK_URL=...) POSTs a Slack-compatible JSON
body on pending_approval / executed / failed. This stdlib-only sink verifies
the request shape (JSON object with a non-empty "text"), appends the payload as
one JSON line to --out, and answers 200 {"ok": true, "count": n}. It is a test
double for local evidence; it is not part of the production path.

Usage:
    python scripts/remediation/notify_sink.py --port 19096 \
        --out logs/remediation/notify.jsonl
"""
from __future__ import annotations

import argparse
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path


class SinkState:
    def __init__(self, out_path: Path):
        self.out_path = out_path
        self.count = 0
        self.lock = threading.Lock()
        self.events: list[str] = []
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text("", encoding="utf-8")

    def record(self, payload: dict) -> int:
        with self.lock:
            self.count += 1
            self.events.append(str(payload.get("event", "")))
            line = json.dumps(
                {
                    "received_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                    "event": payload.get("event"),
                    "action_id": payload.get("action_id"),
                    "payload": payload,
                },
                ensure_ascii=False,
            )
            with self.out_path.open("a", encoding="utf-8") as fh:
                fh.write(line + "\n")
            return self.count


def make_handler(state: SinkState):
    class Handler(BaseHTTPRequestHandler):
        server_version = "edap-notify-sink/1.0"

        def log_message(self, fmt, *args):  # keep stdout quiet; lines go to the JSONL
            return

        def _send(self, status: int, body: dict):
            data = json.dumps(body).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):  # noqa: N802
            if self.path.startswith("/healthz"):
                self._send(200, {"ok": True, "count": state.count, "events": state.events})
                return
            self._send(404, {"ok": False, "error": "not_found"})

        def do_POST(self):  # noqa: N802
            length = int(self.headers.get("Content-Length", "0") or 0)
            raw = self.rfile.read(min(length, 1 << 20))
            try:
                payload = json.loads(raw.decode("utf-8"))
            except Exception as exc:  # noqa: BLE001
                self._send(400, {"ok": False, "error": f"invalid json: {exc}"})
                return
            if not isinstance(payload, dict) or not str(payload.get("text", "")).strip():
                self._send(422, {"ok": False, "error": "payload must be a JSON object with non-empty text (Slack-compatible)"})
                return
            count = state.record(payload)
            self._send(200, {"ok": True, "count": count})

    return Handler


def main() -> int:
    parser = argparse.ArgumentParser(description="Local webhook sink for executor notifications")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=19096)
    parser.add_argument("--out", default="logs/remediation/notify.jsonl")
    args = parser.parse_args()

    state = SinkState(Path(args.out))
    server = ThreadingHTTPServer((args.host, args.port), make_handler(state))
    print(f"notify sink listening on http://{args.host}:{args.port}/webhook -> {args.out}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
