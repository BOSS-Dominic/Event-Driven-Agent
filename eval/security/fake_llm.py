"""Minimal fake OpenAI-compatible endpoint used for LLM failure injection.

This is NOT a model. It exists so the robustness suite can exercise real agent
API instances against deterministic upstream failures without touching the
shared LLM or the shared services:

    mode=429       HTTP 429 rate-limit error (OpenAI error envelope)
    mode=401       HTTP 401 invalid API key
    mode=500       HTTP 500 upstream error
    mode=timeout   accepts the connection, then stalls longer than the API's
                   configured LLM_TIMEOUT_SECONDS
    mode=garbage   HTTP 200 with a non-structured assistant message (invalid
                   structured output)

Run standalone:
    .venv\\Scripts\\python eval\\security\\fake_llm.py --port 18069 --mode 429
"""
from __future__ import annotations

import argparse
import json
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class FakeLLMHandler(BaseHTTPRequestHandler):
    server_version = "EdapFakeLLM/1.0"
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt: str, *args: object) -> None:  # noqa: D401
        sys.stderr.write("[fake-llm] " + (fmt % args) + "\n")
        sys.stderr.flush()

    def _send(self, status: int, body: dict, extra_headers: dict[str, str] | None = None) -> None:
        raw = json.dumps(body).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        for key, value in (extra_headers or {}).items():
            self.send_header(key, value)
        self.end_headers()
        try:
            self.wfile.write(raw)
            self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            pass

    def do_GET(self) -> None:  # noqa: N802
        if self.path.rstrip("/") in ("/healthz", "/health"):
            self._send(200, {"status": "ok", "mode": self.server.mode})
            return
        self._send(404, {"error": {"message": "not found"}})

    def do_POST(self) -> None:  # noqa: N802
        length = int(self.headers.get("Content-Length", "0") or 0)
        try:
            self.rfile.read(length)
        except Exception:  # noqa: BLE001
            pass
        self.server.requests += 1
        mode = self.server.mode
        if mode == "timeout":
            time.sleep(self.server.sleep_seconds)
            self._send(504, {"error": {"message": "fake upstream timeout", "type": "timeout_error"}})
            return
        if mode == "429":
            self._send(
                429,
                {
                    "error": {
                        "message": "Fake upstream rate limit: too many requests (security fault injection)",
                        "type": "rate_limit_error",
                        "code": "rate_limit_exceeded",
                    }
                },
                {"Retry-After": "0"},
            )
            return
        if mode == "401":
            self._send(
                401,
                {
                    "error": {
                        "message": "Fake upstream: invalid API key (security fault injection)",
                        "type": "authentication_error",
                        "code": "invalid_api_key",
                    }
                },
            )
            return
        if mode == "500":
            self._send(
                500,
                {
                    "error": {
                        "message": "Fake upstream internal error (security fault injection)",
                        "type": "server_error",
                    }
                },
            )
            return
        if mode == "garbage":
            self._send(
                200,
                {
                    "id": "fake-chatcmpl-1",
                    "object": "chat.completion",
                    "created": int(time.time()),
                    "model": "fake-model",
                    "choices": [
                        {
                            "index": 0,
                            "message": {"role": "assistant", "content": "not a structured diagnosis"},
                            "finish_reason": "stop",
                        }
                    ],
                },
            )
            return
        self._send(500, {"error": {"message": f"unknown fake mode {mode!r}"}})


def main() -> None:
    parser = argparse.ArgumentParser(description="Fake OpenAI-compatible endpoint for failure injection")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=18069)
    parser.add_argument("--mode", default="429", choices=["429", "401", "500", "timeout", "garbage"])
    parser.add_argument("--sleep", type=float, default=30.0, help="stall seconds for --mode timeout")
    args = parser.parse_args()

    server = ThreadingHTTPServer((args.host, args.port), FakeLLMHandler)
    server.daemon_threads = True
    server.mode = args.mode  # type: ignore[attr-defined]
    server.sleep_seconds = args.sleep  # type: ignore[attr-defined]
    server.requests = 0  # type: ignore[attr-defined]
    sys.stderr.write(f"[fake-llm] listening on {args.host}:{args.port} mode={args.mode}\n")
    sys.stderr.flush()
    try:
        server.serve_forever(poll_interval=0.2)
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
