#!/usr/bin/env python3
"""Local Alertmanager webhook receiver ("paging sink") for EDAP P1 observability.

Alertmanager's `paging` receiver (deploy/helm/kube-prometheus-stack-values.yaml)
posts every Platform*/Kafka*/SLO* notification to ``http://host.docker.internal:19095/webhook``.
This process accepts it, appends one JSON line per notification to
``logs/paging/alerts.jsonl`` (gitignored) and serves a tiny read API so drills
and operators can confirm receipts:

    GET  /health   -> {"status": "ok", "received": N, "last_received_at": ..., "last": [...]}
    GET  /alerts   -> last N stored notifications (default 10, ?limit=50)
    POST /webhook  -> store the Alertmanager payload, 200 {"status": "ok", "received": N}

The sink is a *local* paging stand-in for a real on-call integration (PagerDuty,
Slack, ...); it is deliberately bound on 0.0.0.0:19095 so the kind Alertmanager
pod can reach it through host.docker.internal. Every webhook POST is stored,
including resolved notifications (the paging receiver has send_resolved: true).

Run (foreground):
    .venv\\Scripts\\python.exe scripts/alert_sink.py

Run detached on Windows (as used for the live drill):
    Start-Process -FilePath .venv\\Scripts\\python.exe -ArgumentList 'scripts\\alert_sink.py' `
      -WindowStyle Hidden -RedirectStandardOutput logs\\paging\\sink.out.log `
      -RedirectStandardError logs\\paging\\sink.err.log
"""
from __future__ import annotations

import argparse
import json
import sys
import threading
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_OUT = REPO_ROOT / "logs" / "paging" / "alerts.jsonl"

_LOCK = threading.Lock()
_STATE = {"received": 0, "last_received_at": None, "last": [], "out": None}


def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def read_tail(path: Path, limit: int) -> list[dict]:
    if not path.exists():
        return []
    limit = max(1, min(limit, 500))
    lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
    out = []
    for line in lines[-limit:]:
        try:
            out.append(json.loads(line))
        except ValueError:
            continue
    return out


def summarize(payload: dict) -> list[dict]:
    alerts = []
    for a in payload.get("alerts", []) or []:
        labels = a.get("labels", {}) or {}
        alerts.append(
            {
                "status": a.get("status"),
                "alertname": labels.get("alertname"),
                "slo_id": labels.get("slo_id"),
                "severity": labels.get("severity"),
                "slo_burn": labels.get("slo_burn"),
                "namespace": labels.get("namespace"),
                "labels": labels,
                "startsAt": a.get("startsAt"),
                "endsAt": a.get("endsAt"),
                "annotations": a.get("annotations", {}),
                "generatorURL": a.get("generatorURL"),
                "fingerprint": a.get("fingerprint"),
            }
        )
    return alerts


class Handler(BaseHTTPRequestHandler):
    server_version = "edap-alert-sink/1.0"

    def _send(self, status: int, body: dict | bytes) -> None:
        raw = body if isinstance(body, bytes) else (json.dumps(body, ensure_ascii=False) + "\n").encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self) -> None:  # noqa: N802
        path, _, query = self.path.partition("?")
        out = Path(_STATE["out"]) if _STATE["out"] else DEFAULT_OUT
        if path == "/health":
            with _LOCK:
                self._send(
                    200,
                    {
                        "status": "ok",
                        "received": _STATE["received"],
                        "last_received_at": _STATE["last_received_at"],
                        "last": _STATE["last"][-5:],
                        "out": str(out),
                        "now": utc_now(),
                    },
                )
            return
        if path == "/alerts":
            limit = 10
            for part in query.split("&"):
                if part.startswith("limit="):
                    try:
                        limit = int(part.split("=", 1)[1])
                    except ValueError:
                        pass
            records = read_tail(out, limit)
            self._send(200, {"status": "ok", "count": len(records), "alerts": records})
            return
        self._send(404, {"status": "error", "error": "not found", "paths": ["/health", "/alerts", "/webhook"]})

    def do_POST(self) -> None:  # noqa: N802
        length = int(self.headers.get("Content-Length", "0") or "0")
        raw = self.rfile.read(length) if length else b""
        text = raw.decode("utf-8", "replace")
        try:
            payload = json.loads(text) if text else {}
        except ValueError:
            payload = {"unparsed": text[:4000]}
        alerts = summarize(payload)
        record = {
            "received_at": utc_now(),
            "path": self.path,
            "remote": self.client_address[0],
            "content_length": len(raw),
            "receiver": payload.get("receiver"),
            "status": payload.get("status"),
            "groupKey": payload.get("groupKey"),
            "groupLabels": payload.get("groupLabels"),
            "commonLabels": payload.get("commonLabels"),
            "commonAnnotations": payload.get("commonAnnotations"),
            "externalURL": payload.get("externalURL"),
            "version": payload.get("version"),
            "truncatedAlerts": payload.get("truncatedAlerts"),
            "alerts": alerts,
            "raw": payload,
        }
        out = Path(_STATE["out"]) if _STATE["out"] else DEFAULT_OUT
        out.parent.mkdir(parents=True, exist_ok=True)
        with _LOCK:
            with out.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps(record, ensure_ascii=False) + "\n")
                fh.flush()
            _STATE["received"] += 1
            _STATE["last_received_at"] = record["received_at"]
            _STATE["last"].append(
                {
                    "received_at": record["received_at"],
                    "receiver": record["receiver"],
                    "status": record["status"],
                    "alerts": [
                        {"alertname": a["alertname"], "status": a["status"], "slo_id": a["slo_id"]}
                        for a in alerts
                    ],
                }
            )
            _STATE["last"] = _STATE["last"][-20:]
            count = _STATE["received"]
        names = ", ".join(f"{a['alertname']}={a['status']}" for a in alerts) or "(no alerts)"
        print(f"[sink] {record['received_at']} POST {record['path']} receiver={record['receiver']} status={record['status']} alerts=[{names}]", flush=True)
        self._send(200, {"status": "ok", "received": count, "stored": str(out)})

    def log_message(self, fmt: str, *args: object) -> None:
        # Keep the sink's stdout for receipts only; errors are still visible via
        # BaseHTTPRequestHandler's default stderr path when something breaks.
        return


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Local Alertmanager webhook receiver (paging sink).")
    parser.add_argument("--host", default="0.0.0.0", help="bind address (default 0.0.0.0 so the kind pod can reach it)")
    parser.add_argument("--port", type=int, default=19095, help="listen port (default 19095)")
    parser.add_argument("--out", default=str(DEFAULT_OUT), help="JSONL file for stored notifications")
    args = parser.parse_args(argv)
    out = Path(args.out)
    if not out.is_absolute():
        out = (REPO_ROOT / out).resolve()
    out.parent.mkdir(parents=True, exist_ok=True)
    _STATE["out"] = str(out)
    server = ThreadingHTTPServer((args.host, args.port), Handler)
    print(f"[sink] listening on http://{args.host}:{args.port}  ->  {out}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
