"""Collect OpenTelemetry/Tempo evidence for the Tier 2 tracing deliverable.

Reads the live Tempo HTTP API (:3200) and the kind Grafana (:13000, Tempo
datasource), and writes a machine-readable summary of the real e2e traces to
``eval/results/otel-evidence.json``. The raw Tempo trace payloads are kept under
``logs/otel/trace-<trace_id>*.json``.

Usage (from the repo root, after running the live pipeline):

    .venv/Scripts/python.exe scripts/otel-evidence.py
    .venv/Scripts/python.exe scripts/otel-evidence.py --trace full=e1c367...

No secrets are printed. Grafana credentials come from GRAFANA_USER /
GRAFANA_PASSWORD (defaults are the local dev values documented in docs/otel.md).
"""
from __future__ import annotations

import argparse
import base64
import json
import os
import sys
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
TEMPO_URL = os.getenv("TEMPO_URL", "http://127.0.0.1:3200").rstrip("/")
GRAFANA_URL = os.getenv("GRAFANA_URL", "http://127.0.0.1:13000").rstrip("/")
GRAFANA_USER = os.getenv("GRAFANA_USER", "admin")
GRAFANA_PASSWORD = os.getenv("GRAFANA_PASSWORD", "aiops")

# Traces produced by the 2026-12-19 verification run. `label` is for humans.
DEFAULT_TRACES: list[tuple[str, str, str]] = [
    (
        "full-pipeline-real-alert",
        "0e1c36755061a972c04144d9e744f8e0",
        (
            "gateway POST /webhook -> raw_events -> aggregator -> incidents -> "
            "Python consumer/agent/tools -> actions -> executor consume "
            "(gateway-created trace; real pending-cpu alert)"
        ),
    ),
    (
        "known-traceparent-webhook-and-approve",
        "4bf92f3577b34da6a3ce929d0e0e4736",
        (
            "HTTP webhook with an injected W3C traceparent (gateway -> raw_events -> "
            "aggregator, suppressed duplicate) plus POST /actions/{id}/approve with "
            "the same traceparent (executor approve/execute)"
        ),
    ),
    (
        "api-diagnose",
        "5b8efff798038103d269b633813fc60c",
        (
            "POST /diagnose on the agent API with an injected W3C traceparent "
            "(FastAPI server spans -> agent.diagnose -> tool spans)"
        ),
    ),
    (
        "consumer-to-executor-backlog-replay",
        "a1bab42a49f845197e69e123b3cb5e5d",
        (
            "incident produced before the aggregator restart (no upstream "
            "traceparent) -> consumer/agent/actions -> executor consume"
        ),
    ),
    (
        "grpc-toolclient-smoke",
        "c4f1a2b3d4e5f60718293a4b5c6d7e8f",
        (
            "scripts/otel-grpc-smoke.py: known traceparent -> Python ToolServiceClient "
            "gRPC client span -> Go tool-service CalculateCapacity RPC (grpc_status=0); "
            "traceparent injected into gRPC metadata"
        ),
    ),
]


def http_get(url: str, auth: bool = False, timeout: float = 20.0) -> tuple[int, str]:
    request = urllib.request.Request(url, method="GET")
    if auth:
        token = base64.b64encode(f"{GRAFANA_USER}:{GRAFANA_PASSWORD}".encode()).decode()
        request.add_header("Authorization", f"Basic {token}")
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, response.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", "replace")
    except Exception as exc:  # noqa: BLE001 - evidence collection reports, never crashes
        return 0, f"error: {type(exc).__name__}: {exc}"


def decode_id(value: str) -> str:
    """Tempo returns span ids as base64; render them as hex for readability."""
    if not value:
        return ""
    try:
        return base64.b64decode(value).hex()
    except Exception:  # noqa: BLE001
        return value


def attr_value(value: dict[str, Any]) -> Any:
    if "stringValue" in value:
        return value["stringValue"]
    if "intValue" in value:
        return int(value["intValue"])
    if "doubleValue" in value:
        return value["doubleValue"]
    if "boolValue" in value:
        return value["boolValue"]
    if "arrayValue" in value:
        return [attr_value(item) for item in value["arrayValue"].get("values", [])]
    return value


def parse_trace(payload: dict[str, Any]) -> dict[str, Any]:
    """Flatten a Tempo /api/traces/<id> response into a readable span list."""
    spans: list[dict[str, Any]] = []
    services: set[str] = set()
    for batch in payload.get("batches", []):
        resource = {
            item["key"]: attr_value(item["value"])
            for item in batch.get("resource", {}).get("attributes", [])
        }
        service = str(resource.get("service.name", "unknown"))
        services.add(service)
        for scope in batch.get("scopeSpans", []):
            for span in scope.get("spans", []):
                start = int(span.get("startTimeUnixNano", 0))
                end = int(span.get("endTimeUnixNano", 0))
                attributes = {
                    item["key"]: attr_value(item["value"])
                    for item in span.get("attributes", [])
                }
                spans.append(
                    {
                        "service": service,
                        "name": span.get("name", ""),
                        "span_id": decode_id(span.get("spanId", "")),
                        "parent_span_id": decode_id(span.get("parentSpanId", "")),
                        "kind": span.get("kind", ""),
                        "start_time_unix_nano": start,
                        "duration_ms": round((end - start) / 1e6, 2) if end >= start else None,
                        "status": span.get("status", {}),
                        "attributes": attributes,
                    }
                )
    spans.sort(key=lambda item: (item["start_time_unix_nano"], item["service"], item["name"]))
    by_id = {span["span_id"]: span for span in spans}
    linked, roots = [], []
    for span in spans:
        if span["parent_span_id"] and span["parent_span_id"] in by_id:
            parent = by_id[span["parent_span_id"]]
            linked.append(
                {
                    "child": f"{span['service']} {span['name']}",
                    "child_span_id": span["span_id"],
                    "parent": f"{parent['service']} {parent['name']}",
                    "parent_span_id": span["parent_span_id"],
                }
            )
        elif not span["parent_span_id"]:
            roots.append(f"{span['service']} {span['name']}")
    return {
        "span_count": len(spans),
        "services": sorted(services),
        "root_span_names": roots,
        "linked_edges": linked,
        "spans": spans,
    }


def trace_evidence(trace_id: str, label: str, note: str) -> dict[str, Any]:
    status, body = http_get(f"{TEMPO_URL}/api/traces/{trace_id}")
    entry: dict[str, Any] = {
        "label": label,
        "trace_id": trace_id,
        "description": note,
        "source": f"{TEMPO_URL}/api/traces/{trace_id}",
        "http_status": status,
    }
    if status != 200:
        entry["error"] = body[:500]
        return entry
    parsed = parse_trace(json.loads(body))
    entry.update(parsed)
    # Save the raw Tempo payload next to the other evidence for reproducibility.
    raw_dir = ROOT / "logs" / "otel"
    raw_dir.mkdir(parents=True, exist_ok=True)
    (raw_dir / f"tempo-trace-{trace_id}.json").write_text(body, encoding="utf-8")
    return entry


def grafana_evidence() -> dict[str, Any]:
    result: dict[str, Any] = {"url": GRAFANA_URL}
    status, body = http_get(f"{GRAFANA_URL}/api/datasources", auth=True)
    result["datasources_http_status"] = status
    datasources: list[dict[str, Any]] = []
    if status == 200:
        try:
            datasources = json.loads(body)
        except json.JSONDecodeError:
            pass
    tempo_ds = next((ds for ds in datasources if ds.get("uid") == "tempo"), None)
    if tempo_ds:
        result["tempo_datasource"] = {
            "uid": tempo_ds.get("uid"),
            "name": tempo_ds.get("name"),
            "type": tempo_ds.get("type"),
            "url": tempo_ds.get("url"),
            "readOnly": tempo_ds.get("readOnly"),
        }
        health_status, health_body = http_get(
            f"{GRAFANA_URL}/api/datasources/uid/tempo/health", auth=True
        )
        result["tempo_datasource"]["health_http_status"] = health_status
        result["tempo_datasource"]["health"] = health_body[:300]
        proxy_status, proxy_body = http_get(
            f"{GRAFANA_URL}/api/datasources/proxy/uid/tempo/api/search?limit=5", auth=True
        )
        result["tempo_datasource"]["proxy_search_http_status"] = proxy_status
        result["tempo_datasource"]["proxy_search"] = proxy_body[:500]
    else:
        result["tempo_datasource"] = None
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--trace",
        action="append",
        default=[],
        metavar="LABEL=TRACE_ID",
        help="Add/replace a trace to collect; may be repeated.",
    )
    parser.add_argument(
        "--output",
        default=str(ROOT / "eval" / "results" / "otel-evidence.json"),
    )
    args = parser.parse_args()

    traces: list[tuple[str, str, str]] = [(label, tid, note) for label, tid, note in DEFAULT_TRACES]
    if args.trace:
        traces = []
        for spec in args.trace:
            label, _, tid = spec.partition("=")
            if not tid:
                label, tid = "trace", label
            traces.append((label, tid, ""))

    evidence: dict[str, Any] = {
        "generated_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),  # noqa: UP017 - py3.10 runtime
        "tempo": {"url": TEMPO_URL},
        "grafana": grafana_evidence(),
        "traces": [],
    }

    ready_status, ready_body = http_get(f"{TEMPO_URL}/ready")
    evidence["tempo"]["ready_http_status"] = ready_status
    evidence["tempo"]["ready"] = ready_body.strip()[:120]
    version_status, version_body = http_get(f"{TEMPO_URL}/status/version")
    evidence["tempo"]["version"] = version_body.strip().splitlines()[0] if version_body else ""
    evidence["tempo"]["version_http_status"] = version_status

    for label, tid, note in traces:
        entry = trace_evidence(tid, label, note)
        evidence["traces"].append(entry)
        services = ", ".join(entry.get("services", [])) or "n/a"
        print(
            f"[{label}] trace_id={tid} http={entry.get('http_status')} "
            f"spans={entry.get('span_count', 0)} services=[{services}]"
        )
        for edge in entry.get("linked_edges", []):
            print(f"    {edge['parent']}  ->  {edge['child']}")

    out = Path(args.output)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(evidence, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"wrote {out}")
    ds = evidence["grafana"].get("tempo_datasource")
    print(
        "grafana tempo datasource: "
        + (
            f"uid={ds.get('uid')} url={ds.get('url')} health={ds.get('health')}"
            if ds
            else "NOT FOUND"
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())


