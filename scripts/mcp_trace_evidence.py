"""Collect live Tempo evidence for W3C trace propagation through MCP -> gRPC.

The script runs a real trace against an MCP server started with tracing
(``OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4317``,
``OTEL_SERVICE_NAME=edap-mcp-auth`` for the :18069 instance; see
``scripts/mcp_start_auth_instance.ps1``):

    mcp.test.parent                         (this script, OTLP -> Tempo)
    ├─ mcp.tool.calculate_capacity          (MCP server, parent from per-call _meta traceparent)
    │   └─ grpc.toolservice.CalculateCapacity   (Python gRPC client; traceparent in gRPC metadata)
    ├─ mcp.tool.calculate_capacity          (MCP server, parent from HTTP traceparent header)
    │   └─ grpc.toolservice.CalculateCapacity
    ├─ mcp.resource.read                    (MCP server, parent from HTTP traceparent header)
    ├─ mcp.prompt.triage_incident           (MCP server, parent from HTTP traceparent header)
    └─ agent.trace.test                     (agent-side parent span)
        └─ mcp.tool.calculate_capacity      (via langchain-mcp-adapters header interceptor)
            └─ grpc.toolservice.CalculateCapacity

Then it queries Tempo ``/api/traces/<trace_id>`` and records the real span
tree, parent links and attributes in ``eval/results/mcp-trace-*.json`` (raw
Tempo payload under ``logs/mcp/``).

Honest limit: the Go tool-service is not instrumented, so the trace ends at the
Python gRPC *client* span. The traceparent is injected into the gRPC metadata
(unit-tested in ``python/tests/test_mcp_trace.py``), but there is no Go server
span and no downstream span.

Usage::

    .venv/Scripts/python.exe scripts/mcp_trace_evidence.py --url http://127.0.0.1:18069/mcp
    .venv/Scripts/python.exe scripts/mcp_trace_evidence.py --token-file logs/mcp/mcp-18069.token
"""
from __future__ import annotations

import argparse
import asyncio
import base64
import json
import os
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "python" / "src"))

os.environ.setdefault("NO_PROXY", "127.0.0.1,localhost")
os.environ.setdefault("no_proxy", "127.0.0.1,localhost")

from edap.env import load_env  # noqa: E402

RUNBOOK_URI = "edap://runbooks/kubernetes/pod-pending.md"
CAPACITY_ARGS = {
    "target_qps": 50,
    "tokens_per_request": 1000,
    "per_replica_tokens_per_second": 4000,
    "headroom_percent": 20,
}


def _utc_stamp() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def _resolve_token(args: argparse.Namespace) -> str | None:
    """Explicit --token-file wins; otherwise MCP_AUTH_TOKEN from the env/.env."""
    if args.token_file:
        token = Path(args.token_file).read_text(encoding="utf-8").strip()
        return token or None
    return os.getenv("MCP_AUTH_TOKEN", "").strip() or None


def _http_get(url: str, timeout: float = 15.0) -> tuple[int, str]:
    request = urllib.request.Request(url, method="GET")
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(request, timeout=timeout) as response:
            return response.status, response.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", "replace")
    except Exception as exc:  # noqa: BLE001 - evidence collection reports, never crashes
        return 0, f"error: {type(exc).__name__}: {exc}"


def _decode_id(value: str) -> str:
    if not value:
        return ""
    try:
        return base64.b64decode(value).hex()
    except Exception:  # noqa: BLE001 - Tempo already hex in some versions
        return value


def _attr_value(value: dict[str, Any]) -> Any:
    if "stringValue" in value:
        return value["stringValue"]
    if "intValue" in value:
        return int(value["intValue"])
    if "doubleValue" in value:
        return value["doubleValue"]
    if "boolValue" in value:
        return value["boolValue"]
    if "arrayValue" in value:
        return [_attr_value(item) for item in value["arrayValue"].get("values", [])]
    return value


def parse_trace(payload: dict[str, Any]) -> dict[str, Any]:
    """Flatten a Tempo /api/traces/<id> response into a sorted span list."""
    spans: list[dict[str, Any]] = []
    services: set[str] = set()
    for batch in payload.get("batches", []):
        resource = {
            item["key"]: _attr_value(item["value"])
            for item in batch.get("resource", {}).get("attributes", [])
        }
        service = str(resource.get("service.name", "unknown"))
        services.add(service)
        for scope in batch.get("scopeSpans", []):
            for span in scope.get("spans", []):
                start = int(span.get("startTimeUnixNano", 0))
                end = int(span.get("endTimeUnixNano", 0))
                attributes = {
                    item["key"]: _attr_value(item["value"])
                    for item in span.get("attributes", [])
                }
                spans.append(
                    {
                        "service": service,
                        "name": span.get("name", ""),
                        "span_id": _decode_id(span.get("spanId", "")),
                        "parent_span_id": _decode_id(span.get("parentSpanId", "")),
                        "kind": span.get("kind", ""),
                        "start_time_unix_nano": start,
                        "duration_ms": round((end - start) / 1e6, 2) if end >= start else None,
                        "attributes": attributes,
                    }
                )
    spans.sort(key=lambda item: (item["start_time_unix_nano"], item["service"], item["name"]))
    by_id = {span["span_id"]: span for span in spans}
    edges: list[dict[str, str]] = []
    for span in spans:
        if span["parent_span_id"] and span["parent_span_id"] in by_id:
            parent = by_id[span["parent_span_id"]]
            edges.append(
                {
                    "child": f"{span['service']} {span['name']}",
                    "child_span_id": span["span_id"],
                    "parent": f"{parent['service']} {parent['name']}",
                    "parent_span_id": span["parent_span_id"],
                }
            )
    return {"span_count": len(spans), "services": sorted(services), "edges": edges, "spans": spans}


async def _run(args: argparse.Namespace) -> tuple[dict[str, Any], bool]:
    from edap import telemetry

    load_env()
    url = args.url or os.getenv("MCP_URL") or "http://127.0.0.1:18069/mcp"
    token = _resolve_token(args)
    tempo_url = args.tempo_url.rstrip("/")
    mcp_service = args.mcp_service
    client_service = args.client_service

    if token:
        os.environ["MCP_AUTH_TOKEN"] = token
    else:
        os.environ.pop("MCP_AUTH_TOKEN", None)

    if not telemetry.setup_telemetry(client_service):
        raise SystemExit(
            "tracing did not initialise; set OTEL_EXPORTER_OTLP_ENDPOINT (default "
            "http://127.0.0.1:4317) and make sure Tempo is reachable"
        )

    import httpx
    from mcp import ClientSession
    from mcp.client.streamable_http import streamable_http_client

    auth_headers = {"Authorization": f"Bearer {token}"} if token else {}
    calls: dict[str, Any] = {}
    traceparent_used: dict[str, str] = {}

    with telemetry.start_span(
        "mcp.test.parent",
        kind="internal",
        attributes={"edap.test.role": "parent", "mcp.url": url},
    ) as parent_span:
        parent_traceparent = telemetry.inject_http_headers()["traceparent"]
        traceparent_used["parent"] = parent_traceparent
        trace_id = parent_traceparent.split("-")[1]
        parent_span_id = format(parent_span.context.span_id, "016x")

        # 1) Per-call MCP _meta traceparent (official client, no header).
        async with httpx.AsyncClient(
            headers=auth_headers,
            timeout=httpx.Timeout(30.0, connect=10.0),
            trust_env=False,
        ) as http_client:
            async with streamable_http_client(url, http_client=http_client) as (
                read_stream,
                write_stream,
                _get_session_id,
            ):
                async with ClientSession(read_stream, write_stream) as session:
                    await session.initialize()
                    meta_result = await session.call_tool(
                        "calculate_capacity",
                        CAPACITY_ARGS,
                        meta={"traceparent": parent_traceparent},
                    )
                    meta_structured = meta_result.structuredContent or {}
                    calls["meta_traceparent"] = {
                        "is_error": bool(meta_result.isError),
                        "recommended_replicas": meta_structured.get("recommended_replicas"),
                        "traceparent_sent": parent_traceparent,
                    }

        # 2) HTTP traceparent header: tool call, resource read and prompt get.
        header_headers = {**auth_headers, "traceparent": parent_traceparent}
        async with httpx.AsyncClient(
            headers=header_headers,
            timeout=httpx.Timeout(30.0, connect=10.0),
            trust_env=False,
        ) as http_client:
            async with streamable_http_client(url, http_client=http_client) as (
                read_stream,
                write_stream,
                _get_session_id,
            ):
                async with ClientSession(read_stream, write_stream) as session:
                    await session.initialize()
                    header_result = await session.call_tool("calculate_capacity", CAPACITY_ARGS)
                    header_structured = header_result.structuredContent or {}
                    calls["header_traceparent"] = {
                        "is_error": bool(header_result.isError),
                        "recommended_replicas": header_structured.get("recommended_replicas"),
                        "traceparent_sent": parent_traceparent,
                    }
                    resource = await session.read_resource(RUNBOOK_URI)
                    resource_text = "".join(
                        getattr(content, "text", "") or "" for content in resource.contents
                    )
                    calls["resource_read"] = {
                        "uri": RUNBOOK_URI,
                        "chars": len(resource_text),
                        "has_heading": "Pod Pending" in resource_text,
                    }
                    prompt = await session.get_prompt(
                        "triage_incident",
                        {"alertname": "KubePodPending", "namespace": "faults"},
                    )
                    prompt_text = "\n".join(
                        getattr(getattr(message, "content", None), "text", "") or ""
                        for message in prompt.messages
                    )
                    calls["prompt_get"] = {
                        "name": "triage_incident",
                        "chars": len(prompt_text),
                        "has_alertname": "KubePodPending" in prompt_text,
                    }

        # 3) Agent path: load_mcp_tools -> interceptor forwards the active
        #    traceparent as an HTTP header; the tool call is a child of the
        #    agent span below.
        with telemetry.start_span(
            "agent.trace.test",
            kind="internal",
            attributes={"edap.test.role": "agent-tool-call", "mcp.url": url},
        ) as agent_span:
            agent_traceparent = telemetry.inject_http_headers()["traceparent"]
            traceparent_used["agent"] = agent_traceparent
            agent_span_id = format(agent_span.context.span_id, "016x")
            from edap.agent import load_mcp_tools

            try:
                tools = {tool.name: tool for tool in await load_mcp_tools(url)}
                agent_result = await tools["calculate_capacity"].ainvoke(CAPACITY_ARGS)
                agent_text = str(agent_result)
                calls["agent_adapter"] = {
                    "ok": "15" in agent_text and "recommended_replicas" in agent_text,
                    "tool_count": len(tools),
                    "traceparent_sent": agent_traceparent,
                }
            except Exception as exc:  # noqa: BLE001 - reported as evidence
                calls["agent_adapter"] = {
                    "ok": False,
                    "error": f"{type(exc).__name__}: {exc}"[:400],
                }

    # Flush spans to Tempo before querying.
    telemetry.shutdown_telemetry(timeout_millis=10000)

    # Query Tempo with retries. Ingestion is asynchronous and the MCP server
    # exports the last tool call ~1-2s after the client's own spans arrive, so
    # wait until the full expected shape is visible rather than just the first
    # batch (an early query returns a partial trace).
    tempo_status = 0
    tempo_body = ""
    payload: dict[str, Any] | None = None
    deadline = time.time() + args.tempo_wait

    def _ingested(candidate: dict[str, Any] | None) -> bool:
        if not candidate or not candidate.get("batches"):
            return False
        names = [span["name"] for span in parse_trace(candidate)["spans"]]
        return (
            names.count("mcp.tool.calculate_capacity") >= 3
            and "agent.trace.test" in names
            and "mcp.test.parent" in names
        )

    while time.time() < deadline:
        status, body = _http_get(f"{tempo_url}/api/traces/{trace_id}")
        candidate: dict[str, Any] | None = None
        if status == 200 and body:
            try:
                candidate = json.loads(body)
            except json.JSONDecodeError:
                candidate = None
        if candidate is not None:
            tempo_status, tempo_body, payload = status, body, candidate
            if _ingested(candidate):
                break
        await asyncio.sleep(1.0)

    evidence: dict[str, Any] = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "label": args.label or "mcp-trace",
        "url": url,
        "auth_token_present": token is not None,
        "auth_env": "MCP_AUTH_TOKEN",
        "tempo_url": tempo_url,
        "trace_id": trace_id,
        "parent_span_id": parent_span_id,
        "traceparents": traceparent_used,
        "calls": calls,
        "tempo_http_status": tempo_status,
        "gaps": [
            "Go tool-service is not instrumented: no Go server span or downstream span exists; "
            "the trace ends at the Python gRPC client span (grpc.toolservice.<RPC>). The "
            "traceparent is still injected into gRPC metadata (proven by "
            "python/tests/test_mcp_trace.py and the metadata assertions there).",
            "Our MCP server spans cover tools/call, resources/read and prompts/get. "
            "initialize/tools/list/resources/list/prompts/list are not parented by our "
            "middleware; FastMCP's own native spans (tools/call <name>, resources/read, "
            "prompts/get, tools/list) appear as children in the same trace where a "
            "traceparent was supplied, and tools/list (adapter tool discovery) starts a "
            "separate root trace because discovery carries no per-call traceparent.",
        ],
    }

    if payload is None:
        evidence["ok"] = False
        evidence["error"] = f"trace {trace_id} not found in Tempo within {args.tempo_wait}s (last HTTP {tempo_status})"
        return evidence, False

    raw_dir = ROOT / "logs" / "mcp"
    raw_dir.mkdir(parents=True, exist_ok=True)
    (raw_dir / f"tempo-trace-{trace_id}.json").write_text(tempo_body, encoding="utf-8")

    parsed = parse_trace(payload)
    evidence["tempo"] = {
        "span_count": parsed["span_count"],
        "services": parsed["services"],
        "span_names": sorted({span["name"] for span in parsed["spans"]}),
        "edges": parsed["edges"],
        "spans": parsed["spans"],
    }

    spans = parsed["spans"]
    by_id = {span["span_id"]: span for span in spans}

    def find(
        *,
        service: str | None = None,
        name: str,
        parent_span_id: str | None = None,
        source: str | None = None,
    ) -> list[dict[str, Any]]:
        matches = []
        for span in spans:
            if service is not None and span["service"] != service:
                continue
            if span["name"] != name:
                continue
            if parent_span_id is not None and span["parent_span_id"] != parent_span_id:
                continue
            if source is not None and span["attributes"].get("mcp.traceparent.source") != source:
                continue
            matches.append(span)
        return matches

    mcp_tool_meta = find(
        service=mcp_service,
        name="mcp.tool.calculate_capacity",
        parent_span_id=parent_span_id,
        source="meta",
    )
    mcp_tool_header = find(
        service=mcp_service,
        name="mcp.tool.calculate_capacity",
        parent_span_id=parent_span_id,
        source="http-header",
    )
    mcp_resource = find(
        service=mcp_service,
        name="mcp.resource.read",
        parent_span_id=parent_span_id,
        source="http-header",
    )
    mcp_prompt = find(
        service=mcp_service,
        name="mcp.prompt.triage_incident",
        parent_span_id=parent_span_id,
        source="http-header",
    )
    agent_spans = find(service=client_service, name="agent.trace.test")
    agent_span_id = agent_spans[0]["span_id"] if agent_spans else None
    agent_child = (
        find(
            service=mcp_service,
            name="mcp.tool.calculate_capacity",
            parent_span_id=agent_span_id,
            source="http-header",
        )
        if agent_span_id
        else []
    )

    grpc_capacity = [
        span
        for span in spans
        if span["name"] == "grpc.toolservice.CalculateCapacity"
        and span["service"] == mcp_service
    ]
    grpc_parents = {span["parent_span_id"] for span in grpc_capacity}
    mcp_tool_spans = [
        span
        for span in spans
        if span["service"] == mcp_service and span["name"] == "mcp.tool.calculate_capacity"
    ]
    # FastMCP itself emits a native `tools/call <name>` span between our
    # `mcp.tool.<name>` span and the tool body; the gRPC client span is a child
    # of that native span, so the verified chain is:
    #   mcp.tool.<name> -> tools/call <name> -> grpc.toolservice.<RPC>
    fastmcp_tool_spans = [
        span
        for span in spans
        if span["service"] == mcp_service and span["name"] == "tools/call calculate_capacity"
    ]
    fastmcp_by_parent: dict[str, list[dict[str, Any]]] = {}
    for span in fastmcp_tool_spans:
        fastmcp_by_parent.setdefault(span["parent_span_id"], []).append(span)
    grpc_children_ok = bool(mcp_tool_spans) and all(
        any(child["span_id"] in grpc_parents for child in fastmcp_by_parent.get(span["span_id"], []))
        for span in mcp_tool_spans
    )
    go_spans = [
        span
        for span in spans
        if span["service"] not in {client_service, mcp_service}
    ]

    checks = {
        "parent_span_in_tempo": bool(find(service=client_service, name="mcp.test.parent")),
        "agent_span_child_of_parent": bool(
            agent_spans
            and agent_spans[0]["parent_span_id"] == parent_span_id
        ),
        "mcp_span_parented_from_meta": bool(mcp_tool_meta),
        "mcp_span_parented_from_http_header": bool(mcp_tool_header),
        "mcp_resource_span_parented_from_http_header": bool(mcp_resource),
        "mcp_prompt_span_parented_from_http_header": bool(mcp_prompt),
        "agent_mcp_span_parented_from_agent_span": bool(agent_child),
        "grpc_client_span_under_each_mcp_tool_span": grpc_children_ok,
        "fastmcp_native_tool_span_count": len(fastmcp_tool_spans),
        "grpc_client_span_count": len(grpc_capacity),
        "mcp_tool_span_count": len(mcp_tool_spans),
        "go_tool_service_server_span_present": bool(go_spans),
        "all_mcp_spans_share_trace": all(
            span["span_id"] in by_id for span in mcp_tool_spans + grpc_capacity
        ),
        "calls_ok": all(
            bool(calls.get(key, {}).get("ok", calls.get(key, {}).get("is_error") is False))
            for key in ("meta_traceparent", "header_traceparent", "agent_adapter")
        ),
    }
    required = [
        "parent_span_in_tempo",
        "agent_span_child_of_parent",
        "mcp_span_parented_from_meta",
        "mcp_span_parented_from_http_header",
        "mcp_resource_span_parented_from_http_header",
        "mcp_prompt_span_parented_from_http_header",
        "agent_mcp_span_parented_from_agent_span",
        "grpc_client_span_under_each_mcp_tool_span",
        "all_mcp_spans_share_trace",
        "calls_ok",
    ]
    evidence["checks"] = checks
    evidence["hierarchy"] = {
        "parent": f"{client_service} mcp.test.parent ({parent_span_id})",
        "agent": f"{client_service} agent.trace.test ({agent_span_id})",
        "mcp_tool_spans": [
            {
                "span_id": span["span_id"],
                "parent_span_id": span["parent_span_id"],
                "source": span["attributes"].get("mcp.traceparent.source"),
                "tool_ok": span["attributes"].get("mcp.tool.ok"),
                "duration_ms": span["duration_ms"],
            }
            for span in mcp_tool_spans
        ],
        "fastmcp_native_tool_spans": [
            {
                "span_id": span["span_id"],
                "parent_span_id": span["parent_span_id"],
                "name": span["name"],
                "duration_ms": span["duration_ms"],
            }
            for span in fastmcp_tool_spans
        ],
        "grpc_client_spans": [
            {
                "span_id": span["span_id"],
                "parent_span_id": span["parent_span_id"],
                "name": span["name"],
                "service": span["service"],
                "duration_ms": span["duration_ms"],
            }
            for span in grpc_capacity
        ],
        "go_server_spans": [f"{span['service']} {span['name']}" for span in go_spans],
    }
    ok = all(bool(checks[key]) for key in required)
    evidence["ok"] = ok
    evidence["raw_tempo_path"] = str(raw_dir / f"tempo-trace-{trace_id}.json")
    return evidence, ok


def _print_summary(evidence: dict[str, Any]) -> None:
    print(f"MCP trace evidence: url={evidence['url']} trace_id={evidence['trace_id']}")
    print(f"auth: {'bearer (MCP_AUTH_TOKEN present)' if evidence['auth_token_present'] else 'disabled'}")
    if "tempo" in evidence:
        print(f"tempo spans: {evidence['tempo']['span_count']} services={evidence['tempo']['services']}")
        print(f"span names: {evidence['tempo']['span_names']}")
        for edge in evidence["tempo"]["edges"]:
            print(f"  {edge['parent']} -> {edge['child']}")
    print(f"checks: {json.dumps(evidence.get('checks', {}), sort_keys=True)}")
    print(f"calls: {json.dumps({k: {kk: vv for kk, vv in v.items() if kk != 'traceparent_sent'} for k, v in evidence['calls'].items()}, sort_keys=True)}")
    for gap in evidence.get("gaps", []):
        print(f"gap: {gap}")
    if "error" in evidence:
        print(f"error: {evidence['error']}")
    print(f"overall: {'PASS' if evidence.get('ok') else 'FAIL'}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--url", default="", help="MCP Streamable HTTP URL (default: $MCP_URL or :18069/mcp)")
    parser.add_argument("--token-file", default="", help="read the bearer token from this file (never printed)")
    parser.add_argument("--tempo-url", default=os.getenv("TEMPO_URL", "http://127.0.0.1:3200"), help="Tempo HTTP base URL")
    parser.add_argument("--otel-endpoint", default=os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:4317"), help="OTLP/gRPC endpoint for this script's parent spans")
    parser.add_argument("--client-service", default="edap-mcp-client", help="OTEL_SERVICE_NAME for the client spans exported by this script")
    parser.add_argument("--mcp-service", default="edap-mcp-auth", help="service.name configured on the MCP server instance")
    parser.add_argument("--tempo-wait", type=int, default=25, help="seconds to wait for the trace to appear in Tempo")
    parser.add_argument("--label", default="mcp-trace", help="label stored in the evidence JSON")
    parser.add_argument("--out", default="", help="evidence path (default: eval/results/mcp-trace-<UTC>.json)")
    args = parser.parse_args()

    # The parent spans are exported by this process with its own service name;
    # set the env before setup_telemetry() reads it.
    os.environ["OTEL_EXPORTER_OTLP_ENDPOINT"] = args.otel_endpoint
    os.environ["OTEL_EXPORTER_OTLP_INSECURE"] = "true"
    os.environ["OTEL_SERVICE_NAME"] = args.client_service
    os.environ["NO_PROXY"] = "127.0.0.1,localhost"
    os.environ["no_proxy"] = "127.0.0.1,localhost"

    evidence, ok = asyncio.run(_run(args))
    out = Path(args.out) if args.out else ROOT / "eval" / "results" / f"mcp-trace-{_utc_stamp()}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(evidence, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    _print_summary(evidence)
    print(f"evidence: {out}")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
