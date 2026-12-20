"""Unit tests for W3C trace propagation through the MCP server and gRPC client.

These tests use a private in-memory TracerProvider (via a patched
``get_tracer``) so they never touch the global provider that
``test_telemetry.py`` installs, and a fake Go tool-service so no cluster,
Tempo or network is needed. Live Tempo evidence (parent + MCP server span +
gRPC client span) is produced by ``scripts/mcp_trace_evidence.py`` and saved in
``eval/results/mcp-trace-*.json``.
"""
from __future__ import annotations

from concurrent import futures
from types import SimpleNamespace
from typing import Any

import grpc
import pytest
from mcp.types import RequestParams
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import SpanKind

from edap import telemetry
from edap.agent import _MCPTraceparentInterceptor
from edap.mcp_server import (
    _clean_traceparent,
    _McpTracingMiddleware,
    _parent_context_for,
)
from edap.toolclient import ToolServiceClient
from edap.tools.v1 import tools_pb2 as pb
from edap.tools.v1 import tools_pb2_grpc as pb_grpc

TRACE_ID_HEX = "4bf92f3577b34da6a3ce929d0e0e4736"
PARENT_SPAN_ID_HEX = "00f067aa0ba902b7"
TRACEPARENT = f"00-{TRACE_ID_HEX}-{PARENT_SPAN_ID_HEX}-01"

OTHER_TRACE_ID_HEX = "0af7651916cd43dd8448eb211c80319c"
OTHER_PARENT_SPAN_ID_HEX = "b7ad6b7169203331"
OTHER_TRACEPARENT = f"00-{OTHER_TRACE_ID_HEX}-{OTHER_PARENT_SPAN_ID_HEX}-01"


# ── fixtures ─────────────────────────────────────────────────────────────────


@pytest.fixture()
def memory_spans(monkeypatch: pytest.MonkeyPatch) -> Any:
    """Enable telemetry and route spans to a private in-memory exporter."""
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    monkeypatch.setattr(telemetry, "_ENABLED", True)
    monkeypatch.setattr(
        telemetry._otel_trace,
        "get_tracer",
        lambda *args, **kwargs: provider.get_tracer(*args, **kwargs),
    )
    try:
        yield exporter
    finally:
        provider.shutdown()


class _RecordingToolService(pb_grpc.ToolServiceServicer):
    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    def QueryPrometheus(self, request: Any, context: Any) -> Any:
        self.calls.append(
            {
                "method": "QueryPrometheus",
                "metadata": list(context.invocation_metadata()),
                "query": request.query,
            }
        )
        return pb.QueryPrometheusResponse(
            result_type="vector",
            samples=[pb.MetricSample(labels={"phase": "Pending"}, value=4.0, timestamp_ms=1)],
            raw_json="[]",
        )

    def CalculateCapacity(self, request: Any, context: Any) -> Any:
        self.calls.append(
            {
                "method": "CalculateCapacity",
                "metadata": list(context.invocation_metadata()),
            }
        )
        return pb.CalculateCapacityResponse(
            recommended_replicas=15,
            explanation="15 replicas",
            required_tokens_per_second=60000.0,
        )


@pytest.fixture()
def fake_tool_service() -> Any:
    servicer = _RecordingToolService()
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=4))
    pb_grpc.add_ToolServiceServicer_to_server(servicer, server)
    port = server.add_insecure_port("127.0.0.1:0")
    server.start()
    try:
        yield f"127.0.0.1:{port}", servicer
    finally:
        server.stop(0).wait()


def _fake_context(
    *,
    meta: Any = None,
    headers: dict[str, str] | None = None,
    name: str = "query_metrics",
    uri: str = "",
    request_id: str = "req-1",
) -> Any:
    request_context = SimpleNamespace(
        meta=meta,
        request=SimpleNamespace(headers=headers or {}),
    )
    fastmcp_context = SimpleNamespace(
        request_context=request_context,
        request_id=request_id,
    )
    message = SimpleNamespace(name=name, uri=uri)
    return SimpleNamespace(message=message, fastmcp_context=fastmcp_context)


def _span_ids(span: Any) -> tuple[str, str]:
    return format(span.context.trace_id, "032x"), format(span.context.span_id, "016x")


def _parent_id(span: Any) -> str | None:
    parent = span.parent
    if parent is None or not parent.is_valid:
        return None
    return format(parent.span_id, "016x")


# ── pure helpers ─────────────────────────────────────────────────────────────


def test_clean_traceparent_accepts_valid_and_rejects_malformed() -> None:
    assert _clean_traceparent(TRACEPARENT) == TRACEPARENT
    assert _clean_traceparent(f"  {TRACEPARENT.upper()}  ") == TRACEPARENT
    for bad in (
        None,
        "",
        "not-a-traceparent",
        "00-abc-def-01",
        f"00-{TRACE_ID_HEX}-{PARENT_SPAN_ID_HEX}-01-extra",
        "00-" + "g" * 32 + f"-{PARENT_SPAN_ID_HEX}-01",
        "1" * 200,
        123,
    ):
        assert _clean_traceparent(bad) is None, bad


@pytest.fixture()
def tracing_enabled(monkeypatch: pytest.MonkeyPatch) -> None:
    """Enable the extractor path without installing a global tracer provider."""
    monkeypatch.setattr(telemetry, "_ENABLED", True)


def test_parent_context_prefers_meta_over_http_header(tracing_enabled: None) -> None:
    ctx = _fake_context(
        meta=RequestParams.Meta(traceparent=TRACEPARENT),
        headers={"traceparent": OTHER_TRACEPARENT},
    )
    parent, source = _parent_context_for(ctx)
    assert source == "meta"
    assert parent is not None
    span_context = telemetry._otel_trace.get_current_span(parent).get_span_context()
    assert format(span_context.trace_id, "032x") == TRACE_ID_HEX
    assert format(span_context.span_id, "016x") == PARENT_SPAN_ID_HEX


def test_parent_context_falls_back_to_http_header(tracing_enabled: None) -> None:
    ctx = _fake_context(meta=None, headers={"Traceparent": TRACEPARENT})
    parent, source = _parent_context_for(ctx)
    assert source == "http-header"
    span_context = telemetry._otel_trace.get_current_span(parent).get_span_context()
    assert format(span_context.trace_id, "032x") == TRACE_ID_HEX


def test_parent_context_without_traceparent_is_a_new_trace() -> None:
    parent, source = _parent_context_for(_fake_context(meta=None, headers={}))
    assert parent is None
    assert source == "none"


def test_parent_context_marks_malformed_traceparent_invalid() -> None:
    parent, source = _parent_context_for(
        _fake_context(meta=None, headers={"traceparent": "garbage"})
    )
    assert parent is None
    assert source == "invalid"


# ── middleware: MCP server span -> gRPC client span -> metadata ──────────────


async def test_mcp_tool_span_is_parented_from_meta_and_gRPC_span_is_its_child(
    memory_spans: InMemorySpanExporter, fake_tool_service: Any
) -> None:
    address, servicer = fake_tool_service
    ctx = _fake_context(meta=RequestParams.Meta(traceparent=TRACEPARENT))

    async def call_next(_context: Any) -> Any:
        with ToolServiceClient(address, api_key="tool-key") as client:
            return client.query_metrics("up")

    result = await _McpTracingMiddleware().on_call_tool(ctx, call_next)
    assert result["result_type"] == "vector"

    spans = {span.name: span for span in memory_spans.get_finished_spans()}
    assert set(spans) == {"mcp.tool.query_metrics", "grpc.toolservice.QueryPrometheus"}
    mcp_span = spans["mcp.tool.query_metrics"]
    grpc_span = spans["grpc.toolservice.QueryPrometheus"]

    # MCP span: SERVER kind, parented to the remote traceparent from _meta.
    assert mcp_span.kind is SpanKind.SERVER
    assert _span_ids(mcp_span)[0] == TRACE_ID_HEX
    assert _parent_id(mcp_span) == PARENT_SPAN_ID_HEX
    assert mcp_span.parent is not None and mcp_span.parent.is_remote
    assert mcp_span.attributes["mcp.tool.name"] == "query_metrics"
    assert mcp_span.attributes["mcp.method.name"] == "tools/call"
    assert mcp_span.attributes["mcp.traceparent.source"] == "meta"
    assert mcp_span.attributes["mcp.request.id"] == "req-1"
    assert mcp_span.attributes["mcp.tool.ok"] is True

    # gRPC client span: CLIENT kind, child of the MCP span, same trace.
    assert grpc_span.kind is SpanKind.CLIENT
    assert _span_ids(grpc_span)[0] == TRACE_ID_HEX
    assert _parent_id(grpc_span) == _span_ids(mcp_span)[1]
    assert grpc_span.attributes["rpc.method"] == "QueryPrometheus"

    # The gRPC metadata carries the gRPC client span's traceparent, alongside
    # the tool-service API key.
    metadata = dict(servicer.calls[0]["metadata"])
    assert metadata["x-api-key"] == "tool-key"
    assert metadata["traceparent"] == (
        f"00-{TRACE_ID_HEX}-{_span_ids(grpc_span)[1]}-01"
    )


async def test_mcp_tool_span_uses_http_header_when_meta_is_absent(
    memory_spans: InMemorySpanExporter,
) -> None:
    ctx = _fake_context(
        meta=None,
        headers={"traceparent": TRACEPARENT, "tracestate": "edap=1"},
    )

    async def call_next(_context: Any) -> Any:
        return {"ok": True}

    await _McpTracingMiddleware().on_call_tool(ctx, call_next)
    spans = {span.name: span for span in memory_spans.get_finished_spans()}
    assert set(spans) == {"mcp.tool.query_metrics"}
    span = spans["mcp.tool.query_metrics"]
    assert _span_ids(span)[0] == TRACE_ID_HEX
    assert _parent_id(span) == PARENT_SPAN_ID_HEX
    assert span.attributes["mcp.traceparent.source"] == "http-header"


async def test_meta_traceparent_wins_over_header_in_a_real_span(
    memory_spans: InMemorySpanExporter,
) -> None:
    ctx = _fake_context(
        meta=RequestParams.Meta(traceparent=OTHER_TRACEPARENT),
        headers={"traceparent": TRACEPARENT},
    )

    async def call_next(_context: Any) -> Any:
        return {"ok": True}

    await _McpTracingMiddleware().on_call_tool(ctx, call_next)
    span = memory_spans.get_finished_spans()[0]
    assert _span_ids(span)[0] == OTHER_TRACE_ID_HEX
    assert _parent_id(span) == OTHER_PARENT_SPAN_ID_HEX
    assert span.attributes["mcp.traceparent.source"] == "meta"


async def test_invalid_traceparent_starts_a_new_root_trace(
    memory_spans: InMemorySpanExporter,
) -> None:
    ctx = _fake_context(meta=None, headers={"traceparent": "not-a-valid-header"})

    async def call_next(_context: Any) -> Any:
        return {"ok": True}

    await _McpTracingMiddleware().on_call_tool(ctx, call_next)
    span = memory_spans.get_finished_spans()[0]
    assert _parent_id(span) is None
    assert len(_span_ids(span)[0]) == 32
    assert span.attributes["mcp.traceparent.source"] == "invalid"


async def test_no_traceparent_starts_a_new_root_trace_with_none_source(
    memory_spans: InMemorySpanExporter,
) -> None:
    ctx = _fake_context(meta=None, headers={})

    async def call_next(_context: Any) -> Any:
        return {"ok": True}

    await _McpTracingMiddleware().on_call_tool(ctx, call_next)
    span = memory_spans.get_finished_spans()[0]
    assert _parent_id(span) is None
    assert span.attributes["mcp.traceparent.source"] == "none"


async def test_resource_read_and_prompt_get_emit_parented_server_spans(
    memory_spans: InMemorySpanExporter,
) -> None:
    middleware = _McpTracingMiddleware()
    resource_ctx = _fake_context(
        meta=None,
        headers={"traceparent": TRACEPARENT},
        name="",
        uri="edap://runbooks/kubernetes/pod-pending.md",
        request_id="req-resource",
    )
    prompt_ctx = _fake_context(
        meta=None,
        headers={"traceparent": OTHER_TRACEPARENT},
        name="triage_incident",
        request_id="req-prompt",
    )

    async def call_next(_context: Any) -> Any:
        return {"ok": True}

    await middleware.on_read_resource(resource_ctx, call_next)
    await middleware.on_get_prompt(prompt_ctx, call_next)

    spans = {span.name: span for span in memory_spans.get_finished_spans()}
    assert set(spans) == {"mcp.resource.read", "mcp.prompt.triage_incident"}

    resource_span = spans["mcp.resource.read"]
    assert resource_span.kind is SpanKind.SERVER
    assert _span_ids(resource_span)[0] == TRACE_ID_HEX
    assert _parent_id(resource_span) == PARENT_SPAN_ID_HEX
    assert resource_span.attributes["mcp.resource.uri"] == (
        "edap://runbooks/kubernetes/pod-pending.md"
    )
    assert resource_span.attributes["mcp.request.id"] == "req-resource"

    prompt_span = spans["mcp.prompt.triage_incident"]
    assert prompt_span.kind is SpanKind.SERVER
    assert _span_ids(prompt_span)[0] == OTHER_TRACE_ID_HEX
    assert _parent_id(prompt_span) == OTHER_PARENT_SPAN_ID_HEX
    assert prompt_span.attributes["mcp.prompt.name"] == "triage_incident"


# ── agent side: traceparent interceptor preserves auth + adds traceparent ────


async def test_agent_traceparent_interceptor_preserves_auth_and_adds_traceparent(
    memory_spans: InMemorySpanExporter,
) -> None:
    captured: dict[str, Any] = {}

    class _Request:
        def __init__(self, headers: dict[str, str]) -> None:
            self.headers = headers
            self.args: dict[str, Any] = {}

        def override(self, **kwargs: Any) -> _Request:
            replacement = _Request(kwargs.get("headers", self.headers))
            replacement.args = kwargs.get("args", self.args)
            return replacement

    async def handler(request: _Request) -> str:
        captured.update(request.headers)
        return "tool-result"

    interceptor = _MCPTraceparentInterceptor()
    with telemetry.start_span("tool query_metrics", kind="client") as span:
        expected = telemetry.inject_http_headers()
        result = await interceptor(
            _Request({"Authorization": "Bearer agent-token", "X-Other": "keep"}),
            handler,
        )

    assert result == "tool-result"
    assert captured["Authorization"] == "Bearer agent-token"
    assert captured["X-Other"] == "keep"
    assert captured["traceparent"] == expected["traceparent"]
    parts = captured["traceparent"].split("-")
    assert parts[1] == format(span.context.trace_id, "032x")
    assert parts[2] == format(span.context.span_id, "016x")


async def test_agent_traceparent_interceptor_is_noop_without_active_span(
    memory_spans: InMemorySpanExporter,
) -> None:
    seen: dict[str, Any] = {}

    class _Request:
        def __init__(self, headers: dict[str, str]) -> None:
            self.headers = headers

        def override(self, **kwargs: Any) -> _Request:
            raise AssertionError("headers must not be overridden when tracing is off")

    async def handler(request: _Request) -> str:
        seen.update(request.headers)
        return "ok"

    interceptor = _MCPTraceparentInterceptor()
    result = await interceptor(_Request({"Authorization": "Bearer x"}), handler)
    assert result == "ok"
    assert seen == {"Authorization": "Bearer x"}
