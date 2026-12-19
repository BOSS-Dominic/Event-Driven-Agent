"""Smoke test for the Python ToolServiceClient gRPC client spans.

Runs one read-only CalculateCapacity RPC against the Go tool-service with
tracing enabled and a known W3C traceparent, so the emitted
``grpc.toolservice.CalculateCapacity`` span can be inspected in Tempo. The
traceparent is injected into the gRPC metadata as well.

Run from the repo root (tool-service on :50051, Tempo on :4317):

    .venv/Scripts/python.exe scripts/otel-grpc-smoke.py

Without OTEL_EXPORTER_OTLP_ENDPOINT set, tracing is a no-op and the RPC still
succeeds.
"""
from __future__ import annotations

import os

# Defaults for the local verification run; an already-set environment wins.
os.environ.setdefault("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:4317")
os.environ.setdefault("OTEL_SERVICE_NAME", "edap-toolclient")

from edap import telemetry
from edap.env import load_env
from edap.toolclient import ToolServiceClient

# Known W3C trace context (32-hex trace id, 16-hex parent span id).
TRACE_ID = "c4f1a2b3d4e5f60718293a4b5c6d7e8f"
PARENT_SPAN_ID = "2233445566778899"


def main() -> int:
    load_env()  # TOOL_API_KEY / TOOL_SERVICE_ADDR come from the repo .env
    telemetry.setup_telemetry("edap-toolclient")
    parent = telemetry.extract_http_context(
        {"traceparent": f"00-{TRACE_ID}-{PARENT_SPAN_ID}-01"}
    )
    with telemetry.start_span(
        "grpc.smoke.ToolServiceClient",
        kind="client",
        context=parent,
        attributes={"edap.smoke": "grpc-toolclient"},
    ):
        with ToolServiceClient.from_env() as client:
            result = client.calculate_capacity(
                target_qps=10,
                tokens_per_request=500,
                per_replica_tokens_per_second=2000,
            )
        print(
            "calculate_capacity ok:",
            "recommended_replicas=",
            result.get("recommended_replicas"),
            "trace_id=",
            telemetry.trace_id_of(),
            "tracing=",
            telemetry.is_enabled(),
        )
    telemetry.shutdown_telemetry()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())


