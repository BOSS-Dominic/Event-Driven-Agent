"""gRPC client for the Go tool-service.

The MCP server and the agent use this client; neither talks to Kubernetes or
Prometheus directly. Every method maps to one read-only ToolService RPC.
"""
from __future__ import annotations

import json
import os
from typing import Any

import grpc
from google.protobuf import timestamp_pb2
from typing_extensions import Self

from edap import telemetry
from edap.tools.v1 import tools_pb2 as pb
from edap.tools.v1 import tools_pb2_grpc as pb_grpc


class ToolServiceError(RuntimeError):
    """The gRPC tool-service returned an error (or could not be reached)."""


def _event_dict(event: pb.KubernetesEvent) -> dict[str, Any]:
    return {
        "type": event.type,
        "reason": event.reason,
        "message": event.message,
        "count": event.count,
        "last_timestamp": event.last_timestamp,
        "involved_object": event.involved_object,
    }


class ToolServiceClient:
    """Thin typed wrapper around the generated gRPC stub."""

    def __init__(
        self,
        address: str = "127.0.0.1:50051",
        api_key: str | None = None,
        timeout: float = 10.0,
    ) -> None:
        self.address = address
        self.timeout = timeout
        self._metadata: tuple[tuple[str, str], ...] = (
            (("x-api-key", api_key),) if api_key else ()
        )
        self._channel = grpc.insecure_channel(address)
        self._stub = pb_grpc.ToolServiceStub(self._channel)

    @classmethod
    def from_env(cls) -> Self:
        # The MCP server builds its client through from_env; initialising
        # tracing here makes its gRPC spans visible when the MCP process is
        # started with OTEL_EXPORTER_OTLP_ENDPOINT set. No-op otherwise.
        telemetry.setup_telemetry("edap-mcp")
        api_key = os.getenv("TOOL_API_KEY") or None
        timeout = float(os.getenv("TOOL_TIMEOUT_SECONDS", "10"))
        return cls(
            address=os.getenv("TOOL_SERVICE_ADDR", "127.0.0.1:50051"),
            api_key=api_key,
            timeout=timeout,
        )

    def close(self) -> None:
        self._channel.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_args: object) -> None:
        self.close()

    def _call(self, method: Any, request: Any) -> Any:
        # One gRPC client span per ToolService RPC, with the W3C trace context
        # injected into the gRPC metadata (headers). No-op when tracing is off.
        raw_method = getattr(method, "_method", "") or ""
        if isinstance(raw_method, bytes):
            raw_method = raw_method.decode("utf-8", "replace")
        raw_method = str(raw_method).strip("'\"")
        rpc_name = raw_method.rsplit("/", 1)[-1] or "ToolService"
        rpc_service = raw_method.rsplit("/", 1)[0].lstrip("/") or "edap.tools.v1.ToolService"
        with telemetry.start_span(
            f"grpc.toolservice.{rpc_name}",
            kind="client",
            attributes={
                "rpc.system": "grpc",
                "rpc.service": rpc_service,
                "rpc.method": rpc_name,
                "server.address": self.address,
            },
        ) as span:
            metadata = tuple(self._metadata) + telemetry.inject_carrier()
            try:
                response = method(request, metadata=metadata, timeout=self.timeout)
            except grpc.RpcError as exc:
                code = exc.code().name if hasattr(exc, "code") else "UNKNOWN"
                details = exc.details() if hasattr(exc, "details") else str(exc)
                telemetry.record_exception(span, exc)
                telemetry.set_span_status(
                    span, error=True, description=f"{code}: {details}"
                )
                raise ToolServiceError(f"{code}: {details}") from exc
            telemetry.set_span_attributes(span, {"rpc.grpc.status_code": 0})
            return response

    def query_metrics(self, query: str, time: str | None = None) -> dict[str, Any]:
        request = pb.QueryPrometheusRequest(query=query)
        if time:
            stamp = timestamp_pb2.Timestamp()
            stamp.FromJsonString(time)
            request.time.CopyFrom(stamp)
        response = self._call(self._stub.QueryPrometheus, request)
        return {
            "result_type": response.result_type,
            "samples": [
                {
                    "labels": dict(sample.labels),
                    "value": sample.value,
                    "timestamp_ms": sample.timestamp_ms,
                }
                for sample in response.samples
            ],
            "raw_json": response.raw_json,
        }

    def describe_k8s(self, kind: str, namespace: str, name: str) -> dict[str, Any]:
        response = self._call(
            self._stub.DescribeKubernetes,
            pb.DescribeKubernetesRequest(kind=kind, namespace=namespace, name=name),
        )
        try:
            details = json.loads(response.details_json) if response.details_json else {}
        except json.JSONDecodeError:
            details = {"raw": response.details_json}
        return {
            "summary": response.summary,
            "details": details,
            "events": [_event_dict(event) for event in response.events],
        }

    def get_pod_logs(
        self,
        namespace: str,
        pod: str,
        container: str = "",
        tail_lines: int = 100,
    ) -> dict[str, Any]:
        response = self._call(
            self._stub.GetPodLogs,
            pb.GetPodLogsRequest(
                namespace=namespace,
                pod=pod,
                container=container,
                tail_lines=tail_lines,
            ),
        )
        return {"logs": response.logs}

    def list_k8s_events(
        self, namespace: str, kind: str = "", name: str = "", limit: int = 20
    ) -> dict[str, Any]:
        response = self._call(
            self._stub.ListKubernetesEvents,
            pb.ListKubernetesEventsRequest(
                namespace=namespace, kind=kind, name=name, limit=limit
            ),
        )
        return {"events": [_event_dict(event) for event in response.events]}

    def calculate_capacity(
        self,
        target_qps: float,
        tokens_per_request: float,
        per_replica_tokens_per_second: float,
        headroom_percent: float = 0.0,
        current_replicas: int = 0,
        kv_cache_gb_needed: float = 0.0,
        kv_cache_gb_per_replica: float = 0.0,
    ) -> dict[str, Any]:
        response = self._call(
            self._stub.CalculateCapacity,
            pb.CalculateCapacityRequest(
                target_qps=target_qps,
                tokens_per_request=tokens_per_request,
                per_replica_tokens_per_second=per_replica_tokens_per_second,
                headroom_percent=headroom_percent,
                current_replicas=current_replicas,
                kv_cache_gb_needed=kv_cache_gb_needed,
                kv_cache_gb_per_replica=kv_cache_gb_per_replica,
            ),
        )
        return {
            "recommended_replicas": response.recommended_replicas,
            "explanation": response.explanation,
            "required_tokens_per_second": response.required_tokens_per_second,
        }
