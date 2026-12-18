"""Unit tests for the Python gRPC client (no Go service or cluster needed)."""
from __future__ import annotations

from concurrent import futures

import grpc
import pytest

from edap.toolclient import ToolServiceClient, ToolServiceError
from edap.tools.v1 import tools_pb2 as pb
from edap.tools.v1 import tools_pb2_grpc as pb_grpc


class FakeToolService(pb_grpc.ToolServiceServicer):
    def __init__(self) -> None:
        self.metadata = []

    def QueryPrometheus(self, request, context):
        self.metadata = list(context.invocation_metadata())
        return pb.QueryPrometheusResponse(
            result_type="vector",
            samples=[pb.MetricSample(labels={"phase": "Pending"}, value=4.0, timestamp_ms=123)],
            raw_json="[]",
        )

    def DescribeKubernetes(self, request, context):
        if request.namespace == "forbidden":
            context.abort(grpc.StatusCode.PERMISSION_DENIED, "namespace is not allowed")
        return pb.DescribeKubernetesResponse(
            summary="pod faults/p1 phase=Pending",
            details_json='{"phase":"Pending"}',
            events=[
                pb.KubernetesEvent(
                    type="Warning",
                    reason="FailedScheduling",
                    message="Insufficient cpu",
                    count=3,
                    last_timestamp="2026-12-18T13:00:00Z",
                    involved_object="Pod/p1",
                )
            ],
        )

    def GetPodLogs(self, request, context):
        return pb.GetPodLogsResponse(logs=f"tail for {request.pod}\n")

    def ListKubernetesEvents(self, request, context):
        return pb.ListKubernetesEventsResponse(
            events=[pb.KubernetesEvent(reason="FailedScheduling", message="Insufficient cpu")]
        )

    def CalculateCapacity(self, request, context):
        return pb.CalculateCapacityResponse(
            recommended_replicas=24,
            explanation="required 24 replicas",
            required_tokens_per_second=100000.0,
        )


@pytest.fixture()
def fake_server():
    servicer = FakeToolService()
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=4))
    pb_grpc.add_ToolServiceServicer_to_server(servicer, server)
    port = server.add_insecure_port("127.0.0.1:0")
    server.start()
    try:
        yield f"127.0.0.1:{port}", servicer
    finally:
        server.stop(0).wait()


def test_query_metrics_returns_samples_and_sends_api_key(fake_server):
    address, servicer = fake_server
    with ToolServiceClient(address, api_key="secret") as client:
        result = client.query_metrics("up")
    assert result["result_type"] == "vector"
    assert result["samples"] == [
        {"labels": {"phase": "Pending"}, "value": 4.0, "timestamp_ms": 123}
    ]
    assert result["raw_json"] == "[]"
    assert ("x-api-key", "secret") in servicer.metadata


def test_describe_k8s_maps_summary_events_and_details(fake_server):
    address, _ = fake_server
    with ToolServiceClient(address) as client:
        result = client.describe_k8s("pod", "faults", "p1")
    assert result["summary"] == "pod faults/p1 phase=Pending"
    assert result["details"] == {"phase": "Pending"}
    assert result["events"][0]["reason"] == "FailedScheduling"
    assert result["events"][0]["count"] == 3
    assert result["events"][0]["involved_object"] == "Pod/p1"


def test_pod_logs_and_events(fake_server):
    address, _ = fake_server
    with ToolServiceClient(address) as client:
        logs = client.get_pod_logs("faults", "p1", tail_lines=5)
        events = client.list_k8s_events("faults", "Pod", "p1", limit=3)
    assert logs["logs"] == "tail for p1\n"
    assert events["events"][0]["message"] == "Insufficient cpu"


def test_calculate_capacity(fake_server):
    address, _ = fake_server
    with ToolServiceClient(address) as client:
        result = client.calculate_capacity(100, 1000, 5000, headroom_percent=20)
    assert result["recommended_replicas"] == 24
    assert result["required_tokens_per_second"] == 100000.0
    assert "24 replicas" in result["explanation"]


def test_grpc_error_becomes_tool_service_error(fake_server):
    address, _ = fake_server
    with ToolServiceClient(address) as client, pytest.raises(
        ToolServiceError, match="PERMISSION_DENIED"
    ):
        client.describe_k8s("pod", "forbidden", "p1")
