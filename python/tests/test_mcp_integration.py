"""Live integration checks for the MCP -> gRPC -> tool-service path.

Skipped unless EDAP_RUN_INTEGRATION=1. Requires the live stack:
  - kind cluster with real faults (docs/kind-acceptance.md)
  - Prometheus port-forward on 127.0.0.1:19090
  - Go tool-service on 127.0.0.1:50051 (TOOL_API_KEY=local-dev-key)
  - FastMCP server on 127.0.0.1:18065
"""
from __future__ import annotations

import os

import pytest
from langchain_mcp_adapters.client import MultiServerMCPClient

pytestmark = pytest.mark.skipif(
    os.getenv("EDAP_RUN_INTEGRATION") != "1",
    reason="set EDAP_RUN_INTEGRATION=1 and start the live stack first",
)

MCP_URL = os.getenv("EDAP_MCP_URL", "http://127.0.0.1:18065/mcp")
EXPECTED_TOOLS = {
    "query_metrics",
    "k8s_describe",
    "k8s_logs",
    "k8s_events",
    "search_runbook",
    "calculate_capacity",
}


async def _tools():
    client = MultiServerMCPClient(
        {"edap-tools": {"transport": "streamable_http", "url": MCP_URL}}
    )
    tools = await client.get_tools()
    return {tool.name: tool for tool in tools}


async def test_mcp_tools_list():
    tools = await _tools()
    assert EXPECTED_TOOLS <= set(tools), f"missing tools: {EXPECTED_TOOLS - set(tools)}"


async def test_mcp_query_metrics_reads_real_cluster():
    tools = await _tools()
    result = await tools["query_metrics"].ainvoke(
        {"query": 'sum by (phase) (kube_pod_status_phase{namespace="faults"})'}
    )
    text = str(result)
    assert "result_type" in text and "vector" in text
    assert "Pending" in text, "expected the live faults namespace to have a Pending pod"


async def test_mcp_search_runbook_reads_real_corpus():
    tools = await _tools()
    result = await tools["search_runbook"].ainvoke(
        {"query": "Pod Pending Insufficient cpu FailedScheduling", "top_k": 3}
    )
    text = str(result)
    assert "runbooks/kubernetes/pod-pending.md" in text
    assert "Insufficient CPU" in text or "Insufficient cpu" in text


async def test_mcp_capacity_calculation():
    tools = await _tools()
    result = await tools["calculate_capacity"].ainvoke(
        {
            "target_qps": 50,
            "tokens_per_request": 1000,
            "per_replica_tokens_per_second": 4000,
            "headroom_percent": 20,
        }
    )
    text = str(result)
    assert "15" in text
    assert "recommended_replicas" in text
