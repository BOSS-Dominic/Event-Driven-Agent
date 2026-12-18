"""FastMCP server exposing the read-only EDAP tools to the agent.

Tool chain:

    LangGraph agent -> MCP client -> this FastMCP server
                   -> gRPC -> Go tool-service -> Prometheus / Kubernetes
                   -> local Chroma index -> runbooks / benchmark reports

Every exposed operation is read-only. ``search_runbook`` is in-process local
retrieval over the repository's real Markdown documents.
"""
from __future__ import annotations

import logging
import os
from functools import lru_cache
from typing import Any

from fastmcp import FastMCP

from edap.env import load_env
from edap.rag.service import search_runbook as rag_search
from edap.toolclient import ToolServiceClient

logger = logging.getLogger("edap.mcp_server")

mcp = FastMCP(
    "edap-tools",
    instructions=(
        "Read-only tools for diagnosing Kubernetes/LLM-serving incidents. "
        "Use query_metrics for PromQL, k8s_describe/k8s_logs/k8s_events for "
        "cluster evidence, search_runbook for the runbook corpus, and "
        "calculate_capacity for capacity planning. Every conclusion must cite "
        "the tool results; never invent values or runbook content."
    ),
)


@lru_cache(maxsize=1)
def _client() -> ToolServiceClient:
    return ToolServiceClient.from_env()


@mcp.tool
def query_metrics(query: str, time: str | None = None) -> dict[str, Any]:
    """Run an instant PromQL query against the cluster Prometheus.

    Args:
        query: PromQL expression, for example
            `sum by (phase) (kube_pod_status_phase{namespace="faults"})`.
        time: Optional RFC3339 instant; empty means now.
    """
    return _client().query_metrics(query, time)


@mcp.tool
def k8s_describe(kind: str, namespace: str, name: str) -> dict[str, Any]:
    """Describe one Kubernetes object read-only and return its recent events.

    Args:
        kind: pod | node | pvc | deployment | service.
        namespace: Namespace, or empty for a cluster-scoped node.
        name: Object name.
    """
    return _client().describe_k8s(kind, namespace, name)


@mcp.tool
def k8s_logs(
    namespace: str, pod: str, container: str = "", tail_lines: int = 100
) -> dict[str, Any]:
    """Fetch the tail of one pod container's logs (read-only, max 1000 lines)."""
    return _client().get_pod_logs(namespace, pod, container, tail_lines)


@mcp.tool
def k8s_events(
    namespace: str, kind: str = "", name: str = "", limit: int = 20
) -> dict[str, Any]:
    """List recent Kubernetes events for an object in one namespace."""
    return _client().list_k8s_events(namespace, kind, name, limit)


@mcp.tool
def search_runbook(
    query: str, top_k: int = 5, category: str | None = None
) -> dict[str, Any]:
    """Search the real EDAP runbook/benchmark corpus and return citable chunks.

    Args:
        query: Incident symptoms plus keywords, e.g.
            "Pod Pending Insufficient cpu FailedScheduling".
        top_k: Number of chunks to return (1..10).
        category: Optional corpus filter:
            kubernetes | kafka | vllm | operations | reports | docs.
    """
    return rag_search(query, top_k=top_k, category=category)


@mcp.tool
def calculate_capacity(
    target_qps: float,
    tokens_per_request: float,
    per_replica_tokens_per_second: float,
    headroom_percent: float = 0.0,
    current_replicas: int = 0,
    kv_cache_gb_needed: float = 0.0,
    kv_cache_gb_per_replica: float = 0.0,
) -> dict[str, Any]:
    """Compute a deterministic replica recommendation.

    The per-replica throughput must come from a benchmark/runbook, not from a
    guess. Returns the recommended replicas and the formula used as evidence.
    """
    return _client().calculate_capacity(
        target_qps=target_qps,
        tokens_per_request=tokens_per_request,
        per_replica_tokens_per_second=per_replica_tokens_per_second,
        headroom_percent=headroom_percent,
        current_replicas=current_replicas,
        kv_cache_gb_needed=kv_cache_gb_needed,
        kv_cache_gb_per_replica=kv_cache_gb_per_replica,
    )


def main() -> None:
    load_env()
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
    transport = os.getenv("MCP_TRANSPORT", "http").lower()
    if transport == "stdio":
        mcp.run(transport="stdio")
        return
    host = os.getenv("MCP_HOST", "0.0.0.0")
    port = int(os.getenv("MCP_PORT", "18065"))
    logger.info("starting MCP server on %s:%s (transport=http)", host, port)
    # FastMCP exposes the Streamable HTTP endpoint at /mcp by default.
    mcp.run(transport="http", host=host, port=port)


if __name__ == "__main__":
    main()
