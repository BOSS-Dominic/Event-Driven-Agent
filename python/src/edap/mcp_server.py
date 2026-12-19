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
from edap.rag.health import stale_warning
from edap.rag.service import get_rag
from edap.rag.service import rag_index_status as rag_index_status_report
from edap.rag.service import search_runbook as rag_search
from edap.rag.service import validate_runbook_citations as rag_validate_citations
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
    query: str,
    top_k: int = 5,
    category: str | None = None,
    incident_id: str | None = None,
    action_id: str | None = None,
) -> dict[str, Any]:
    """Search the real EDAP runbook/benchmark corpus and return citable chunks.

    Args:
        query: Incident symptoms plus keywords, e.g.
            "Pod Pending Insufficient cpu FailedScheduling".
        top_k: Number of chunks to return (1..10).
        category: Optional corpus filter:
            kubernetes | kafka | vllm | operations | reports | docs.
        incident_id: Optional incident id recorded in the retrieval trace.
        action_id: Optional action id recorded in the retrieval trace.

    Returns the ranked chunks in ``results`` (each with ``citation`` =
    ``file#section``, ``score`` and, under hybrid retrieval, component scores)
    plus ``retrieval`` (backend/mode/latency/trace id), ``citations_valid`` /
    ``validation`` (citations checked against the real corpus headings) and
    ``evidence_gate`` (``ok`` or ``insufficient_evidence`` when the best dense
    score is below the configured threshold or nothing was retrieved).
    """
    return rag_search(
        query,
        top_k=top_k,
        category=category,
        incident_id=incident_id,
        action_id=action_id,
    )


@mcp.tool
def validate_runbook_citations(
    citations: list[str],
    quotes: list[str] | None = None,
    min_quote_overlap: float = 0.5,
) -> dict[str, Any]:
    """Validate runbook citations against the real corpus (read-only).

    Each citation must be ``file#section`` where the file exists in the corpus
    and the section resolves to a real Markdown heading (exact heading path, a
    path suffix, or a leaf heading). Optional ``quotes`` (same order) are
    checked for token overlap with the cited section: a citation whose evidence
    quote is not covered is reported ``supported=false``.

    Args:
        citations: Citations such as "runbooks/kubernetes/pod-pending.md#Variant A: Insufficient CPU".
        quotes: Optional evidence text per citation (same order), checked for
            token coverage by the cited section (default threshold 0.5).
        min_quote_overlap: Minimum fraction of quote content tokens that must
            appear in the cited section (0..1).
    """
    return rag_validate_citations(
        citations, quotes=quotes, min_quote_overlap=min_quote_overlap
    )


@mcp.tool
def rag_index_status() -> dict[str, Any]:
    """Report which runbook index the MCP server is serving and whether it is stale.

    Read-only freshness check: compares the current corpus chunk ids with
    chunks.jsonl, manifest.json and the live collection count, and includes the
    retrieval mode, hybrid configuration and query-embedding cache stats.
    ``status`` is ``ok``, ``stale``, ``empty`` or ``unavailable``; a non-ok
    status means an operator should run scripts/reindex_rag.ps1.
    """
    return rag_index_status_report()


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
    # Startup freshness check: warn loudly if the live index does not match the
    # corpus (e.g. an old build left behind after runbooks were added). Never
    # blocks startup; the same report is available from rag_index_status.
    try:
        status = get_rag().index_status()
        warning = stale_warning(status)
        if warning:
            logger.warning(warning)
        else:
            logger.info(
                "RAG index OK: %s chunks/%s sources, live=%s, mode=%s",
                status.get("corpus_chunks"),
                status.get("corpus_sources"),
                status.get("live_count"),
                (status.get("retrieval") or {}).get("mode"),
            )
    except Exception as exc:  # noqa: BLE001 - startup must not fail on health
        logger.warning("RAG index freshness check failed at startup: %s", exc)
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
