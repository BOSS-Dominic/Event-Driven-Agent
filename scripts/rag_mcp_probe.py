"""Probe a live FastMCP server: tools, search_runbook citations, index freshness.

Used by ``scripts/reindex_rag.ps1`` after a rebuild/restart and by operators to
verify which index the live MCP server is actually serving. Read-only: it calls
``search_runbook`` and (when exposed) ``rag_index_status``; it never restarts
anything or writes inside the repo.

Run with the project venv:

    .venv/Scripts/python.exe scripts/rag_mcp_probe.py --port 18065
    .venv/Scripts/python.exe scripts/rag_mcp_probe.py --port 18065 --json
"""
from __future__ import annotations

import argparse
import asyncio
import json
import time
from typing import Any

DEFAULT_CHECKS: list[tuple[str, str, str]] = [
    ("pod-pending", "Pod Pending Insufficient cpu FailedScheduling", "runbooks/kubernetes/pod-pending.md"),
    (
        "platform-dlq",
        "PlatformAggregatorDLQGrowth aggregator dead letter poison raw_events",
        "runbooks/operations/platform-aggregator-dlq-growth.md",
    ),
    (
        "platform-gateway",
        "PlatformGatewayWebhook5xx gateway webhook 5xx",
        "runbooks/operations/platform-gateway-webhook-5xx.md",
    ),
    (
        "platform-consumer-down",
        "PlatformAgentExecutorConsumerDown agent executor consumer down",
        "runbooks/operations/platform-agent-executor-consumer-down.md",
    ),
]

REQUIRED_TOOLS = {"search_runbook"}


def _payload(result: Any) -> dict[str, Any]:
    """Unwrap the LangChain MCP adapter result (list of text content blocks)."""
    text: str
    if isinstance(result, list):
        parts: list[str] = []
        for item in result:
            if isinstance(item, dict) and item.get("type") == "text":
                parts.append(str(item.get("text", "")))
            elif isinstance(item, str):
                parts.append(item)
            else:
                parts.append(json.dumps(item, ensure_ascii=False, default=str))
        text = "\n".join(part for part in parts if part)
    elif isinstance(result, str):
        text = result
    else:
        text = json.dumps(result, ensure_ascii=False, default=str)
    try:
        parsed = json.loads(text)
        if isinstance(parsed, dict):
            return parsed
    except (TypeError, ValueError):
        pass
    return {"raw": text}


async def probe(args: argparse.Namespace) -> dict[str, Any]:
    from langchain_mcp_adapters.client import MultiServerMCPClient

    from edap import mcp_auth
    from edap.env import load_env

    # A shared :18065 may run with bearer auth (MCP_AUTH_TOKEN in gitignored
    # .env); open local mode still works because no header is sent when unset.
    load_env()
    url = args.url or f"http://127.0.0.1:{args.port}/mcp"
    connection: dict[str, Any] = {"transport": "streamable_http", "url": url}
    headers = mcp_auth.bearer_header_from_env()
    if headers:
        connection["headers"] = headers
    client = MultiServerMCPClient({"edap-tools": connection})
    tools = {tool.name: tool for tool in await client.get_tools()}
    report: dict[str, Any] = {
        "url": url,
        "tools": sorted(tools),
        "missing_required_tools": sorted(REQUIRED_TOOLS - set(tools)),
        "index_status": None,
        "index_status_error": None,
        "checks": [],
        "ok": True,
    }
    if "rag_index_status" in tools:
        try:
            report["index_status"] = _payload(await tools["rag_index_status"].ainvoke({}))
        except Exception as exc:  # noqa: BLE001 - reported, not fatal by itself
            report["index_status_error"] = f"{type(exc).__name__}: {exc}"
    if report["missing_required_tools"]:
        report["ok"] = False
    if report["index_status"]:
        status = report["index_status"]
        if status.get("status") != "ok":
            report["ok"] = False
        if status.get("corpus_chunks") != status.get("live_count"):
            report["ok"] = False
        if args.expect_chunks and status.get("live_count") != args.expect_chunks:
            report["ok"] = False

    for name, query, expected in DEFAULT_CHECKS:
        if args.skip_check and name in args.skip_check:
            continue
        started = time.perf_counter()
        raw = _payload(
            await tools["search_runbook"].ainvoke({"query": query, "top_k": args.top_k})
        )
        elapsed_ms = round((time.perf_counter() - started) * 1000.0, 1)
        citations = [entry.get("citation", "") for entry in raw.get("results", [])]
        sources = [entry.get("source", "") for entry in raw.get("results", [])]
        rank = None
        if expected in sources:
            rank = sources.index(expected) + 1
        report["checks"].append(
            {
                "name": name,
                "query": query,
                "top_k": args.top_k,
                "expected_source": expected,
                "expected_seen": expected in sources,
                "expected_rank": rank,
                "count": raw.get("count"),
                "citations": citations,
                "scores": [entry.get("score") for entry in raw.get("results", [])],
                "elapsed_ms": elapsed_ms,
                "gate": raw.get("evidence_gate"),
                "citations_valid": raw.get("citations_valid"),
            }
        )
        if expected not in sources:
            report["ok"] = False
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default=None, help="MCP streamable HTTP URL")
    parser.add_argument("--port", type=int, default=18065)
    parser.add_argument("--top-k", type=int, default=5)
    parser.add_argument("--expect-chunks", type=int, default=0)
    parser.add_argument("--skip-check", action="append", default=[])
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()

    report = asyncio.run(probe(args))
    if args.json:
        print(json.dumps(report, ensure_ascii=False, indent=2))
    else:
        print(f"MCP {report['url']}")
        print(f"tools: {', '.join(report['tools'])}")
        status = report["index_status"]
        if status:
            print(
                "index: status={} backend={} live={} corpus={} manifest={} stale={}".format(
                    status.get("status"),
                    status.get("backend"),
                    status.get("live_count"),
                    status.get("corpus_chunks"),
                    status.get("manifest_chunk_count"),
                    status.get("stale"),
                )
            )
        elif report["index_status_error"]:
            print(f"index: ERROR {report['index_status_error']}")
        for check in report["checks"]:
            flag = "OK " if check["expected_seen"] else "MISS"
            print(
                f"[{flag}] {check['name']}: expected {check['expected_source']} "
                f"rank={check['expected_rank']} ({check['elapsed_ms']} ms)"
            )
            for citation, score in zip(check["citations"], check["scores"]):
                print(f"    {citation}  ({score})")
        print("RESULT:", "PASS" if report["ok"] else "FAIL")
    raise SystemExit(0 if report["ok"] else 1)


if __name__ == "__main__":
    main()
