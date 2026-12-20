"""Live MCP hardening smoke test: auth, tools, resources, prompts, adapter.

Runs against a real FastMCP server (default ``http://127.0.0.1:18069/mcp``) and
verifies, with the official ``mcp`` Python client over Streamable HTTP:

* raw HTTP auth behaviour when ``MCP_AUTH_TOKEN`` is set: unauthenticated
  initialize / tools/list / tools/call / resources/list / resources/read /
  prompts/list / prompts/get and GET /mcp are rejected with 401; wrong token
  and non-Bearer schemes are rejected; the valid token is accepted;
* initialize + tools/list + search_runbook + validate_runbook_citations +
  calculate_capacity (gRPC) through the official client;
* resources/list + resources/read (runbooks index and a real runbook);
* prompts/list + prompts/get (triage_incident, capacity_review);
* the existing langchain-mcp-adapters path (``edap.agent.load_mcp_tools``)
  still lists and invokes tools, with the bearer header when a token is set;
* optionally sends a W3C ``traceparent`` per call via MCP ``_meta``.

The token is read from ``MCP_AUTH_TOKEN`` (never printed) or ``--token-file``.
Use ``scripts/mcp_start_auth_instance.ps1`` to start an auth-enabled instance.

Usage::

    .venv/Scripts/python.exe scripts/mcp_smoke.py --url http://127.0.0.1:18069/mcp
    .venv/Scripts/python.exe scripts/mcp_smoke.py --token-file logs/mcp/test-auth-token.txt

Writes ``eval/results/mcp-smoke-<UTC timestamp>.json`` and exits non-zero when
any required check fails. No token ever appears in the output or evidence.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "python" / "src"))

# Never route localhost through the Windows system proxy.
os.environ.setdefault("NO_PROXY", "127.0.0.1,localhost")
os.environ.setdefault("no_proxy", "127.0.0.1,localhost")

from edap.env import load_env  # noqa: E402

EXPECTED_TOOLS = {
    "query_metrics",
    "k8s_describe",
    "k8s_logs",
    "k8s_events",
    "search_runbook",
    "validate_runbook_citations",
    "rag_index_status",
    "calculate_capacity",
}
EXPECTED_PROMPTS = {"triage_incident", "capacity_review"}
JSON_HEADERS = {
    "Accept": "application/json, text/event-stream",
    "Content-Type": "application/json",
}
SEARCH_QUERY = "Pod Pending Insufficient cpu FailedScheduling"
RUNBOOK_URI = "edap://runbooks/kubernetes/pod-pending.md"


def _utc_stamp() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def _header(headers: dict[str, Any], name: str) -> str:
    for key, value in headers.items():
        if key.lower() == name.lower():
            return str(value)
    return ""


def _http(
    url: str,
    *,
    method: str = "POST",
    body: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    timeout: float = 20.0,
) -> tuple[int, dict[str, Any], str]:
    """Plain HTTP call that bypasses any system proxy."""
    data = json.dumps(body).encode("utf-8") if body is not None else None
    request = urllib.request.Request(
        url, data=data, method=method, headers=headers or {}
    )
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(request, timeout=timeout) as response:
            return (
                response.status,
                dict(response.headers.items()),
                response.read().decode("utf-8", "replace"),
            )
    except urllib.error.HTTPError as exc:
        return exc.code, dict(exc.headers.items()), exc.read().decode("utf-8", "replace")


def _rpc(method: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
    return {"jsonrpc": "2.0", "id": 1, "method": method, "params": params or {}}


def _resolve_token(args: argparse.Namespace) -> str | None:
    """Explicit --token-file wins; otherwise MCP_AUTH_TOKEN from the env/.env.

    An explicit token file must win because the repo-root .env can carry the
    shared instance's token while a test instance on :18069 uses its own.
    """
    if args.token_file:
        token = Path(args.token_file).read_text(encoding="utf-8").strip()
        return token or None
    return os.getenv("MCP_AUTH_TOKEN", "").strip() or None


def raw_auth_checks(url: str, token: str | None) -> dict[str, Any]:
    """Hit /mcp over raw HTTP to prove the 401/200 gate independently of the SDK."""
    checks: list[dict[str, Any]] = []

    def record(
        case: str,
        status: int,
        headers: dict[str, Any],
        *,
        expected: int | None,
        body: str = "",
    ) -> None:
        checks.append(
            {
                "case": case,
                "status": status,
                "expected": expected,
                "ok": status == expected if expected is not None else True,
                "www_authenticate": _header(headers, "www-authenticate"),
                "content_type": _header(headers, "content-type"),
                "body_excerpt": body[:160],
            }
        )

    requests = [
        ("initialize", _rpc("initialize", {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "clientInfo": {"name": "mcp-smoke", "version": "1.0"},
        })),
        ("tools/list", _rpc("tools/list")),
        ("tools/call", _rpc("tools/call", {
            "name": "search_runbook",
            "arguments": {"query": "pod pending", "top_k": 1},
        })),
        ("resources/list", _rpc("resources/list")),
        ("resources/read", _rpc("resources/read", {"uri": RUNBOOK_URI})),
        ("prompts/list", _rpc("prompts/list")),
        ("prompts/get", _rpc("prompts/get", {
            "name": "triage_incident", "arguments": {"alertname": "KubePodPending"},
        })),
    ]

    if token is None:
        # Auth disabled (local mode): initialize must go through to the MCP
        # handler, not be rejected with 401.
        status, headers, body = _http(url, body=requests[0][1], headers=JSON_HEADERS)
        record("auth-disabled:initialize(no Authorization header)", status, headers, expected=None, body=body)
        get_status, get_headers, get_body = _http(url, method="GET", headers={"Accept": "text/event-stream"})
        checks.append(
            {
                "case": "auth-disabled:GET /mcp(no Authorization header)",
                "status": get_status,
                "expected": None,
                "ok": get_status != 401,
                "www_authenticate": _header(get_headers, "www-authenticate"),
                "content_type": _header(get_headers, "content-type"),
                "body_excerpt": get_body[:160],
            }
        )
        return {"mode": "none", "checks": checks, "all_ok": all(c["ok"] for c in checks)}

    for name, payload in requests:
        status, headers, body = _http(url, body=payload, headers=JSON_HEADERS)
        record(f"no_header:{name}", status, headers, expected=401, body=body)
    get_status, get_headers, get_body = _http(url, method="GET", headers={"Accept": "text/event-stream"})
    record("no_header:GET /mcp", get_status, get_headers, expected=401, body=get_body)

    for name, payload in requests[:4]:
        status, headers, body = _http(
            url,
            body=payload,
            headers={**JSON_HEADERS, "Authorization": "Bearer wrong-token-not-valid"},
        )
        record(f"wrong_token:{name}", status, headers, expected=401, body=body)

    status, headers, body = _http(
        url,
        body=requests[0][1],
        headers={**JSON_HEADERS, "Authorization": f"Basic {token}"},
    )
    record("basic_scheme:initialize", status, headers, expected=401, body=body)
    status, headers, body = _http(
        url,
        body=requests[0][1],
        headers={**JSON_HEADERS, "Authorization": "Bearer"},
    )
    record("empty_bearer:initialize", status, headers, expected=401, body=body)

    status, headers, body = _http(
        url,
        body=requests[0][1],
        headers={**JSON_HEADERS, "Authorization": f"Bearer {token}"},
    )
    record("valid_token:initialize", status, headers, expected=200, body=body)
    status, headers, body = _http(
        url,
        body=_rpc("tools/list"),
        headers={**JSON_HEADERS, "Authorization": f"Bearer {token}"},
    )
    record("valid_token:tools/list(no session)", status, headers, expected=None, body=body)

    return {"mode": "bearer", "checks": checks, "all_ok": all(c["ok"] for c in checks)}


def _text_of(content: list[Any]) -> str:
    parts: list[str] = []
    for item in content:
        text = getattr(item, "text", None)
        if isinstance(text, str):
            parts.append(text)
    return "\n".join(parts)


def _messages_text(messages: list[Any]) -> str:
    return "\n".join(_text_of([getattr(message, "content", None)]) for message in messages)


async def official_client_checks(
    url: str, token: str | None, traceparent: str | None
) -> dict[str, Any]:
    """Official mcp Python client: initialize, tools, resources, prompts."""
    import httpx
    from mcp import ClientSession
    from mcp.client.streamable_http import streamable_http_client

    headers = {"Authorization": f"Bearer {token}"} if token else {}
    result: dict[str, Any] = {}

    async with httpx.AsyncClient(
        headers=headers,
        timeout=httpx.Timeout(30.0, connect=10.0),
        trust_env=False,
    ) as http_client:
        async with streamable_http_client(url, http_client=http_client) as (
            read_stream,
            write_stream,
            _get_session_id,
        ):
            async with ClientSession(read_stream, write_stream) as session:
                init = await session.initialize()
                result["initialize"] = {
                    "server_name": init.serverInfo.name,
                    "server_version": init.serverInfo.version,
                    "protocol_version": init.protocolVersion,
                    "capabilities": sorted(
                        key
                        for key, value in init.capabilities.model_dump().items()
                        if value is not None
                    ),
                    "ok": init.serverInfo.name == "edap-tools",
                }

                listed = await session.list_tools()
                tool_names = sorted(tool.name for tool in listed.tools)
                result["tools"] = {
                    "names": tool_names,
                    "count": len(tool_names),
                    "expected": sorted(EXPECTED_TOOLS),
                    "ok": set(tool_names) == EXPECTED_TOOLS,
                }

                search = await session.call_tool(
                    "search_runbook", {"query": SEARCH_QUERY, "top_k": 3}
                )
                structured = search.structuredContent or {}
                hits = structured.get("results") or []
                citations = [hit.get("citation") for hit in hits if hit.get("citation")]
                result["search_runbook"] = {
                    "is_error": bool(search.isError),
                    "count": structured.get("count"),
                    "citations": citations[:3],
                    "retrieval": structured.get("retrieval"),
                    "evidence_gate": structured.get("evidence_gate"),
                    "citations_valid": structured.get("citations_valid"),
                    "ok": (not search.isError)
                    and bool(citations)
                    and any("pod-pending.md" in c for c in citations),
                }
                citation = citations[0] if citations else (
                    "runbooks/kubernetes/pod-pending.md#Variant A: Insufficient CPU"
                )

                validation = await session.call_tool(
                    "validate_runbook_citations", {"citations": [citation]}
                )
                validate_structured = validation.structuredContent or {}
                result["validate_runbook_citations"] = {
                    "is_error": bool(validation.isError),
                    "citation": citation,
                    "checked": validate_structured.get("checked"),
                    "valid": validate_structured.get("valid"),
                    "all_valid": validate_structured.get("all_valid"),
                    "all_supported": validate_structured.get("all_supported"),
                    "ok": (not validation.isError)
                    and bool(validate_structured.get("all_valid")),
                }

                capacity_args = {
                    "target_qps": 50,
                    "tokens_per_request": 1000,
                    "per_replica_tokens_per_second": 4000,
                    "headroom_percent": 20,
                }
                if traceparent:
                    capacity = await session.call_tool(
                        "calculate_capacity",
                        capacity_args,
                        meta={"traceparent": traceparent},
                    )
                else:
                    capacity = await session.call_tool("calculate_capacity", capacity_args)
                capacity_structured = capacity.structuredContent or {}
                result["calculate_capacity"] = {
                    "is_error": bool(capacity.isError),
                    "recommended_replicas": capacity_structured.get("recommended_replicas"),
                    "required_tokens_per_second": capacity_structured.get(
                        "required_tokens_per_second"
                    ),
                    "traceparent_meta_sent": bool(traceparent),
                    "ok": (not capacity.isError)
                    and capacity_structured.get("recommended_replicas") == 15,
                }

                listed_resources = await session.list_resources()
                resource_uris = sorted(str(resource.uri) for resource in listed_resources.resources)
                read = await session.read_resource(RUNBOOK_URI)
                read_text = "".join(
                    getattr(content, "text", "") or "" for content in read.contents
                )
                read_mime = getattr(read.contents[0], "mimeType", None) if read.contents else None
                result["resources"] = {
                    "count": len(resource_uris),
                    "index_present": "edap://runbooks" in resource_uris,
                    "runbook_present": RUNBOOK_URI in resource_uris,
                    "sample_uris": resource_uris[:4],
                    "read_uri": RUNBOOK_URI,
                    "read_chars": len(read_text),
                    "read_mime_type": read_mime,
                    "read_has_heading": "Pod Pending" in read_text,
                    "read_has_evidence": "Insufficient" in read_text,
                    "ok": (
                        "edap://runbooks" in resource_uris
                        and RUNBOOK_URI in resource_uris
                        and len(read_text) > 200
                        and "Pod Pending" in read_text
                    ),
                }

                prompt_list = await session.list_prompts()
                prompt_names = sorted(prompt.name for prompt in prompt_list.prompts)
                triage = await session.get_prompt(
                    "triage_incident",
                    {"alertname": "KubePodPending", "namespace": "faults", "incident_id": "inc-smoke"},
                )
                triage_text = _messages_text(triage.messages)
                capacity_prompt = await session.get_prompt(
                    "capacity_review",
                    {"service": "vllm-serving", "target_qps": "50", "current_replicas": "3"},
                )
                capacity_text = _messages_text(capacity_prompt.messages)
                result["prompts"] = {
                    "names": prompt_names,
                    "triage": {
                        "message_count": len(triage.messages),
                        "has_alertname": "KubePodPending" in triage_text,
                        "has_approval_rule": "requires_approval=true" in triage_text,
                        "has_citation_rule": "file#section" in triage_text,
                        "chars": len(triage_text),
                    },
                    "capacity": {
                        "message_count": len(capacity_prompt.messages),
                        "has_capacity_formula": "calculate_capacity" in capacity_text,
                        "has_service": "vllm-serving" in capacity_text,
                        "chars": len(capacity_text),
                    },
                    "ok": (
                        EXPECTED_PROMPTS <= set(prompt_names)
                        and "KubePodPending" in triage_text
                        and "calculate_capacity" in capacity_text
                    ),
                }
    result["ok"] = bool(
        result.get("initialize", {}).get("ok")
        and result.get("tools", {}).get("ok")
        and result.get("search_runbook", {}).get("ok")
        and result.get("validate_runbook_citations", {}).get("ok")
        and result.get("calculate_capacity", {}).get("ok")
        and result.get("resources", {}).get("ok")
        and result.get("prompts", {}).get("ok")
    )
    return result


async def langchain_adapter_checks(url: str, token: str | None) -> dict[str, Any]:
    """The existing langchain-mcp-adapters path used by the agent."""
    from edap.agent import load_mcp_tools

    if token:
        os.environ["MCP_AUTH_TOKEN"] = token
    else:
        os.environ.pop("MCP_AUTH_TOKEN", None)
    try:
        tools = await load_mcp_tools(url)
    except Exception as exc:  # noqa: BLE001 - reported as evidence
        return {"ok": False, "error": f"{type(exc).__name__}: {exc}"[:400]}

    by_name = {tool.name: tool for tool in tools}
    result: dict[str, Any] = {
        "tool_names": sorted(by_name),
        "tool_count": len(by_name),
        "auth_header_enabled": bool(token),
    }
    try:
        search_result = await by_name["search_runbook"].ainvoke(
            {"query": SEARCH_QUERY, "top_k": 2}
        )
        search_text = str(search_result)
        result["search_runbook"] = {
            "ok": "pod-pending.md" in search_text,
            "has_citation": "runbooks/kubernetes/pod-pending.md" in search_text,
            "chars": len(search_text),
        }
        capacity_result = await by_name["calculate_capacity"].ainvoke(
            {
                "target_qps": 50,
                "tokens_per_request": 1000,
                "per_replica_tokens_per_second": 4000,
                "headroom_percent": 20,
            }
        )
        capacity_text = str(capacity_result)
        result["calculate_capacity"] = {
            "ok": "15" in capacity_text and "recommended_replicas" in capacity_text,
            "chars": len(capacity_text),
        }
        result["ok"] = bool(
            set(by_name) == EXPECTED_TOOLS
            and result["search_runbook"]["ok"]
            and result["calculate_capacity"]["ok"]
        )
    except Exception as exc:  # noqa: BLE001 - reported as evidence
        result["ok"] = False
        result["error"] = f"{type(exc).__name__}: {exc}"[:400]
    return result


def _resolve_url(args: argparse.Namespace) -> str:
    return args.url or os.getenv("MCP_URL") or "http://127.0.0.1:18069/mcp"


async def _run(args: argparse.Namespace) -> tuple[dict[str, Any], bool]:
    load_env()
    url = _resolve_url(args)
    token = _resolve_token(args)
    traceparent = args.traceparent.strip() if args.traceparent else None
    if args.expect_auth and token is None:
        raise SystemExit(
            "--expect-auth was given but no token was found (set MCP_AUTH_TOKEN or --token-file)"
        )

    evidence: dict[str, Any] = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "label": args.label or "mcp-smoke",
        "url": url,
        "auth_env": "MCP_AUTH_TOKEN",
        "auth_token_present": token is not None,
        "token_printed": False,
    }

    if not args.skip_raw:
        evidence["raw_auth"] = raw_auth_checks(url, token)

    if not args.skip_official:
        try:
            evidence["official_client"] = await official_client_checks(url, token, traceparent)
        except Exception as exc:  # noqa: BLE001 - reported as evidence
            evidence["official_client"] = {
                "ok": False,
                "error": f"{type(exc).__name__}: {exc}"[:600],
            }

    if not args.skip_langchain:
        evidence["langchain_adapter"] = await langchain_adapter_checks(url, token)

    required = []
    if "raw_auth" in evidence:
        required.append(bool(evidence["raw_auth"]["all_ok"]))
    if "official_client" in evidence:
        required.append(bool(evidence["official_client"].get("ok")))
    if "langchain_adapter" in evidence:
        required.append(bool(evidence["langchain_adapter"].get("ok")))
    ok = all(required) if required else False
    evidence["ok"] = ok
    return evidence, ok


def _print_summary(evidence: dict[str, Any]) -> None:
    print(f"MCP smoke: {evidence['url']}")
    print(f"auth: {'bearer (MCP_AUTH_TOKEN present)' if evidence['auth_token_present'] else 'disabled (no token)'}")
    raw = evidence.get("raw_auth")
    if raw:
        bad = [c["case"] for c in raw["checks"] if not c["ok"]]
        statuses: dict[str, list[int]] = {}
        for check in raw["checks"]:
            prefix = check["case"].split(":", 1)[0]
            statuses.setdefault(prefix, []).append(check["status"])
        print(f"raw_auth: mode={raw['mode']} checks={len(raw['checks'])} ok={raw['all_ok']} failures={bad}")
        print(f"raw_auth statuses: {json.dumps(statuses, sort_keys=True)}")
    official = evidence.get("official_client")
    if official:
        if "error" in official:
            print(f"official_client: FAILED {official['error']}")
        else:
            print(
                "official_client: tools={} resources={} prompts={} search={} validate={} capacity={}".format(
                    official["tools"]["ok"],
                    official["resources"]["ok"],
                    official["prompts"]["ok"],
                    official["search_runbook"]["ok"],
                    official["validate_runbook_citations"]["ok"],
                    official["calculate_capacity"]["ok"],
                )
            )
            print(
                "  citations={} read_chars={} resource_count={} prompt_chars={}/{}".format(
                    official["search_runbook"]["citations"][:1],
                    official["resources"]["read_chars"],
                    official["resources"]["count"],
                    official["prompts"]["triage"]["chars"],
                    official["prompts"]["capacity"]["chars"],
                )
            )
    adapter = evidence.get("langchain_adapter")
    if adapter:
        print(
            "langchain_adapter: ok={} tools={} search={} capacity={} error={}".format(
                adapter.get("ok"),
                adapter.get("tool_count"),
                adapter.get("search_runbook", {}).get("ok"),
                adapter.get("calculate_capacity", {}).get("ok"),
                adapter.get("error", ""),
            )
        )
    print(f"overall: {'PASS' if evidence['ok'] else 'FAIL'}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--url", default="", help="MCP Streamable HTTP URL (default: $MCP_URL or :18069/mcp)")
    parser.add_argument("--token-file", default="", help="read the bearer token from this file (never printed)")
    parser.add_argument("--traceparent", default="", help="optional W3C traceparent sent via MCP _meta on calculate_capacity")
    parser.add_argument("--label", default="mcp-smoke", help="label stored in the evidence JSON")
    parser.add_argument("--out", default="", help="evidence path (default: eval/results/mcp-smoke-<UTC>.json)")
    parser.add_argument("--expect-auth", action="store_true", help="fail if no token is available")
    parser.add_argument("--skip-raw", action="store_true", help="skip raw 401/200 HTTP checks")
    parser.add_argument("--skip-official", action="store_true", help="skip the official mcp client checks")
    parser.add_argument("--skip-langchain", action="store_true", help="skip the langchain-mcp-adapters checks")
    args = parser.parse_args()

    evidence, ok = asyncio.run(_run(args))
    out = Path(args.out) if args.out else ROOT / "eval" / "results" / f"mcp-smoke-{_utc_stamp()}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(evidence, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    _print_summary(evidence)
    print(f"evidence: {out}")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
