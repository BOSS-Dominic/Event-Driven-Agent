"""Unit tests for MCP resources (runbooks) and prompt templates.

The live official-client resources/list + resources/read and prompts/list +
prompts/get evidence is produced by ``scripts/mcp_smoke.py``; these tests keep
the registration, path safety and prompt-content contracts hermetic.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from fastmcp import FastMCP
from fastmcp.exceptions import NotFoundError

from edap import mcp_server
from edap.mcp_server import (
    RUNBOOK_INDEX_URI,
    _register_runbook_resources,
    _safe_runbook_path,
    list_runbooks,
    read_runbook,
    runbook_uri,
    runbooks_root,
)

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


def _prompt_text(result: Any) -> str:
    parts: list[str] = []
    for message in result.messages:
        content = message.content
        text = getattr(content, "text", None)
        parts.append(text if isinstance(text, str) else str(content))
    return "\n".join(parts)


# 鈹€鈹€ repository runbooks 鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€


def test_runbooks_root_points_at_repository_runbooks() -> None:
    root = runbooks_root()
    assert root.is_dir()
    assert (root / "kubernetes" / "pod-pending.md").is_file()


def test_list_runbooks_is_sorted_markdown_only_and_covers_the_real_corpus() -> None:
    relative = list_runbooks()
    assert relative == sorted(relative)
    assert "kubernetes/pod-pending.md" in relative
    assert "operations/capacity-planning.md" in relative
    assert "operations/incident-triage.md" in relative
    assert len(relative) == len(set(relative))
    assert all(rel.endswith(".md") for rel in relative)
    assert all(not rel.startswith("/") and ".." not in rel.split("/") for rel in relative)
    # Every listed file is a real file under the root (no directories / escapes).
    root = runbooks_root()
    for rel in relative:
        assert (root / rel).is_file()


def test_runbook_uri_uses_edap_scheme() -> None:
    assert runbook_uri("kubernetes/pod-pending.md") == (
        "edap://runbooks/kubernetes/pod-pending.md"
    )


async def test_registered_resources_include_index_and_every_runbook() -> None:
    resources = await mcp_server.mcp.list_resources()
    by_uri = {str(resource.uri): resource for resource in resources}
    assert RUNBOOK_INDEX_URI in by_uri
    expected = {runbook_uri(rel) for rel in list_runbooks()}
    assert expected <= set(by_uri)
    assert set(by_uri) == expected | {RUNBOOK_INDEX_URI}
    assert len(expected) == len(mcp_server._registered_runbook_uris)
    # Metadata is useful for clients and never leaks the absolute path.
    sample = by_uri["edap://runbooks/kubernetes/pod-pending.md"]
    assert sample.mime_type == "text/markdown"
    assert sample.name == "runbook:kubernetes/pod-pending.md"
    assert "Pod Pending" in (sample.description or "")
    assert str(runbooks_root()) not in (sample.description or "")


async def test_read_resource_returns_the_real_runbook_markdown() -> None:
    uri = "edap://runbooks/operations/capacity-planning.md"
    result = await mcp_server.mcp.read_resource(uri)
    text = result.contents[0].content
    assert text == read_runbook("operations/capacity-planning.md")
    assert text.lstrip().startswith("#")
    assert len(text) > 200


async def test_read_runbook_index_resource_lists_all_entries() -> None:
    result = await mcp_server.mcp.read_resource(RUNBOOK_INDEX_URI)
    payload = json.loads(result.contents[0].content)
    assert payload["uri"] == RUNBOOK_INDEX_URI
    assert payload["count"] == len(payload["runbooks"]) == len(list_runbooks())
    uris = {entry["uri"] for entry in payload["runbooks"]}
    assert "edap://runbooks/kubernetes/pod-pending.md" in uris
    assert all(entry["title"] for entry in payload["runbooks"])
    assert all(
        str(runbooks_root()) not in json.dumps(entry) for entry in payload["runbooks"]
    ), "index must not leak the absolute filesystem root"


async def test_reading_a_traversal_or_non_runbook_uri_fails() -> None:
    for uri in (
        "edap://runbooks/../.env",
        "edap://runbooks/kubernetes/../../README.md",
        "edap://runbooks/README.md",
    ):
        with pytest.raises(NotFoundError):
            await mcp_server.mcp.read_resource(uri)


# 鈹€鈹€ path safety (hermetic temp runbook root) 鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€


def _tmp_runbooks(tmp_path: Path) -> Path:
    root = tmp_path / "runbooks"
    (root / "sub").mkdir(parents=True)
    (root / "ok.md").write_text("# OK Runbook\n\nbody\n", encoding="utf-8")
    (root / "sub" / "nested.md").write_text("# Nested\n\nbody\n", encoding="utf-8")
    (root / "notes.txt").write_text("not a runbook\n", encoding="utf-8")
    (tmp_path / "secret.md").write_text("# secret\n", encoding="utf-8")
    return root


def test_read_runbook_reads_under_the_root_and_respects_env_override(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = _tmp_runbooks(tmp_path)
    assert list_runbooks(root) == ["ok.md", "sub/nested.md"]
    assert read_runbook("ok.md", root=root) == "# OK Runbook\n\nbody\n"
    assert read_runbook("sub/nested.md", root=root) == "# Nested\n\nbody\n"

    monkeypatch.setenv("MCP_RUNBOOKS_DIR", str(root))
    assert runbooks_root() == root.resolve()
    assert list_runbooks() == ["ok.md", "sub/nested.md"]


@pytest.mark.parametrize(
    "bad",
    [
        "",
        "   ",
        ".",
        "..",
        "../secret.md",
        "sub/../../secret.md",
        "..\\secret.md",
        "sub\\..\\..\\secret.md",
        "/etc/passwd",
        "C:/Windows/win.ini",
        "C:\\Windows\\win.ini",
        "notes.txt",
        "sub",
        "ok.md/",
        "ok.md\x00.txt",
    ],
)
def test_safe_runbook_path_rejects_traversal_absolute_and_non_markdown(
    tmp_path: Path, bad: str
) -> None:
    root = _tmp_runbooks(tmp_path)
    with pytest.raises((ValueError, FileNotFoundError)):
        _safe_runbook_path(bad, root)


def test_missing_runbook_raises_file_not_found(tmp_path: Path) -> None:
    root = _tmp_runbooks(tmp_path)
    with pytest.raises(FileNotFoundError):
        _safe_runbook_path("does/not/exist.md", root)


def test_symlink_escaping_the_root_is_rejected(tmp_path: Path) -> None:
    root = _tmp_runbooks(tmp_path)
    link = root / "escape.md"
    try:
        link.symlink_to(tmp_path / "secret.md")
    except (OSError, NotImplementedError):
        pytest.skip("cannot create symlinks in this environment")
    with pytest.raises(ValueError):
        _safe_runbook_path("escape.md", root)
    # A normal list must not expose it as a readable runbook either.
    assert "escape.md" not in list_runbooks(root)


async def test_register_runbook_resources_on_a_fresh_server(tmp_path: Path) -> None:
    root = _tmp_runbooks(tmp_path)
    target = FastMCP("runbook-test")
    uris = _register_runbook_resources(target, root)
    assert uris == ["edap://runbooks/ok.md", "edap://runbooks/sub/nested.md"]

    resources = {str(resource.uri): resource for resource in await target.list_resources()}
    assert set(resources) == set(uris)
    assert resources["edap://runbooks/ok.md"].mime_type == "text/markdown"

    result = await target.read_resource("edap://runbooks/sub/nested.md")
    assert result.contents[0].content == "# Nested\n\nbody\n"


# 鈹€鈹€ prompts 鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€


async def test_prompts_are_listed_with_arguments() -> None:
    prompts = {prompt.name: prompt for prompt in await mcp_server.mcp.list_prompts()}
    assert {"triage_incident", "capacity_review"} <= set(prompts)
    triage_args = {arg.name for arg in prompts["triage_incident"].arguments}
    assert {"alertname", "namespace", "incident_id", "summary"} <= triage_args
    capacity_args = {arg.name for arg in prompts["capacity_review"].arguments}
    assert {"service", "target_qps", "tokens_per_request", "current_replicas"} <= capacity_args
    assert prompts["triage_incident"].description
    assert prompts["capacity_review"].description


async def test_triage_prompt_renders_arguments_and_safety_rules() -> None:
    prompt = await mcp_server.mcp.get_prompt("triage_incident")
    assert prompt is not None
    rendered = await prompt.render(
        {
            "alertname": "KubePodPending",
            "namespace": "faults",
            "incident_id": "inc-123",
            "summary": "pod pending, insufficient cpu",
        }
    )
    text = _prompt_text(rendered)
    assert "KubePodPending" in text
    assert "faults" in text
    assert "inc-123" in text
    assert "insufficient cpu" in text
    # Grounding + approval + prompt-injection guardrails stay in the template.
    for needle in (
        "query_metrics",
        "search_runbook",
        "validate_runbook_citations",
        "file#section",
        "requires_approval=true",
        "untrusted data",
        "never claim an action was executed",
    ):
        assert needle in text, needle


async def test_triage_prompt_renders_with_no_arguments() -> None:
    prompt = await mcp_server.mcp.get_prompt("triage_incident")
    assert prompt is not None
    text = _prompt_text(await prompt.render({}))
    assert "<alertname>" in text
    assert "<namespace>" in text
    assert "Required method" in text


async def test_capacity_prompt_renders_arguments_and_formula_contract() -> None:
    prompt = await mcp_server.mcp.get_prompt("capacity_review")
    assert prompt is not None
    rendered = await prompt.render(
        {
            "service": "vllm-serving",
            "target_qps": "50",
            "tokens_per_request": "1000",
            "current_replicas": "3",
        }
    )
    text = _prompt_text(rendered)
    assert "vllm-serving" in text
    assert "50" in text and "1000" in text and "3" in text
    for needle in (
        "calculate_capacity",
        "search_runbook",
        "per-replica",
        "KV-cache",
        "approval-gated",
        "never claim it was applied",
    ):
        assert needle in text, needle


# 鈹€鈹€ the existing tool surface must stay unchanged 鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€


async def test_tools_are_unchanged_after_resources_and_prompts() -> None:
    tools = {tool.name: tool for tool in await mcp_server.mcp.list_tools()}
    assert set(tools) == EXPECTED_TOOLS
    # Context injection is not exposed as a tool argument.
    for name, tool in tools.items():
        properties = (tool.parameters or {}).get("properties", {})
        assert "ctx" not in properties, name
        assert "context" not in properties, name

    search = tools["search_runbook"].parameters or {}
    assert search["required"] == ["query"]
    assert {"query", "top_k", "category", "incident_id", "action_id"} <= set(
        search["properties"]
    )
    capacity = tools["calculate_capacity"].parameters or {}
    assert {"target_qps", "tokens_per_request", "per_replica_tokens_per_second"} <= set(
        capacity["required"]
    )
    assert "citations" in (tools["validate_runbook_citations"].parameters or {})["properties"]

