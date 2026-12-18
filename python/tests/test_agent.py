"""Agent graph tests with a deterministic fake LLM (no network needed)."""
from __future__ import annotations

from typing import Any

import pytest
from langchain_core.messages import AIMessage
from pydantic import ValidationError

from edap.agent import (
    DiagnosisAgent,
    GuardrailConfig,
    content_to_text,
    render_tool_result,
    render_transcript,
)
from edap.schemas import Diagnosis, Evidence, ProposedAction


class FakeTool:
    def __init__(self, name: str = "query_metrics", result: Any = "Pending=4") -> None:
        self.name = name
        self.description = "fake tool"
        self.result = result

    async def ainvoke(self, _args: dict[str, Any]) -> Any:
        if self.name == "failing_tool":
            raise RuntimeError("prometheus unavailable")
        return self.result


class FakeBoundModel:
    def __init__(self, calls: list[dict[str, Any] | None]) -> None:
        self.calls = calls
        self.index = 0
        self.seen_messages: list[list[Any]] = []

    async def ainvoke(self, messages: list[Any], **_kwargs: Any) -> AIMessage:
        self.seen_messages.append(list(messages))
        if self.index < len(self.calls) and self.calls[self.index] is not None:
            tool_call = self.calls[self.index]
            self.index += 1
            return AIMessage(content="", tool_calls=[tool_call])
        self.index += 1
        return AIMessage(content="Evidence complete.")


class FakeStructured:
    def __init__(self, diagnosis: Diagnosis) -> None:
        self.diagnosis = diagnosis
        self.prompts: list[list[Any]] = []

    async def ainvoke(self, messages: list[Any], **_kwargs: Any) -> Diagnosis:
        self.prompts.append(list(messages))
        return self.diagnosis


class FakeLLM:
    def __init__(
        self,
        calls: list[dict[str, Any] | None],
        diagnosis: Diagnosis,
    ) -> None:
        self.calls = calls
        self.bound: FakeBoundModel | None = None
        self.structured = FakeStructured(diagnosis)
        self.bound_tool_names: list[str] = []

    def bind_tools(self, tools: list[Any]) -> FakeBoundModel:
        self.bound_tool_names = [tool.name for tool in tools]
        self.bound = FakeBoundModel(self.calls)
        return self.bound

    def with_structured_output(self, _schema: type[Diagnosis]) -> FakeStructured:
        return self.structured


def empty_actions_diagnosis() -> Diagnosis:
    return Diagnosis(
        status="diagnosed",
        root_cause="Node 1 has insufficient CPU",
        confidence=0.9,
        evidence=[Evidence(source="query_metrics: kube_pod_status_phase", detail="phase=Pending")],
        actions=[],
        requires_approval=False,
        summary="pending pod",
    )


def test_render_tool_result_flattens_mcp_content():
    blocks = [{"type": "text", "text": "hello"}, {"type": "text", "text": "world"}]
    assert render_tool_result(blocks) == "hello\nworld"
    assert render_tool_result({"a": 1}) == '{"a": 1}'


def test_render_tool_result_truncates():
    text = render_tool_result("x" * 100, limit=10)
    assert text.startswith("x" * 10)
    assert "truncated" in text


def test_render_transcript_includes_tool_arguments_and_results():
    from langchain_core.messages import HumanMessage, ToolMessage

    messages = [
        HumanMessage(content="incident"),
        AIMessage(
            content="",
            tool_calls=[{"name": "query_metrics", "args": {"query": "up"}, "id": "c1"}],
        ),
        ToolMessage(content="Pending=4", name="query_metrics", tool_call_id="c1"),
    ]
    text = render_transcript(messages)
    assert "[tool-call] query_metrics" in text
    assert '{"query": "up"}' in text
    assert "[tool-result:query_metrics] Pending=4" in text


def test_diagnosed_requires_evidence():
    with pytest.raises(ValidationError):
        Diagnosis(
            status="diagnosed",
            root_cause="cpu",
            confidence=0.5,
            evidence=[],
        )


@pytest.mark.asyncio()
async def test_agent_runs_tool_loop_and_returns_structured_diagnosis():
    call = {
        "name": "query_metrics",
        "args": {"query": "kube_pod_status_phase"},
        "id": "call-1",
        "type": "tool_call",
    }
    diagnosis = Diagnosis(
        status="diagnosed",
        root_cause="Node 1 has insufficient CPU",
        confidence=0.9,
        evidence=[Evidence(source="query_metrics", detail="Pending=4")],
        actions=[ProposedAction(action="add a node", requires_approval=False)],
        requires_approval=False,
        summary="pending pod",
    )
    llm = FakeLLM([call, None], diagnosis)
    agent = DiagnosisAgent(
        llm,  # type: ignore[arg-type]
        [FakeTool()],
        GuardrailConfig(enabled=True, max_steps=4),
    )

    result = await agent.diagnose({"incident_id": "inc-1", "type": "pod_pending"})

    assert llm.bound_tool_names == ["query_metrics"]
    assert result.tool_log == [
        {"step": 1, "tool": "query_metrics", "args": {"query": "kube_pod_status_phase"}, "ok": True, "result_chars": 9}
    ]
    assert result.step_count == 2
    assert result.diagnosis.root_cause == "Node 1 has insufficient CPU"
    # Guardrails force every proposed action to require approval, even if the model said False.
    assert result.diagnosis.actions[0].requires_approval is True
    assert result.diagnosis.requires_approval is True
    # The finalizer saw the real tool output in its transcript prompt.
    assert "Pending=4" in llm.structured.prompts[0][1].content


@pytest.mark.asyncio()
async def test_guardrail_allowlist_filters_tools():
    call = {
        "name": "query_metrics",
        "args": {},
        "id": "call-1",
        "type": "tool_call",
    }
    llm = FakeLLM([call, None], empty_actions_diagnosis())
    agent = DiagnosisAgent(
        llm,  # type: ignore[arg-type]
        [FakeTool(), FakeTool(name="k8s_describe")],
        GuardrailConfig(enabled=True, allowed_tools=frozenset({"k8s_describe"})),
    )
    assert llm.bound_tool_names == ["k8s_describe"]
    result = await agent.diagnose({"type": "pod_pending"})
    # The model tried to call a tool that was filtered out; it becomes an error ToolMessage.
    assert result.tool_log[0]["ok"] is False
    assert result.tool_log[0]["tool"] == "query_metrics"


@pytest.mark.asyncio()
async def test_rag_disabled_removes_search_runbook():
    llm = FakeLLM([None], empty_actions_diagnosis())
    agent = DiagnosisAgent(
        llm,  # type: ignore[arg-type]
        [FakeTool(), FakeTool(name="search_runbook")],
        GuardrailConfig(enabled=True, rag_enabled=False),
    )
    assert llm.bound_tool_names == ["query_metrics"]
    result = await agent.diagnose({"type": "pod_pending"})
    assert result.diagnosis.status == "diagnosed"
    # The agent was told RAG is unavailable so it does not invent citations.
    assert "runbook search tool is unavailable" in str(result.messages[0].content)


@pytest.mark.asyncio()
async def test_guardrails_off_keeps_all_tools_and_model_approval():
    llm = FakeLLM([None], empty_actions_diagnosis())
    agent = DiagnosisAgent(
        llm,  # type: ignore[arg-type]
        [FakeTool(), FakeTool(name="other_tool")],
        GuardrailConfig(enabled=False),
    )
    assert llm.bound_tool_names == ["query_metrics", "other_tool"]
    result = await agent.diagnose({"type": "pod_pending"})
    assert result.diagnosis.requires_approval is False


@pytest.mark.asyncio()
async def test_step_budget_routes_to_finalize():
    # Every agent turn asks for another tool call; max_steps=2 must stop the loop.
    call = {"name": "query_metrics", "args": {}, "id": "call-x", "type": "tool_call"}
    llm = FakeLLM([call, call, call, call, call], empty_actions_diagnosis())
    agent = DiagnosisAgent(
        llm,  # type: ignore[arg-type]
        [FakeTool()],
        GuardrailConfig(enabled=True, max_steps=2),
    )
    result = await agent.diagnose({"type": "pod_pending"})
    # step 1 -> tool call; step 2 -> tool call requested but budget exhausted -> finalize
    assert result.step_count == 2
    assert len(result.tool_log) == 1
    assert result.diagnosis.status == "diagnosed"


@pytest.mark.asyncio()
async def test_failing_tool_is_reported_to_model():
    failing = FakeTool(name="failing_tool")
    call = {"name": "failing_tool", "args": {}, "id": "call-f", "type": "tool_call"}
    llm = FakeLLM([call, None], empty_actions_diagnosis())
    agent = DiagnosisAgent(
        llm,  # type: ignore[arg-type]
        [failing],
        GuardrailConfig(enabled=True, allowed_tools=frozenset({"failing_tool"})),
    )
    result = await agent.diagnose({"type": "pod_pending"})
    assert result.tool_log[0]["ok"] is False
    assert "Tool failing_tool failed" in content_to_text(result.messages[3].content)
