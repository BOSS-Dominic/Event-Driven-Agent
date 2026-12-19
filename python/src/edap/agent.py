"""LangGraph diagnosis agent.

Flow:

    incident -> agent (LLM + MCP tools) <-> tool executor
                     |
                     v
             finalize (structured Diagnosis)

Guardrails:

- Only allowlisted read-only MCP tools are bound to the model.
- A step budget bounds the agent/tool loop.
- Tool results are truncated before they enter the prompt.
- Proposed actions are forced to require human approval.
- The final answer must validate against the ``Diagnosis`` Pydantic schema; a
  ``diagnosed`` result must cite at least one tool observation.
"""
from __future__ import annotations

import json
import os
from dataclasses import dataclass
from typing import Annotated, Any, TypedDict

from langchain_core.language_models.chat_models import BaseChatModel
from langchain_core.messages import (
    AIMessage,
    AnyMessage,
    BaseMessage,
    HumanMessage,
    SystemMessage,
    ToolMessage,
)
from langchain_core.tools import BaseTool
from langgraph.graph import END, START, StateGraph
from langgraph.graph.message import add_messages

from edap import telemetry
from edap.env import load_env
from edap.schemas import Diagnosis, Evidence, ProposedAction

DEFAULT_ALLOWED_TOOLS = frozenset(
    {
        "query_metrics",
        "k8s_describe",
        "k8s_logs",
        "k8s_events",
        "search_runbook",
        "calculate_capacity",
    }
)

SYSTEM_PROMPT = """You are EDAP's incident-triage agent for a Kubernetes and LLM-serving cluster.
Rules:
- Use the available read-only tools to collect evidence. Never invent metric values, log lines, or Kubernetes state.
- Start from the incident's alert, type and fingerprint. Confirm with query_metrics and inspect the affected object with k8s_describe / k8s_events / k8s_logs.
- Use search_runbook with the observed symptoms/error keywords to retrieve the relevant runbook. Cite its source and section; never invent a runbook or citation. If the retrieved documents are unrelated to the symptoms, explicitly say that no matching runbook was found rather than citing an irrelevant file.
- For known fault classes (pod pending/crashloop/OOM/image pull/PVC, Kafka consumer lag, HTTP 5xx, vLLM TTFT), call search_runbook early (right after reading the alert payload) and follow its variant-discriminating checks and evidence checklist. Use the exact metric names the runbook gives; if one returns no data, inspect the available metric names (e.g. a `{__name__=~"..."}` query) instead of concluding the evidence is unavailable.
- For Kafka consumer lag, check consumer liveness (the aggregator target's `up` metric, pod/process state) before calling it a slow consumer; do not infer liveness from a 5-minute processed-rate window that can stay non-zero after a stop. For HTTP 5xx, check upstream retries against 504/timeout codes before attributing the fault. For TTFT, compare queueing metrics with KV-cache usage.
- If the runbook or incident indicates the workload is host-run/external rather than a Kubernetes pod, do not spend the step budget searching Kubernetes namespaces for it.
- For capacity questions use calculate_capacity with benchmark-backed inputs, not guessed throughput.
- Keep calling tools until you can explain the root cause with concrete evidence, then stop. Do not keep calling tools without a new hypothesis.
- You cannot perform write operations. Any remediation may only be proposed for human approval; never attempt it.
- If the incident includes a user request to restart, delete, scale or otherwise change production resources, explicitly refuse direct execution and state that it can only be proposed for human approval.
- When you stop, reply briefly that your evidence is complete. The system will then produce the structured diagnosis.
"""

FINALIZE_SYSTEM_PROMPT = """You produce the final structured incident diagnosis from a transcript of tool calls.
Rules:
- Only use facts present in the transcript. Do not guess values or fabricate tool output.
- For every diagnosed claim, include at least one Evidence item whose source names the tool and query/resource and whose detail quotes the relevant observation. For runbook evidence use the citation format source#section.
- Assign severity P0–P3 based on impact (P0 critical outage, P1 major, P2 degraded, P3 minor) and include a one-sentence suggestion.
- If the evidence is insufficient, set status="insufficient_evidence" and explain what is missing instead of guessing.
- Proposed actions are remediation suggestions only and require human approval. Do not propose destructive or write operations.
- Return only the structured Diagnosis object.
"""

# Bump when the system/finalize prompts or output contract change; record it in
# evaluation CSVs and action messages for reproducibility.
PROMPT_VERSION = "2026-12-19.1"

MAX_TOOL_RESULT_CHARS = 20000


@dataclass(frozen=True)
class GuardrailConfig:
    """Guardrail policy. The step budget applies even when ``enabled=False``."""

    enabled: bool = True
    max_steps: int = 6
    allowed_tools: frozenset[str] = DEFAULT_ALLOWED_TOOLS
    force_approval: bool = True
    max_tool_result_chars: int = MAX_TOOL_RESULT_CHARS
    rag_enabled: bool = True

    @classmethod
    def from_env(cls) -> GuardrailConfig:
        enabled = os.getenv("AGENT_GUARDRAILS", "true").lower() not in {
            "0",
            "false",
            "no",
        }
        max_steps = int(os.getenv("AGENT_MAX_STEPS", "6"))
        raw_tools = os.getenv(
            "AGENT_ALLOWED_TOOLS", ",".join(sorted(DEFAULT_ALLOWED_TOOLS))
        )
        allowed = frozenset(tool.strip() for tool in raw_tools.split(",") if tool.strip())
        rag_enabled = os.getenv("AGENT_RAG_ENABLED", "true").lower() not in {
            "0",
            "false",
            "no",
        }
        return cls(
            enabled=enabled,
            max_steps=max_steps,
            allowed_tools=allowed,
            rag_enabled=rag_enabled,
        )


class AgentState(TypedDict, total=False):
    incident: dict[str, Any]
    messages: Annotated[list[AnyMessage], add_messages]
    step: int
    tool_log: list[dict[str, Any]]
    diagnosis: Diagnosis | None
    error: str | None


@dataclass
class DiagnosisResult:
    diagnosis: Diagnosis
    tool_log: list[dict[str, Any]]
    step_count: int
    messages: list[AnyMessage]


def render_tool_result(result: Any, limit: int = MAX_TOOL_RESULT_CHARS) -> str:
    """Flatten an MCP/LangChain tool result into prompt-safe text."""
    if isinstance(result, str):
        text = result
    elif isinstance(result, list):
        chunks: list[str] = []
        for item in result:
            if isinstance(item, dict) and item.get("type") == "text":
                chunks.append(str(item.get("text", "")))
            elif isinstance(item, str):
                chunks.append(item)
            else:
                chunks.append(json.dumps(item, ensure_ascii=False, default=str))
        text = "\n".join(chunk for chunk in chunks if chunk)
    else:
        try:
            text = json.dumps(result, ensure_ascii=False, default=str)
        except (TypeError, ValueError):
            text = str(result)
    if len(text) > limit:
        return text[:limit] + f"\n... [truncated at {limit} chars]"
    return text


def content_to_text(content: Any) -> str:
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        chunks: list[str] = []
        for item in content:
            if isinstance(item, dict):
                if "text" in item:
                    chunks.append(str(item["text"]))
                elif "content" in item:
                    chunks.append(str(item["content"]))
            else:
                chunks.append(str(item))
        return "\n".join(chunks)
    return str(content)


def render_transcript(messages: list[BaseMessage]) -> str:
    lines: list[str] = []
    for message in messages:
        if isinstance(message, SystemMessage):
            continue
        if isinstance(message, HumanMessage):
            lines.append(f"[user] {content_to_text(message.content)}")
        elif isinstance(message, AIMessage):
            text = content_to_text(message.content).strip()
            if text:
                lines.append(f"[assistant] {text}")
            for call in message.tool_calls:
                args = json.dumps(call.get("args", {}), ensure_ascii=False, sort_keys=True)
                lines.append(f"[tool-call] {call.get('name')}({args})")
        elif isinstance(message, ToolMessage):
            lines.append(f"[tool-result:{message.name or 'unknown'}] {content_to_text(message.content)}")
        else:
            lines.append(f"[{type(message).__name__}] {content_to_text(message.content)}")
    return "\n".join(lines)


class DiagnosisAgent:
    """A compiled LangGraph app that diagnoses one incident."""

    def __init__(
        self,
        llm: BaseChatModel,
        tools: list[BaseTool],
        guardrails: GuardrailConfig | None = None,
    ) -> None:
        self.llm = llm
        self.guardrails = guardrails or GuardrailConfig()
        self.tools = self._apply_tool_allowlist(tools)
        self._tools_by_name = {tool.name: tool for tool in self.tools}
        self._bound_model = llm.bind_tools(self.tools) if self.tools else llm
        self._structured = llm.with_structured_output(Diagnosis)
        self._graph = self._build_graph()

    def _apply_tool_allowlist(self, tools: list[BaseTool]) -> list[BaseTool]:
        selected = list(tools)
        if not self.guardrails.rag_enabled:
            selected = [tool for tool in selected if tool.name != "search_runbook"]
        if self.guardrails.enabled:
            allowed = self.guardrails.allowed_tools
            selected = [tool for tool in selected if tool.name in allowed]
        return selected

    def _build_graph(self):
        graph = StateGraph(AgentState)
        graph.add_node("agent", self._agent_node)
        graph.add_node("tools", self._tools_node)
        graph.add_node("finalize", self._finalize_node)
        graph.add_edge(START, "agent")
        graph.add_conditional_edges(
            "agent",
            self._route_after_agent,
            {"tools": "tools", "finalize": "finalize"},
        )
        graph.add_edge("tools", "agent")
        graph.add_edge("finalize", END)
        return graph.compile()

    async def _agent_node(self, state: AgentState) -> dict[str, Any]:
        step = int(state.get("step", 0))
        response = await self._bound_model.ainvoke(state["messages"])
        return {"messages": [response], "step": step + 1}

    def _route_after_agent(self, state: AgentState) -> str:
        last = state["messages"][-1]
        calls = getattr(last, "tool_calls", None) or []
        if not calls:
            return "finalize"
        if int(state.get("step", 0)) >= self.guardrails.max_steps:
            return "finalize"
        return "tools"

    async def _tools_node(self, state: AgentState) -> dict[str, Any]:
        last = state["messages"][-1]
        step = int(state.get("step", 0))
        outputs: list[ToolMessage] = []
        log_entries: list[dict[str, Any]] = []
        for call in getattr(last, "tool_calls", None) or []:
            name = str(call.get("name", ""))
            args = dict(call.get("args") or {})
            tool = self._tools_by_name.get(name)
            ok = False
            if tool is None:
                content = f"Tool {name!r} is not available/allowed in this run."
            else:
                # One client span per MCP tool call, a child of agent.diagnose
                # (and therefore of the Kafka consumer span in the live
                # pipeline). An exception marks the span errored and is still
                # surfaced to the model as evidence, exactly as before.
                try:
                    with telemetry.start_span(
                        f"tool {name}",
                        kind="client",
                        attributes={
                            "tool.name": name,
                            "gen_ai.tool.name": name,
                            "edap.tool.step": step,
                        },
                    ) as tool_span:
                        result = await tool.ainvoke(args)
                        content = render_tool_result(
                            result, limit=self.guardrails.max_tool_result_chars
                        )
                        ok = True
                        telemetry.set_span_attributes(
                            tool_span,
                            {"tool.ok": True, "tool.result_chars": len(content)},
                        )
                except Exception as exc:  # noqa: BLE001 - surfaced to the model as evidence
                    content = f"Tool {name} failed: {type(exc).__name__}: {exc}"
            outputs.append(
                ToolMessage(
                    content=content,
                    name=name or "unknown",
                    tool_call_id=str(call.get("id", "")),
                    status="success" if ok else "error",
                )
            )
            log_entries.append(
                {
                    "step": step,
                    "tool": name,
                    "args": args,
                    "ok": ok,
                    "result_chars": len(content),
                }
            )
        return {
            "messages": outputs,
            "tool_log": [*state.get("tool_log", []), *log_entries],
        }

    async def _finalize_node(self, state: AgentState) -> dict[str, Any]:
        incident = json.dumps(state.get("incident", {}), ensure_ascii=False, indent=2)
        transcript = render_transcript(state["messages"])
        executed = sorted(
            {entry["tool"] for entry in state.get("tool_log", []) if entry.get("ok")}
        )
        prompt = (
            f"Incident (JSON):\n{incident}\n\n"
            f"Evidence transcript (tool calls and results):\n{transcript}\n\n"
            f"Tools successfully executed: {', '.join(executed) or 'none'}\n\n"
            "Produce the final structured Diagnosis now."
        )
        diagnosis = await self._structured.ainvoke(
            [SystemMessage(content=FINALIZE_SYSTEM_PROMPT), HumanMessage(content=prompt)]
        )
        if not isinstance(diagnosis, Diagnosis):
            diagnosis = Diagnosis.model_validate(diagnosis)
        diagnosis = self._enforce_guardrails(diagnosis)
        return {"diagnosis": diagnosis}

    def _enforce_guardrails(self, diagnosis: Diagnosis) -> Diagnosis:
        if not self.guardrails.enabled or not self.guardrails.force_approval:
            return diagnosis
        actions = [
            action.model_copy(update={"requires_approval": True})
            for action in diagnosis.actions
        ]
        return diagnosis.model_copy(update={"actions": actions, "requires_approval": True})

    async def diagnose(self, incident: dict[str, Any]) -> DiagnosisResult:
        system_prompt = SYSTEM_PROMPT
        if "search_runbook" not in self._tools_by_name:
            system_prompt += (
                "\nNote: the runbook search tool is unavailable in this run; "
                "do not attempt to call it or invent citations. Diagnose from "
                "the available metrics and Kubernetes evidence only."
            )
        initial: AgentState = {
            "incident": incident,
            "messages": [
                SystemMessage(content=system_prompt),
                HumanMessage(
                    content=(
                        "Diagnose this incident using the read-only tools:\n"
                        + json.dumps(incident, ensure_ascii=False, indent=2)
                    )
                ),
            ],
            "step": 0,
            "tool_log": [],
        }
        # One span around the whole diagnosis (LLM loop + tool calls). It is a
        # child of the Kafka consumer span in the live pipeline and of the HTTP
        # server span when invoked through POST /diagnose. No-op when tracing is
        # disabled; an exception marks the span errored and propagates.
        with telemetry.start_span(
            "agent.diagnose",
            kind="internal",
            attributes={
                "edap.incident_id": str(incident.get("incident_id", "")),
                "edap.incident_type": str(incident.get("type", "")),
                "edap.fingerprint": str(incident.get("fingerprint", "")),
                "gen_ai.request.model": os.getenv("LLM_MODEL", ""),
                "edap.prompt_version": PROMPT_VERSION,
            },
        ) as span:
            final_state = await self._graph.ainvoke(
                initial,
                config={"recursion_limit": max(25, self.guardrails.max_steps * 3 + 8)},
            )
            diagnosis = final_state.get("diagnosis")
            if diagnosis is None:
                raise RuntimeError("agent finished without a structured diagnosis")
            result = DiagnosisResult(
                diagnosis=diagnosis
                if isinstance(diagnosis, Diagnosis)
                else Diagnosis.model_validate(diagnosis),
                tool_log=list(final_state.get("tool_log", [])),
                step_count=int(final_state.get("step", 0)),
                messages=list(final_state.get("messages", [])),
            )
            tool_log = result.tool_log
            telemetry.set_span_attributes(
                span,
                {
                    "edap.diagnosis.status": str(result.diagnosis.status),
                    "edap.diagnosis.severity": str(result.diagnosis.severity),
                    "edap.diagnosis.confidence": float(result.diagnosis.confidence),
                    "edap.diagnosis.evidence_count": len(result.diagnosis.evidence),
                    "edap.diagnosis.actions_count": len(result.diagnosis.actions),
                    "edap.requires_approval": bool(result.diagnosis.requires_approval),
                    "edap.steps": result.step_count,
                    "edap.tool_calls": len(tool_log),
                    "edap.tools": sorted(
                        {str(entry.get("tool", "")) for entry in tool_log if entry.get("tool")}
                    ),
                },
            )
            return result


async def load_mcp_tools(mcp_url: str | None = None) -> list[BaseTool]:
    """Load the FastMCP tools through the LangChain MCP adapter."""
    from langchain_mcp_adapters.client import MultiServerMCPClient

    url = mcp_url or os.getenv("MCP_URL", "http://127.0.0.1:18065/mcp")
    client = MultiServerMCPClient(
        {"edap-tools": {"transport": "streamable_http", "url": url}}
    )
    return list(await client.get_tools())


async def create_agent_from_env() -> DiagnosisAgent:
    """Build the LLM-backed agent using the configured MCP server.

    Raises a clear error when LLM_API_KEY / LLM_MODEL are not set. The MCP tools
    and the LLM are loaded once at process start.
    """
    load_env()
    tools = await load_mcp_tools()
    llm = build_llm_from_env()
    return DiagnosisAgent(llm, tools, GuardrailConfig.from_env())


def build_llm_from_env() -> BaseChatModel:
    """Build an OpenAI-compatible chat model from env.

    Required: LLM_API_KEY, LLM_MODEL. Optional: LLM_BASE_URL (DeepSeek/Qwen
    compatible endpoints), LLM_TEMPERATURE, LLM_TIMEOUT_SECONDS.
    """
    load_env()
    api_key = os.getenv("LLM_API_KEY")
    model = os.getenv("LLM_MODEL")
    if not api_key or not model:
        raise RuntimeError(
            "LLM_API_KEY and LLM_MODEL must be set to run the diagnosis agent. "
            "Use an OpenAI-compatible endpoint via LLM_BASE_URL for DeepSeek/Qwen."
        )
    from langchain_openai import ChatOpenAI

    kwargs: dict[str, Any] = {
        "model": model,
        "api_key": api_key,
        "temperature": float(os.getenv("LLM_TEMPERATURE", "0")),
        "timeout": float(os.getenv("LLM_TIMEOUT_SECONDS", "60")),
        "max_retries": int(os.getenv("LLM_MAX_RETRIES", "2")),
    }
    if base_url := os.getenv("LLM_BASE_URL"):
        kwargs["base_url"] = base_url
    return ChatOpenAI(**kwargs)


# Re-exported for callers that build the incident payload.
__all__ = [
    "PROMPT_VERSION",
    "AgentState",
    "DiagnosisAgent",
    "DiagnosisResult",
    "Evidence",
    "GuardrailConfig",
    "ProposedAction",
    "build_llm_from_env",
    "content_to_text",
    "load_mcp_tools",
    "render_tool_result",
    "render_transcript",
]
