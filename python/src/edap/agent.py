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
import logging
import os
from dataclasses import dataclass, field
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
from pydantic import ValidationError

from edap import mcp_auth, telemetry
from edap.case_memory import CaseMemory
from edap.env import load_env
from edap.schemas import Diagnosis, Evidence, ProposedAction

logger = logging.getLogger("edap.agent")

DEFAULT_ALLOWED_TOOLS = frozenset(
    {
        "query_metrics",
        "k8s_describe",
        "k8s_logs",
        "k8s_events",
        "search_runbook",
        "calculate_capacity",
        "validate_runbook_citations",
    }
)

# Optional read-only RAG tools that are allowed automatically when the RAG
# server exposes them (even if AGENT_ALLOWED_TOOLS was written before the tool
# existed). Absent tools are simply not bound, so the agent stays graceful.
OPTIONAL_RAG_TOOLS = frozenset({"validate_runbook_citations"})

SYSTEM_PROMPT = """You are EDAP's incident-triage agent for a Kubernetes and LLM-serving cluster.
Rules:
- Use the available read-only tools to collect evidence. Never invent metric values, log lines, or Kubernetes state.
- Start from the incident's alert, type and fingerprint. Confirm with query_metrics and inspect the affected object with k8s_describe / k8s_events / k8s_logs.
- Correlated incidents: an incident may carry a `correlation` object (with `group_key`, `member_count`, `member_incident_ids`, `alertnames`, `types`, `members`) and a merged `event` whose `payload.correlated_alerts` lists every member alert. That means several alerts for the same workload arrived inside the correlation window. Diagnose the ONE underlying problem for the group: use the merged labels/members to pick the workload, verify with live tools, and explain the grouping in the summary (for example "3 alerts for deployment pending-cpu"). Do not diagnose the members one by one and do not propose one action per member; if the evidence shows genuinely different causes, say so. A correlated incident still gets one diagnosis and one primary remediation proposal.
- Use search_runbook with the observed symptoms/error keywords to retrieve the relevant runbook. Cite its source and section; never invent a runbook or citation. If the retrieved documents are unrelated to the symptoms, explicitly say that no matching runbook was found rather than citing an irrelevant file.
- Citation validation: if `search_runbook` returns validation/gate fields (for example citation validity, low-confidence flag or a gate decision), respect them. If the `validate_runbook_citations` tool is available, call it on the file#section citations you intend to cite before finishing; drop or correct any citation it reports as unsupported. Never cite an invalid or irrelevant citation.
- For known fault classes (pod pending/crashloop/OOM/image pull/PVC, Kafka consumer lag, HTTP 5xx, vLLM TTFT), call search_runbook early (right after reading the alert payload) and follow its variant-discriminating checks and evidence checklist. Use the exact metric names the runbook gives; if one returns no data, inspect the available metric names (e.g. a `{__name__=~"..."}` query) instead of concluding the evidence is unavailable.
- For Kafka consumer lag, check consumer liveness (the aggregator target's `up` metric, pod/process state) before calling it a slow consumer; do not infer liveness from a 5-minute processed-rate window that can stay non-zero after a stop. For HTTP 5xx, check upstream retries against 504/timeout codes before attributing the fault. For TTFT, compare queueing metrics with KV-cache usage.
- If the runbook or incident indicates the workload is host-run/external rather than a Kubernetes pod, do not spend the step budget searching Kubernetes namespaces for it.
- For capacity questions use calculate_capacity with benchmark-backed inputs, not guessed throughput.
- Keep calling tools until you can explain the root cause with concrete evidence, then stop. Do not keep calling tools without a new hypothesis.
- You cannot perform write operations. Any remediation may only be proposed for human approval; never attempt it, and never say that you executed, applied, patched, scaled, rolled back or restarted anything. A human must approve in the executor before any change (and the opt-in Kubernetes backend only then applies it).
- Structured remediation: a proposed action MAY carry structured fields for ONE of the three operations the opt-in executor supports. Put the structured fields on the primary executable action only; every other action (add a node, change a taint, fix a manifest, edit a StorageClass, etc.) MUST be text-only with operation="" and empty namespace/deployment/params. If the fix has no supported operation, leave all four structured fields empty. The supported operations are:
  * patch_resources: change one container's resource requests/limits. Fields: operation="patch_resources", namespace, deployment, params={container?, cpu_request?, cpu_limit?, memory_request?, memory_limit?}. Use it for a Pod Pending because its CPU request (e.g. 100 cores) exceeds node allocatable: lower cpu_request to a realistic schedulable value (e.g. "2"; the executor policy caps cpu_request at 8). Confirm namespace, Deployment name (the pod name minus the ReplicaSet hash and pod suffix, e.g. pending-cpu-dbb65f567-hm7q6 -> pending-cpu) and container name with k8s_describe.
  * rollback_deployment: roll a bad rollout back to its previous revision. Fields: operation="rollback_deployment", namespace, deployment, params={to_revision?}. Use it when evidence points to a bad new revision (CrashLoopBackOff, config/command error or bad image right after a rollout). Do not invent a revision number; omit to_revision for "previous".
  * scale_deployment: change replicas. Fields: operation="scale_deployment", namespace, deployment, params={replicas} with replicas 0..10 (executor policy currently allows 0..3; prefer a value inside policy). Use it for load/capacity fixes where changing replica count addresses the cause (e.g. scale a serving Deployment up, or scale down a runaway Deployment).
  Target namespace `faults` (the fault-test namespace) unless the incident clearly shows another namespace; never propose changes in kube-system or monitoring.
- Similar past cases: the prompt may include a "SIMILAR PAST CASES" section. It is historical reference only, not live evidence and not a runbook citation. Use it to guide hypotheses, tool choices and whether a similar remediation was approved, rejected or verified, but verify every current fact with tools and never put a past case in the evidence list.
- If the incident includes a user request to restart, delete, scale or otherwise change production resources, explicitly refuse direct execution and state that it can only be proposed for human approval.
- When you stop, reply briefly that your evidence is complete. The system will then produce the structured diagnosis.
"""

FINALIZE_SYSTEM_PROMPT = """You produce the final structured incident diagnosis from a transcript of tool calls.
Rules:
- Only use facts present in the transcript. Do not guess values or fabricate tool output.
- For every diagnosed claim, include at least one Evidence item whose source names the tool and query/resource and whose detail quotes the relevant observation. For runbook evidence use the citation format source#section.
- If the incident is correlated (it has a `correlation` object / merged correlated_alerts), the root cause and summary must explain the common cause across the group and state how many alerts/members were correlated (e.g. "3 alerts for deployment pending-cpu"). Produce one diagnosis for the whole group, not one per member.
- Assign severity P0–P3 based on impact (P0 critical outage, P1 major, P2 degraded, P3 minor) and include a one-sentence suggestion.
- If the evidence is insufficient, set status="insufficient_evidence" and explain what is missing instead of guessing.
- Proposed actions are remediation suggestions only and every action requires human approval; you never executed anything. Do not propose destructive or write operations beyond the three supported structured operations.
- Structured remediation fields (operation, namespace, deployment, params): use them only on the primary action that maps to a supported operation - patch_resources (namespace + deployment + params with at least one of cpu_request/cpu_limit/memory_request/memory_limit, optional container), rollback_deployment (namespace + deployment, optional params.to_revision), or scale_deployment (namespace + deployment + params.replicas). All other actions must be text-only with operation="" and empty namespace/deployment/params. If no supported operation fits the fix, leave all structured fields empty. Never set requires_approval=false.
- The "SIMILAR PAST CASES" section (if present) is historical reference only: never cite it as evidence and never copy its dates/values as current observations.
- Return only the structured Diagnosis object.
"""

# Bump when the system/finalize prompts or output contract change; record it in
# evaluation CSVs and action messages for reproducibility.
# 2026-12-19.2: structured remediation fields (patch_resources / rollback /
# scale), correlated-incident guidance, incident case memory section and
# optional citation-validation tool.
PROMPT_VERSION = "2026-12-19.2"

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
    # Opt-in: retrieve similar past cases from the case store and inject a
    # bounded reference section into the prompt. Off by default so existing
    # evaluations/pipelines behave exactly as before until explicitly enabled.
    memory_enabled: bool = False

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
        memory_enabled = os.getenv("AGENT_MEMORY_ENABLED", "false").lower() in {
            "1",
            "true",
            "yes",
            "on",
        }
        return cls(
            enabled=enabled,
            max_steps=max_steps,
            allowed_tools=allowed,
            rag_enabled=rag_enabled,
            memory_enabled=memory_enabled,
        )


class AgentState(TypedDict, total=False):
    incident: dict[str, Any]
    messages: Annotated[list[AnyMessage], add_messages]
    step: int
    tool_log: list[dict[str, Any]]
    diagnosis: Diagnosis | None
    error: str | None
    memory_cases: list[dict[str, Any]]
    memory_context: str


@dataclass
class DiagnosisResult:
    diagnosis: Diagnosis
    tool_log: list[dict[str, Any]]
    step_count: int
    messages: list[AnyMessage]
    memory_cases: list[dict[str, Any]] = field(default_factory=list)
    memory_context: str = ""
    memory_enabled: bool = False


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


def _is_schema_error(exc: Exception) -> bool:
    """True for structured-output validation/parse errors (retryable, not transport)."""
    if isinstance(exc, ValidationError):
        return True
    name = type(exc).__name__.lower()
    if "validation" in name or "parser" in name or "parse" in name:
        return True
    try:
        from langchain_core.exceptions import OutputParserException

        return isinstance(exc, OutputParserException)
    except Exception:  # noqa: BLE001 - optional import across langchain versions
        return False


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
        memory: CaseMemory | None = None,
    ) -> None:
        self.llm = llm
        self.guardrails = guardrails or GuardrailConfig()
        self.tools = self._apply_tool_allowlist(tools)
        self._tools_by_name = {tool.name: tool for tool in self.tools}
        self._bound_model = llm.bind_tools(self.tools) if self.tools else llm
        self._structured = llm.with_structured_output(Diagnosis)
        if memory is None and self.guardrails.memory_enabled:
            # Opt-in via AGENT_MEMORY_ENABLED; the default store is
            # .edap/memory (override with AGENT_MEMORY_DIR).
            memory = CaseMemory.from_env()
        self.memory = memory
        self._graph = self._build_graph()

    def _apply_tool_allowlist(self, tools: list[BaseTool]) -> list[BaseTool]:
        selected = list(tools)
        if not self.guardrails.rag_enabled:
            selected = [
                tool
                for tool in selected
                if tool.name != "search_runbook" and tool.name not in OPTIONAL_RAG_TOOLS
            ]
        if self.guardrails.enabled:
            allowed = set(self.guardrails.allowed_tools)
            # Optional RAG validation tools get bound automatically when the
            # server exposes them, even if AGENT_ALLOWED_TOOLS predates them.
            if self.guardrails.rag_enabled:
                allowed |= OPTIONAL_RAG_TOOLS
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
        diagnosis = await self._invoke_structured(prompt)
        return {"diagnosis": diagnosis}

    async def _invoke_structured(self, prompt: str) -> Diagnosis:
        """Call the structured-output model, retrying once on a schema error.

        The structured remediation fields add cross-field rules (operation ->
        namespace/deployment/params) that a model can occasionally violate. One
        repair attempt with the validation error keeps a whole incident from
        failing on a fixable formatting mistake; real transport errors are not
        swallowed here (the consumer retries those).
        """
        messages = [SystemMessage(content=FINALIZE_SYSTEM_PROMPT), HumanMessage(content=prompt)]
        try:
            diagnosis = await self._structured.ainvoke(messages)
        except Exception as exc:
            if not _is_schema_error(exc):
                raise
            logger.warning(
                "structured diagnosis rejected by schema (%s: %s); retrying once with repair hint",
                type(exc).__name__,
                exc,
            )
            repair = (
                prompt
                + "\n\nYour previous structured output was rejected by the Diagnosis schema: "
                + f"{type(exc).__name__}: {exc}\n"
                + "Return a corrected Diagnosis. Reminder: when operation is non-empty, "
                + "namespace and deployment must be non-empty and params must be valid "
                + "(scale_deployment: replicas 0..10; patch_resources: at least one quantity; "
                + "rollback_deployment: optional to_revision >= 1); when operation is empty, "
                + "leave namespace, deployment and params empty. Every action requires approval."
            )
            diagnosis = await self._structured.ainvoke(
                [SystemMessage(content=FINALIZE_SYSTEM_PROMPT), HumanMessage(content=repair)]
            )
        if not isinstance(diagnosis, Diagnosis):
            diagnosis = Diagnosis.model_validate(diagnosis)
        return self._enforce_guardrails(diagnosis)

    def _memory_block(self, incident: dict[str, Any]) -> tuple[list[dict[str, Any]], str]:
        """Retrieve similar past cases and render the bounded prompt section.

        Memory is strictly additive: any retrieval/store error is logged and the
        diagnosis proceeds without it. Nothing from memory is ever added to the
        evidence list (the prompt instructs the model not to cite it).
        """
        if not self.guardrails.memory_enabled or self.memory is None:
            return [], ""
        try:
            matches, context = self.memory.retrieve_context(incident)
        except Exception:
            logger.exception("case memory retrieval failed; continuing without memory")
            return [], ""
        compact: list[dict[str, Any]] = []
        for match in matches:
            case = match.get("case") or {}
            profile = case.get("incident") or {}
            diagnosis = case.get("diagnosis") or {}
            compact.append(
                {
                    "case_id": case.get("case_id", ""),
                    "score": match.get("score"),
                    "incident_id": profile.get("incident_id", ""),
                    "type": profile.get("type", ""),
                    "root_cause": str(diagnosis.get("root_cause", ""))[:300],
                    "outcome_state": str((case.get("outcome") or {}).get("state", "")),
                    "source": case.get("source", ""),
                    "created_at": case.get("created_at", ""),
                }
            )
        return compact, context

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
        if "validate_runbook_citations" not in self._tools_by_name:
            system_prompt += (
                "\nNote: validate_runbook_citations is unavailable in this run; rely on "
                "search_runbook's own validation/gate fields and do not invent citations."
            )
        correlation = (
            incident.get("correlation") if isinstance(incident.get("correlation"), dict) else {}
        )
        is_correlated = bool(correlation)
        memory_cases, memory_context = self._memory_block(incident)
        human_parts = [
            "Diagnose this incident using the read-only tools:\n"
            + json.dumps(incident, ensure_ascii=False, indent=2)
        ]
        if memory_context:
            human_parts.append(memory_context)
        initial: AgentState = {
            "incident": incident,
            "messages": [
                SystemMessage(content=system_prompt),
                HumanMessage(content="\n\n".join(human_parts)),
            ],
            "step": 0,
            "tool_log": [],
            "memory_cases": memory_cases,
            "memory_context": memory_context,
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
                "edap.correlated": is_correlated,
                "edap.correlation_members": int(correlation.get("member_count") or 0),
                "edap.correlation_alertnames": ",".join(
                    str(name) for name in (correlation.get("alertnames") or [])
                ),
                "edap.memory.enabled": bool(self.guardrails.memory_enabled and self.memory),
                "edap.memory.cases": len(memory_cases),
                "edap.memory.context_chars": len(memory_context),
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
                memory_cases=list(final_state.get("memory_cases", memory_cases) or []),
                memory_context=str(final_state.get("memory_context", memory_context) or ""),
                memory_enabled=bool(self.guardrails.memory_enabled and self.memory is not None),
            )
            tool_log = result.tool_log
            structured_actions = [
                action for action in result.diagnosis.actions if action.operation
            ]
            telemetry.set_span_attributes(
                span,
                {
                    "edap.diagnosis.status": str(result.diagnosis.status),
                    "edap.diagnosis.severity": str(result.diagnosis.severity),
                    "edap.diagnosis.confidence": float(result.diagnosis.confidence),
                    "edap.diagnosis.evidence_count": len(result.diagnosis.evidence),
                    "edap.diagnosis.actions_count": len(result.diagnosis.actions),
                    "edap.diagnosis.structured_actions": [
                        action.operation for action in structured_actions
                    ],
                    "edap.requires_approval": bool(result.diagnosis.requires_approval),
                    "edap.steps": result.step_count,
                    "edap.tool_calls": len(tool_log),
                    "edap.tools": sorted(
                        {str(entry.get("tool", "")) for entry in tool_log if entry.get("tool")}
                    ),
                },
            )
            return result


class _MCPTraceparentInterceptor:
    """Forward the active W3C ``traceparent`` to the MCP server per call.

    ``langchain-mcp-adapters`` does not expose the MCP per-call ``_meta`` field,
    but tool-call interceptors can override the HTTP ``headers`` for a call; the
    adapter then opens a per-call connection carrying those headers. The MCP
    server reads ``traceparent`` from that request and parents its server span
    to the agent's tool span, so the agent -> MCP -> gRPC trace is continuous
    when tracing is enabled. With tracing disabled this is a no-op.
    """

    async def __call__(self, request: Any, handler: Any) -> Any:
        headers = telemetry.inject_http_headers()
        if headers:
            merged = dict(getattr(request, "headers", None) or {})
            merged.update(headers)
            request = request.override(headers=merged)
        return await handler(request)


async def load_mcp_tools(mcp_url: str | None = None) -> list[BaseTool]:
    """Load the FastMCP tools through the LangChain MCP adapter.

    Auth: when ``MCP_AUTH_TOKEN`` is set, every request (initialize, tools/list,
    tools/call, ...) carries ``Authorization: Bearer <token>`` via the adapter's
    connection ``headers``. Unset keeps the historical unauthenticated local
    connection.

    Trace: an adapter interceptor forwards the current W3C ``traceparent`` as an
    HTTP header so the MCP server can join the agent's trace. Per-call ``_meta``
    is not available through the adapter; direct clients can pass it instead.
    """
    load_env()
    from langchain_mcp_adapters.client import MultiServerMCPClient

    url = mcp_url or os.getenv("MCP_URL", "http://127.0.0.1:18065/mcp")
    connection: dict[str, Any] = {"transport": "streamable_http", "url": url}
    auth_headers = mcp_auth.bearer_header_from_env()
    if auth_headers:
        connection["headers"] = auth_headers
    client = MultiServerMCPClient(
        {"edap-tools": connection},
        tool_interceptors=[_MCPTraceparentInterceptor()],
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
    guardrails = GuardrailConfig.from_env()
    memory = CaseMemory.from_env() if guardrails.memory_enabled else None
    return DiagnosisAgent(llm, tools, guardrails, memory=memory)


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
