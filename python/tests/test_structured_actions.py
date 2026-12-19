"""Structured remediation contract tests (pending-cpu style action output)."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import jsonschema
import pytest
from langchain_core.messages import AIMessage
from pydantic import ValidationError

from edap.agent import (
    PROMPT_VERSION,
    DiagnosisAgent,
    DiagnosisResult,
    GuardrailConfig,
)
from edap.consumer import build_action_message
from edap.schemas import Diagnosis, Evidence, ProposedAction

ROOT = Path(__file__).resolve().parents[2]
ACTION_SCHEMA = json.loads((ROOT / "schemas" / "action.json").read_text(encoding="utf-8"))


def pending_cpu_incident() -> dict[str, Any]:
    labels = {
        "alertname": "KubePodPendingFault",
        "namespace": "faults",
        "pod": "pending-cpu-dbb65f567-hm7q6",
        "container": "app",
        "phase": "Pending",
        "severity": "warning",
    }
    return {
        "schema_version": "1.0",
        "incident_id": "3bc479aa-3f5e-556d-b1fd-46a00a0f2b9c",
        "type": "pod_pending",
        "severity": "warning",
        "fingerprint": "alertname=KubePodPendingFault;namespace=faults",
        "source": "alertmanager",
        "window_start": "2026-12-19T14:00:00Z",
        "window_end": "2026-12-19T14:05:00Z",
        "window_seconds": 300,
        "event_count": 1,
        "first_seen": "2026-12-19T14:00:10Z",
        "last_seen": "2026-12-19T14:00:10Z",
        "created_at": "2026-12-19T14:00:11Z",
        "event": {
            "schema_version": "1.0",
            "event_id": "e-1",
            "source": "alertmanager",
            "type": "pod_pending",
            "severity": "warning",
            "fingerprint": "alertname=KubePodPendingFault;namespace=faults",
            "occurred_at": "2026-12-19T14:00:10Z",
            "payload": {
                "alertname": "KubePodPendingFault",
                "labels": labels,
                "annotations": {
                    "summary": "Pod pending-cpu-dbb65f567-hm7q6 is Pending",
                    "description": "namespace=faults pod=pending-cpu-dbb65f567-hm7q6",
                },
            },
        },
    }


def pending_cpu_diagnosis(*, requires_approval: bool = True) -> Diagnosis:
    return Diagnosis(
        status="diagnosed",
        root_cause=(
            "Pod faults/pending-cpu-dbb65f567-hm7q6 requests 100 CPU cores while each node "
            "has only 24 allocatable cores, so the scheduler cannot place it (Insufficient cpu)."
        ),
        confidence=0.95,
        severity="P2",
        evidence=[
            Evidence(
                source="k8s_events: Pod/pending-cpu-dbb65f567-hm7q6 namespace=faults",
                detail="FailedScheduling: 0/2 nodes are available: 1 Insufficient cpu",
            ),
            Evidence(
                source="query_metrics: kube_pod_container_resource_requests{namespace=\"faults\"}",
                detail="pending-cpu-dbb65f567-hm7q6 requests 100 cores; nodes allocatable 24",
            ),
            Evidence(
                source="runbooks/kubernetes/pod-pending.md#Variant A: Insufficient CPU",
                detail="A container request larger than any node's allocatable CPU causes FailedScheduling.",
            ),
        ],
        suggestion="Lower the app container CPU request to 2 cores; human approval is required.",
        actions=[
            ProposedAction(
                action="Patch the app container CPU request of Deployment pending-cpu to 2 cores",
                target="faults/deployment/pending-cpu",
                reason="100-core request exceeds the 24-core allocatable capacity of every node",
                operation="patch_resources",
                namespace="faults",
                deployment="pending-cpu",
                params={"container": "app", "cpu_request": "2"},
                requires_approval=requires_approval,
            ),
            ProposedAction(
                action="Alternatively, add a larger node pool",
                target="cluster",
                reason="Only if 100 cores are genuinely required",
            ),
        ],
        requires_approval=requires_approval,
        summary="Pending pod due to an oversized CPU request; propose lowering the request.",
    )


def test_prompt_version_bumped_for_structured_contract():
    assert PROMPT_VERSION == "2026-12-19.2"


def test_text_only_action_has_empty_structured_fields():
    action = ProposedAction(action="add a larger node pool")
    assert action.operation == ""
    assert action.namespace == ""
    assert action.deployment == ""
    assert action.params == {}
    assert action.requires_approval is True


def test_text_only_action_strips_stray_structured_fields():
    action = ProposedAction(
        action="add a larger node pool",
        namespace="faults",
        deployment="pending-cpu",
        params={"replicas": 3},
    )
    assert action.operation == ""
    assert (action.namespace, action.deployment, action.params) == ("", "", {})


def test_pending_cpu_patch_resources_action_serializes_contract():
    action = pending_cpu_diagnosis().actions[0]
    dumped = action.model_dump()
    assert dumped["operation"] == "patch_resources"
    assert dumped["namespace"] == "faults"
    assert dumped["deployment"] == "pending-cpu"
    assert dumped["params"] == {"container": "app", "cpu_request": "2"}
    assert dumped["requires_approval"] is True


def test_patch_resources_requires_a_resource_quantity():
    with pytest.raises(ValidationError, match="at least one of"):
        ProposedAction(
            action="patch",
            operation="patch_resources",
            namespace="faults",
            deployment="pending-cpu",
            params={"container": "app"},
        )


def test_patch_resources_validates_kubernetes_quantities():
    with pytest.raises(ValidationError, match="Kubernetes quantity"):
        ProposedAction(
            action="patch",
            operation="patch_resources",
            namespace="faults",
            deployment="pending-cpu",
            params={"cpu_request": "2 cores"},
        )


def test_patch_resources_coerces_numeric_request_to_string():
    action = ProposedAction(
        action="patch",
        operation="patch_resources",
        namespace="faults",
        deployment="pending-cpu",
        params={"cpu_request": 2, "cpu_limit": "4", "unknown": "drop-me"},
    )
    assert action.params == {"cpu_request": "2", "cpu_limit": "4"}


def test_scale_deployment_requires_valid_replicas():
    action = ProposedAction(
        action="scale serving to 2",
        operation="scale_deployment",
        namespace="faults",
        deployment="vllm",
        params={"replicas": "2"},
    )
    assert action.params == {"replicas": 2}
    with pytest.raises(ValidationError, match="requires params.replicas"):
        ProposedAction(
            action="scale", operation="scale_deployment", namespace="faults", deployment="vllm"
        )
    with pytest.raises(ValidationError, match="between 0 and 10"):
        ProposedAction(
            action="scale",
            operation="scale_deployment",
            namespace="faults",
            deployment="vllm",
            params={"replicas": 11},
        )


def test_rollback_deployment_optional_revision():
    action = ProposedAction(
        action="roll back the bad rollout",
        operation="rollback_deployment",
        namespace="faults",
        deployment="crashloop-bad-command",
        params={"to_revision": "1"},
    )
    assert action.params == {"to_revision": 1}
    previous = ProposedAction(
        action="roll back the bad rollout",
        operation="rollback_deployment",
        namespace="faults",
        deployment="crashloop-bad-command",
    )
    assert previous.params == {}
    with pytest.raises(ValidationError, match="to_revision"):
        ProposedAction(
            action="rollback",
            operation="rollback_deployment",
            namespace="faults",
            deployment="x",
            params={"to_revision": 0},
        )


def test_structured_operation_requires_namespace_and_deployment():
    with pytest.raises(ValidationError, match="requires non-empty namespace and deployment"):
        ProposedAction(
            action="patch",
            operation="patch_resources",
            namespace="faults",
            params={"cpu_request": "2"},
        )
    with pytest.raises(ValidationError):
        ProposedAction(
            action="delete the deployment",
            operation="delete_deployment",
            namespace="faults",
            deployment="x",
        )


def test_pending_cpu_action_message_matches_action_schema_and_keeps_contract():
    result = DiagnosisResult(
        diagnosis=pending_cpu_diagnosis(),
        tool_log=[
            {"step": 1, "tool": "k8s_describe", "ok": True},
            {"step": 2, "tool": "k8s_events", "ok": True},
            {"step": 3, "tool": "search_runbook", "ok": True},
        ],
        step_count=4,
        messages=[],
    )
    message = build_action_message(pending_cpu_incident(), result, "deepseek-chat")
    jsonschema.validate(instance=message, schema=ACTION_SCHEMA)
    assert message["agent"]["prompt_version"] == PROMPT_VERSION
    actions = message["diagnosis"]["actions"]
    assert actions[0]["operation"] == "patch_resources"
    assert actions[0]["namespace"] == "faults"
    assert actions[0]["deployment"] == "pending-cpu"
    assert actions[0]["params"] == {"container": "app", "cpu_request": "2"}
    assert actions[0]["requires_approval"] is True
    # Unsupported alternative stays text-only with empty structured fields.
    assert actions[1]["operation"] == ""
    assert actions[1]["namespace"] == ""
    assert actions[1]["deployment"] == ""
    assert actions[1]["params"] == {}
    assert message["requires_approval"] is True


class _FakeTool:
    def __init__(self, name: str = "query_metrics") -> None:
        self.name = name
        self.description = "fake"
        self.result: Any = "Pending=1"

    async def ainvoke(self, _args: dict[str, Any]) -> Any:
        return self.result


class _FakeBoundModel:
    def __init__(self, calls: list[dict[str, Any] | None]) -> None:
        self.calls = calls
        self.index = 0

    async def ainvoke(self, messages: list[Any], **_kwargs: Any) -> AIMessage:
        if self.index < len(self.calls) and self.calls[self.index] is not None:
            call = self.calls[self.index]
            self.index += 1
            return AIMessage(content="", tool_calls=[call])
        self.index += 1
        return AIMessage(content="Evidence complete.")


class _FakeStructured:
    def __init__(self, responses: list[Any]) -> None:
        self.responses = responses
        self.prompts: list[list[Any]] = []

    async def ainvoke(self, messages: list[Any], **_kwargs: Any) -> Any:
        self.prompts.append(list(messages))
        index = min(len(self.prompts) - 1, len(self.responses) - 1)
        response = self.responses[index]
        if isinstance(response, Exception):
            raise response
        return response


class _FakeLLM:
    def __init__(self, calls: list[dict[str, Any] | None], responses: list[Any]) -> None:
        self.calls = calls
        self.structured = _FakeStructured(responses)
        self.bound_tool_names: list[str] = []

    def bind_tools(self, tools: list[Any]) -> _FakeBoundModel:
        self.bound_tool_names = [tool.name for tool in tools]
        return _FakeBoundModel(self.calls)

    def with_structured_output(self, _schema: type[Diagnosis]) -> _FakeStructured:
        return self.structured


@pytest.mark.asyncio()
async def test_agent_pending_cpu_action_gets_patch_resources_and_forced_approval():
    call = {
        "name": "k8s_events",
        "args": {"namespace": "faults", "kind": "pod", "name": "pending-cpu-dbb65f567-hm7q6"},
        "id": "call-1",
        "type": "tool_call",
    }
    # The model claims no approval is needed; guardrails must force it back on.
    llm = _FakeLLM([call, None], [pending_cpu_diagnosis(requires_approval=False)])
    agent = DiagnosisAgent(llm, [_FakeTool("k8s_events")], GuardrailConfig(enabled=True))  # type: ignore[arg-type]

    result = await agent.diagnose(pending_cpu_incident())

    assert llm.bound_tool_names == ["k8s_events"]
    assert any("patch_resources" in str(message.content) for message in llm.structured.prompts[0])
    action = result.diagnosis.actions[0]
    assert action.operation == "patch_resources"
    assert action.namespace == "faults"
    assert action.deployment == "pending-cpu"
    assert action.params == {"container": "app", "cpu_request": "2"}
    # Guardrails force approval on the structured action and alternative alike,
    # and keep the structured fields intact.
    assert action.requires_approval is True
    assert result.diagnosis.actions[1].requires_approval is True
    assert result.diagnosis.requires_approval is True
    assert result.tool_log[0]["ok"] is True


@pytest.mark.asyncio()
async def test_agent_retries_once_on_structured_schema_error():
    invalid = ValidationError.from_exception_data(
        "ProposedAction",
        [
            {
                "type": "value_error",
                "loc": ("params",),
                "input": {},
                "ctx": {"error": ValueError("scale_deployment requires params.replicas")},
            }
        ],
    )
    llm = _FakeLLM([None], [invalid, pending_cpu_diagnosis()])
    agent = DiagnosisAgent(llm, [_FakeTool()], GuardrailConfig(enabled=True))  # type: ignore[arg-type]

    result = await agent.diagnose(pending_cpu_incident())

    assert result.diagnosis.actions[0].operation == "patch_resources"
    assert len(llm.structured.prompts) == 2
    retry_prompt = str(llm.structured.prompts[1][1].content)
    assert "rejected by the Diagnosis schema" in retry_prompt
    assert "patch_resources" in retry_prompt
    # The first attempt's system prompt carries the structured remediation rules.
    assert "rollback_deployment" in str(llm.structured.prompts[0][0].content)
    assert "patch_resources" in str(llm.structured.prompts[0][0].content)


@pytest.mark.asyncio()
async def test_agent_does_not_swallow_non_schema_errors():
    llm = _FakeLLM([None], [RuntimeError("upstream 503")])
    agent = DiagnosisAgent(llm, [_FakeTool()], GuardrailConfig(enabled=True))  # type: ignore[arg-type]
    with pytest.raises(RuntimeError, match="upstream 503"):
        await agent.diagnose(pending_cpu_incident())
