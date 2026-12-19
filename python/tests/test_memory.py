"""Case memory, retrieval, feedback persistence and prompt-injection tests."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient
from langchain_core.messages import AIMessage

from edap.agent import DiagnosisAgent, DiagnosisResult, GuardrailConfig
from edap.api import create_app
from edap.case_memory import (
    CaseMemory,
    build_case,
    incident_summary,
    normalize_feedback,
    rank_cases,
    tokenize,
)
from edap.schemas import Diagnosis, Evidence, ProposedAction


# ---------------------------------------------------------------------------
# fixtures
# ---------------------------------------------------------------------------
def make_incident(
    incident_id: str,
    *,
    alertname: str = "KubePodPendingFault",
    incident_type: str = "pod_pending",
    pod: str = "pending-cpu-dbb65f567-hm7q6",
    namespace: str = "faults",
    severity: str = "warning",
    first_seen: str = "2026-12-19T14:00:00Z",
    annotations: dict[str, str] | None = None,
) -> dict[str, Any]:
    labels: dict[str, str] = {"severity": severity}
    if alertname:
        labels["alertname"] = alertname
    if namespace:
        labels["namespace"] = namespace
    if pod:
        labels["pod"] = pod
        labels["container"] = "app"
    return {
        "schema_version": "1.0",
        "incident_id": incident_id,
        "type": incident_type,
        "severity": severity,
        "fingerprint": f"alertname={alertname};pod={pod}",
        "source": "alertmanager",
        "window_start": first_seen,
        "window_end": first_seen,
        "window_seconds": 300,
        "event_count": 1,
        "first_seen": first_seen,
        "last_seen": first_seen,
        "created_at": first_seen,
        "event": {
            "schema_version": "1.0",
            "event_id": f"ev-{incident_id}",
            "source": "alertmanager",
            "type": incident_type,
            "severity": severity,
            "fingerprint": f"alertname={alertname};pod={pod}",
            "occurred_at": first_seen,
            "payload": {
                "alertname": alertname,
                "labels": labels,
                "annotations": annotations
                or {
                    "summary": f"{alertname} for {pod}",
                    "description": f"namespace={namespace} pod={pod}",
                },
            },
        },
    }


def make_diagnosis(
    root_cause: str,
    *,
    summary: str = "",
    actions: list[ProposedAction] | None = None,
    evidence: list[Evidence] | None = None,
) -> Diagnosis:
    return Diagnosis(
        status="diagnosed",
        root_cause=root_cause,
        confidence=0.9,
        severity="P2",
        evidence=evidence
        or [
            Evidence(
                source="k8s_events: Pod/pending-cpu-dbb65f567-hm7q6",
                detail="FailedScheduling: 1 Insufficient cpu",
            ),
            Evidence(
                source="runbooks/kubernetes/pod-pending.md#Variant A: Insufficient CPU",
                detail="A request larger than any node's allocatable CPU causes FailedScheduling.",
            ),
        ],
        suggestion="Lower the CPU request; apply only after human approval.",
        actions=actions
        or [
            ProposedAction(
                action="Patch the app container CPU request of Deployment pending-cpu to 2 cores",
                target="deployment/pending-cpu",
                reason="100-core request exceeds node capacity",
                operation="patch_resources",
                namespace="faults",
                deployment="pending-cpu",
                params={"container": "app", "cpu_request": "2"},
            )
        ],
        requires_approval=True,
        summary=summary or root_cause,
    )


PENDING_ROOT = (
    "The pod requests 100 CPU cores while every node has only 24 allocatable cores, "
    "so the scheduler reports Insufficient cpu and the pod stays Pending."
)


def seed_pending(case_path: Path, incident_id: str, root_cause: str, *, pod: str, alertname: str = "KubePodPendingFault", annotations: dict[str, str] | None = None) -> dict[str, Any]:
    store = CaseMemory(case_path)
    incident = make_incident(incident_id, pod=pod, alertname=alertname, annotations=annotations)
    return store.record_case(incident, make_diagnosis(root_cause), source="e2_seed")


# ---------------------------------------------------------------------------
# pure helpers
# ---------------------------------------------------------------------------
def test_tokenize_splits_camelcase_and_drops_hashes():
    tokens = tokenize("KubePodPendingFault: pending-cpu-dbb65f567-hm7q6 Insufficient CPU")
    assert "pending" in tokens
    assert "kube" in tokens
    assert "cpu" in tokens
    assert "dbb65f567" not in tokens
    assert "hm7q6" not in tokens
    assert "insufficient" in tokens


def test_incident_summary_and_correlated_summary():
    plain = make_incident("i1")
    assert "KubePodPendingFault" in incident_summary(plain)
    assert "faults/deployment/pending-cpu" in incident_summary(plain)
    correlated = make_incident("c1")
    correlated["correlation"] = {
        "member_count": 3,
        "alertnames": ["KubePodPendingFault", "KubePodCrashLoopFault", "KubePodOOMKilledFault"],
        "group_key": "faults/deployment/pending-cpu",
        "types": ["pod_pending", "crashloop_backoff", "oom_killed"],
        "max_severity": "warning",
    }
    summary = incident_summary(correlated)
    assert "correlated storm: 3 alerts" in summary
    assert "faults/deployment/pending-cpu" in summary


def test_normalize_feedback_aliases_and_booleans():
    assert normalize_feedback({"event": "approve"})["decision"] == "approved"
    assert normalize_feedback({"state": "rejected"})["decision"] == "rejected"
    assert normalize_feedback({"decision": "verification_passed"})["decision"] == "verified"
    assert normalize_feedback({"executed": "true", "verified": "false"}) == {
        "executed": True,
        "verified": False,
    }
    assert normalize_feedback({"decision": "weird"})["decision"] == "weird"


# ---------------------------------------------------------------------------
# case store
# ---------------------------------------------------------------------------
def test_record_case_persists_and_dedupes(tmp_path: Path):
    store = CaseMemory(tmp_path / "mem")
    incident = make_incident("inc-1")
    case = store.record_case(incident, make_diagnosis(PENDING_ROOT), source="e2_seed")
    assert case["case_id"]
    assert case["incident"]["incident_id"] == "inc-1"
    assert case["incident"]["type"] == "pod_pending"
    assert case["incident"]["deployment"] == "pending-cpu"
    assert case["incident"]["alertnames"] == ["KubePodPendingFault"]
    assert case["diagnosis"]["root_cause"] == PENDING_ROOT
    assert case["diagnosis"]["citations"] == [
        "runbooks/kubernetes/pod-pending.md#Variant A: Insufficient CPU"
    ]
    actions = case["diagnosis"]["actions"]
    assert actions[0]["operation"] == "patch_resources"
    assert actions[0]["params"] == {"container": "app", "cpu_request": "2"}
    assert actions[0]["requires_approval"] is True
    assert case["outcome"]["state"] == "proposed"
    assert (tmp_path / "mem" / "cases.jsonl").exists()

    # Re-recording the same incident updates instead of duplicating.
    updated = store.record_case(
        incident,
        make_diagnosis(PENDING_ROOT + " (confirmed)"),
        source="live",
        outcome_state="pending_approval",
    )
    assert updated["case_id"] == case["case_id"]
    assert updated["created_at"] == case["created_at"]
    assert len(store.load_cases()) == 1
    assert store.load_cases()[0]["diagnosis"]["root_cause"].endswith("(confirmed)")


def test_record_case_preserves_existing_action_id_and_feedback(tmp_path: Path):
    store = CaseMemory(tmp_path / "mem")
    incident = make_incident("inc-1")
    store.record_case(incident, make_diagnosis(PENDING_ROOT), action_id="act-1")
    store.record_feedback({"action_id": "act-1", "decision": "approved", "actor": "alice"})
    store.record_case(incident, make_diagnosis(PENDING_ROOT + " again"))
    saved = store.get_case(incident_id="inc-1")
    assert saved is not None
    assert saved["action_id"] == "act-1"
    assert saved["outcome"]["state"] == "approved"
    assert saved["feedback"]["actor"] == "alice"
    assert len(saved["feedback"]["history"]) == 1


def test_build_case_text_only_action_has_empty_structured_fields(tmp_path: Path):
    store = CaseMemory(tmp_path / "mem")
    diagnosis = make_diagnosis(
        "Node has no capacity; add a node.",
        actions=[
            ProposedAction(
                action="Add a larger node pool",
                target="cluster",
                reason="All nodes are full",
                requires_approval=False,
            )
        ],
    )
    stored = store.record_case(make_incident("inc-text"), diagnosis)
    action = stored["diagnosis"]["actions"][0]
    assert action["operation"] == ""
    assert action["namespace"] == ""
    assert action["deployment"] == ""
    assert action["params"] == {}
    assert action["requires_approval"] is True  # build_case never trusts the model flag


# ---------------------------------------------------------------------------
# retrieval
# ---------------------------------------------------------------------------
def _seed_mixed_store(tmp_path: Path) -> CaseMemory:
    store = CaseMemory(tmp_path / "mem", top_k=3, min_score=0.15)
    store.record_case(
        make_incident(
            "case-pending-01",
            pod="pending-cpu-6d8f7b5c4d-abcde",
            annotations={
                "summary": "Pod pending-cpu-6d8f7b5c4d-abcde is Pending",
                "description": "namespace=faults pod=pending-cpu-6d8f7b5c4d-abcde",
            },
        ),
        make_diagnosis(PENDING_ROOT),
        source="e2_seed",
        created_at="2026-12-19T10:00:00.000Z",
    )
    store.record_case(
        make_incident(
            "case-pending-02",
            pod="pending-selector-5c7d8e9f1a-abcde",
            annotations={
                "summary": "Pod pending-selector-5c7d8e9f1a-abcde is Pending",
                "description": "namespace=faults pod=pending-selector-5c7d8e9f1a-abcde",
            },
        ),
        make_diagnosis(
            "The pod's nodeSelector does not match any node label, so it stays unscheduled.",
            actions=[
                ProposedAction(
                    action="Fix the nodeSelector or add a matching node label",
                    target="deployment/pending-selector",
                )
            ],
        ),
        source="e2_seed",
        created_at="2026-12-19T10:05:00.000Z",
    )
    store.record_case(
        make_incident(
            "case-crashloop-01",
            alertname="KubePodCrashLoopFault",
            incident_type="crashloop_backoff",
            pod="crashloop-bad-command-866ff84ffb-tr45q",
            annotations={
                "summary": "Pod crashloop-bad-command-866ff84ffb-tr45q is CrashLoopBackOff",
                "description": "namespace=faults pod=crashloop-bad-command-866ff84ffb-tr45q container=app",
            },
        ),
        make_diagnosis(
            "The container command exits with an error immediately, so kubelet restarts it until CrashLoopBackOff.",
        ),
        source="e2_seed",
        created_at="2026-12-19T10:10:00.000Z",
    )
    store.record_case(
        make_incident(
            "case-oom-01",
            alertname="KubePodOOMKilledFault",
            incident_type="oom_killed",
            pod="oomkilled-7f6d5c4b3a-zzzzz",
            annotations={
                "summary": "Pod oomkilled-7f6d5c4b3a-zzzzz was OOMKilled",
                "description": "namespace=faults pod=oomkilled-7f6d5c4b3a-zzzzz container=app",
            },
        ),
        make_diagnosis(
            "The container exceeds its memory limit and is killed by the kernel (OOMKilled, exit code 137).",
        ),
        source="e2_seed",
        created_at="2026-12-19T10:15:00.000Z",
    )
    return store


def test_retrieval_prefers_same_incident_type_alertname_and_workload(tmp_path: Path):
    store = _seed_mixed_store(tmp_path)
    query = make_incident(
        "live-pending-01",
        pod="pending-cpu-dbb65f567-hm7q6",
        first_seen="2026-12-19T14:00:00Z",
    )
    matches = store.search(query)
    assert matches, "expected similar past cases"
    assert matches[0]["case"]["incident"]["incident_id"] == "case-pending-01"
    ids = [match["case"]["incident"]["incident_id"] for match in matches]
    # Same-class variant (node selector) is a relevant second case.
    assert "case-pending-02" in ids
    # Unrelated crashloop/OOM cases are not returned above the threshold.
    assert "case-crashloop-01" not in ids
    assert "case-oom-01" not in ids
    top = matches[0]
    assert top["score"] > 0.5
    assert top["reasons"]["type_match"] == 1.0
    assert top["reasons"]["alertname_overlap"] == 1.0
    assert top["reasons"]["workload_match"] == 1.0
    assert top["reasons"]["cosine"] > 0.0
    reconstructed = sum(
        weight * top["reasons"][key]
        for key, weight in (
            ("cosine", 0.50), ("type_match", 0.18), ("alertname_overlap", 0.14), ("workload_match", 0.15)
        )
    ) + top["reasons"]["feedback_bonus"]
    # reasons are rounded to 4dp; the score is computed from the unrounded cosine.
    assert top["score"] == pytest.approx(min(1.0, reconstructed), abs=0.0002)


def test_retrieval_ranks_crashloop_query_first(tmp_path: Path):
    store = _seed_mixed_store(tmp_path)
    query = make_incident(
        "live-crashloop-01",
        alertname="KubePodCrashLoopFault",
        incident_type="crashloop_backoff",
        pod="crashloop-bad-command-aaa111bbb-ccccc",
        annotations={
            "summary": "Pod crashloop-bad-command-aaa111bbb-ccccc is CrashLoopBackOff",
            "description": "namespace=faults pod=crashloop-bad-command-aaa111bbb-ccccc container=app",
        },
    )
    matches = store.search(query)
    assert matches[0]["case"]["incident"]["incident_id"] == "case-crashloop-01"


def test_retrieval_excludes_self_and_respects_top_k_and_min_score(tmp_path: Path):
    store = _seed_mixed_store(tmp_path)
    query = make_incident(
        "case-pending-01",
        pod="pending-cpu-6d8f7b5c4d-abcde",
        annotations={
            "summary": "Pod pending-cpu-6d8f7b5c4d-abcde is Pending",
            "description": "namespace=faults pod=pending-cpu-6d8f7b5c4d-abcde",
        },
    )
    matches = store.search(query, exclude_incident_id="case-pending-01")
    assert all(m["case"]["incident"]["incident_id"] != "case-pending-01" for m in matches)
    assert len(store.search(query, exclude_incident_id="case-pending-01", top_k=1)) == 1
    assert store.search(query, min_score=0.999) == []


def test_retrieval_uses_feedback_bonus_as_tiebreaker(tmp_path: Path):
    store = CaseMemory(tmp_path / "mem")
    store.record_case(
        make_incident("seeded-a", pod="pending-cpu-111111111-aaaaa"),
        make_diagnosis(PENDING_ROOT),
        source="e2_seed",
        created_at="2026-12-19T10:00:00.000Z",
    )
    query = make_incident("live-b", pod="pending-cpu-222222222-bbbbb")
    before = store.search(query)[0]
    assert before["reasons"]["feedback_bonus"] == 0.0
    store.record_feedback(
        {"incident_id": "seeded-a", "decision": "verified", "verified": True, "executed": True}
    )
    after = store.search(query)[0]
    assert after["reasons"]["feedback_bonus"] == 0.03
    assert after["score"] > before["score"]


def test_rank_cases_with_empty_store_returns_empty():
    assert rank_cases(make_incident("x"), []) == []
    assert rank_cases({"type": ""}, [build_case(make_incident("x"), make_diagnosis(PENDING_ROOT))]) == []


# ---------------------------------------------------------------------------
# rendering
# ---------------------------------------------------------------------------
def test_render_context_is_labelled_bounded_and_includes_remediation(tmp_path: Path):
    store = _seed_mixed_store(tmp_path)
    query = make_incident("live-pending-01", pod="pending-cpu-dbb65f567-hm7q6")
    matches, context = store.retrieve_context(query, max_chars=1800)
    assert matches
    assert context.startswith("SIMILAR PAST CASES (historical reference only")
    assert "NOT live evidence" in context
    assert "root cause:" in context
    assert "prior structured action: patch_resources" in context
    assert "params={\"container\": \"app\", \"cpu_request\": \"2\"}" in context
    assert "requires human approval" in context
    assert "prior citations: runbooks/kubernetes/pod-pending.md" in context
    assert len(context) <= 1800

    # A tighter budget truncates/omits remaining cases instead of growing.
    tight_matches, tight = store.retrieve_context(query, max_chars=450)
    assert tight_matches
    assert len(tight) <= 450
    assert tight.startswith("SIMILAR PAST CASES")
    assert "truncated" in tight or "omitted" in tight


def test_render_context_empty_when_no_matches(tmp_path: Path):
    store = CaseMemory(tmp_path / "mem")
    matches, context = store.retrieve_context(make_incident("x"))
    assert matches == []
    assert context == ""


def test_render_context_reports_outcome_and_feedback(tmp_path: Path):
    store = CaseMemory(tmp_path / "mem")
    incident = make_incident("old-pending", pod="pending-cpu-111111111-aaaaa")
    store.record_case(incident, make_diagnosis(PENDING_ROOT), source="e2_seed")
    store.record_feedback(
        {
            "incident_id": "old-pending",
            "decision": "verified",
            "approved": True,
            "executed": True,
            "verified": True,
            "execution_mode": "kubernetes",
            "actor": "alice",
            "note": "pod Running after patch",
        }
    )
    _matches, context = store.retrieve_context(make_incident("new-pending", pod="pending-cpu-222222222-bbbbb"))
    assert "outcome/feedback: verified, executed=true, verified=true, mode=kubernetes" in context
    assert "feedback=verified" in context
    assert "by=alice" in context
    assert "note=pod Running after patch" in context


def test_render_correlated_case_mentions_members(tmp_path: Path):
    store = CaseMemory(tmp_path / "mem")
    storm = make_incident("storm-case", pod="pending-cpu-111111111-aaaaa")
    storm["correlation"] = {
        "member_count": 3,
        "alertnames": ["KubePodPendingFault", "KubePodCrashLoopFault", "KubePodOOMKilledFault"],
        "group_key": "faults/deployment/pending-cpu",
        "types": ["pod_pending", "crashloop_backoff", "oom_killed"],
        "max_severity": "warning",
        "member_incident_ids": ["m1", "m2", "m3"],
    }
    store.record_case(storm, make_diagnosis(PENDING_ROOT), source="live")
    matches, context = store.retrieve_context(make_incident("new-storm", pod="pending-cpu-222222222-bbbbb"))
    assert matches
    assert "correlated x3" in context
    assert "KubePodPendingFault,KubePodCrashLoopFault,KubePodOOMKilledFault" in context


# ---------------------------------------------------------------------------
# feedback
# ---------------------------------------------------------------------------
def test_feedback_lifecycle_persists_across_instances(tmp_path: Path):
    directory = tmp_path / "mem"
    store = CaseMemory(directory)
    store.record_case(
        make_incident("inc-fb"),
        make_diagnosis(PENDING_ROOT),
        action_id="act-fb",
        source="live",
    )
    first = store.record_feedback(
        {"action_id": "act-fb", "decision": "approved", "actor": "alice", "note": "ok to patch"}
    )
    assert first["ok"] is True and first["matched"] == 1
    assert first["outcome"]["state"] == "approved"
    assert first["outcome"]["approved_at"]
    assert first["feedback"]["actor"] == "alice"
    assert first["feedback"]["history"][-1]["decision"] == "approved"

    second = store.record_feedback(
        {
            "action_id": "act-fb",
            "decision": "executed",
            "executed": True,
            "execution_mode": "simulated",
            "actor": "executor",
        }
    )
    assert second["outcome"]["state"] == "executed"
    assert second["outcome"]["executed"] is True
    assert second["outcome"]["feedback_count"] == 2

    third = store.record_feedback(
        {
            "action_id": "act-fb",
            "decision": "verified",
            "verified": True,
            "execution_mode": "simulated",
            "actor": "verifier",
            "verification": {"available": True, "verified": True, "detail": "deployment available"},
        }
    )
    assert third["outcome"]["state"] == "verified"
    assert third["outcome"]["verified"] is True
    assert third["outcome"]["verification"]["verified"] is True
    assert third["outcome"]["feedback_count"] == 3

    # A fresh instance re-reads the persisted outcome and feedback audit.
    reloaded = CaseMemory(directory)
    case = reloaded.get_case(incident_id="inc-fb")
    assert case is not None
    assert case["outcome"]["state"] == "verified"
    assert case["outcome"]["executed"] is True
    assert case["outcome"]["verified"] is True
    assert case["outcome"]["execution_mode"] == "simulated"
    assert len(case["feedback"]["history"]) == 3
    audit_lines = [
        json.loads(line)
        for line in (directory / "feedback.jsonl").read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    assert [line["feedback"]["decision"] for line in audit_lines] == ["approved", "executed", "verified"]
    assert audit_lines[-1]["case_id"] == case["case_id"]
    stats = reloaded.stats()
    assert stats["cases"] == 1
    assert stats["outcomes"] == {"verified": 1}
    assert stats["feedback_events"] == 3


def test_feedback_rejection_and_failure_states(tmp_path: Path):
    store = CaseMemory(tmp_path / "mem")
    store.record_case(make_incident("r1"), make_diagnosis(PENDING_ROOT), action_id="act-r1")
    rejected = store.record_feedback(
        {"action_id": "act-r1", "decision": "rejected", "rejected": True, "actor": "bob", "note": "too risky"}
    )
    assert rejected["outcome"]["state"] == "rejected"
    assert rejected["outcome"]["last_decision"] == "rejected"
    assert rejected["feedback"]["note"] == "too risky"

    store.record_case(make_incident("r2"), make_diagnosis(PENDING_ROOT), action_id="act-r2")
    failed = store.record_feedback({"action_id": "act-r2", "decision": "executed", "executed": True})
    assert failed["outcome"]["state"] == "executed"
    failed = store.record_feedback(
        {"action_id": "act-r2", "decision": "verification_failed", "verified": False, "failed": False}
    )
    assert failed["outcome"]["state"] == "verification_failed"
    assert failed["outcome"]["verified"] is False


def test_out_of_order_feedback_does_not_regress_verified_state(tmp_path: Path):
    store = CaseMemory(tmp_path / "mem")
    store.record_case(make_incident("inc-ooo"), make_diagnosis(PENDING_ROOT), action_id="act-ooo")
    store.record_feedback(
        {
            "action_id": "act-ooo",
            "decision": "verified",
            "approved": True,
            "executed": True,
            "verified": True,
            "execution_mode": "kubernetes",
            "actor": "root",
        }
    )
    # A late duplicate "approved" event must not downgrade verified -> approved.
    late = store.record_feedback(
        {"action_id": "act-ooo", "decision": "approved", "approved": True, "actor": "late-event"}
    )
    assert late["outcome"]["state"] == "verified"
    assert late["outcome"]["verified"] is True
    assert late["outcome"]["feedback_count"] == 2
    # An explicit later rejection still replaces the positive state.
    rejected = store.record_feedback(
        {"action_id": "act-ooo", "decision": "rejected", "rejected": True, "actor": "operator"}
    )
    assert rejected["outcome"]["state"] == "rejected"
    assert rejected["outcome"]["last_decision"] == "rejected"


def test_feedback_matches_by_incident_id_and_case_id_and_reports_unmatched(tmp_path: Path):
    store = CaseMemory(tmp_path / "mem")
    case = store.record_case(make_incident("inc-x"), make_diagnosis(PENDING_ROOT))
    assert store.record_feedback({"incident_id": "inc-x", "decision": "approved"})["ok"] is True
    assert store.record_feedback({"case_id": case["case_id"], "decision": "executed", "executed": True})["ok"] is True
    unmatched = store.record_feedback({"incident_id": "does-not-exist", "decision": "approved"})
    assert unmatched == {
        "ok": False,
        "matched": 0,
        "reason": "no_matching_case",
        "incident_id": "does-not-exist",
        "action_id": "",
        "case_id": "",
    }
    assert store.get_case(incident_id="inc-x")["outcome"]["state"] == "executed"


# ---------------------------------------------------------------------------
# API surface: /feedback, /memory/*, /diagnose memory trace
# ---------------------------------------------------------------------------
class FakeAgent:
    def __init__(self, memory_cases: list[dict[str, Any]] | None = None) -> None:
        self.memory_cases = memory_cases or []
        self.calls = 0

    async def diagnose(self, incident: dict) -> DiagnosisResult:
        self.calls += 1
        diagnosis = make_diagnosis(PENDING_ROOT)
        context = "SIMILAR PAST CASES (historical reference only ...)" if self.memory_cases else ""
        return DiagnosisResult(
            diagnosis=diagnosis,
            tool_log=[{"step": 1, "tool": "k8s_events", "ok": True}],
            step_count=2,
            messages=[],
            memory_cases=list(self.memory_cases),
            memory_context=context,
            memory_enabled=bool(self.memory_cases),
        )


def test_api_feedback_records_and_persists(tmp_path: Path):
    memory = CaseMemory(tmp_path / "mem")
    memory.record_case(
        make_incident("inc-api"),
        make_diagnosis(PENDING_ROOT),
        action_id="act-api",
        source="live",
    )
    client = TestClient(create_app(agent=FakeAgent(), memory=memory))  # type: ignore[arg-type]
    response = client.post(
        "/feedback",
        json={
            "action_id": "act-api",
            "incident_id": "inc-api",
            "decision": "verified",
            "approved": True,
            "executed": True,
            "verified": True,
            "execution_mode": "kubernetes",
            "verification": {"available": True, "verified": True},
            "actor": "alice",
            "note": "verified live",
        },
    )
    assert response.status_code == 200
    body = response.json()
    assert body["ok"] is True and body["matched"] == 1
    assert body["outcome"]["state"] == "verified"
    assert body["outcome"]["verified"] is True
    assert body["outcome"]["execution_mode"] == "kubernetes"
    assert body["feedback"]["actor"] == "alice"

    reloaded = CaseMemory(tmp_path / "mem")
    case = reloaded.get_case(action_id="act-api")
    assert case is not None
    assert case["outcome"]["state"] == "verified"
    stats = client.get("/memory/stats").json()
    assert stats["cases"] == 1
    assert stats["outcomes"] == {"verified": 1}
    cases = client.get("/memory/cases", params={"incident_id": "inc-api"}).json()
    assert cases["count"] == 1
    assert cases["cases"][0]["action_id"] == "act-api"


def test_api_feedback_unknown_case_is_404_and_requires_identity(tmp_path: Path):
    client = TestClient(create_app(agent=FakeAgent(), memory=CaseMemory(tmp_path / "mem")))  # type: ignore[arg-type]
    missing = client.post("/feedback", json={"incident_id": "nope", "decision": "approved"})
    assert missing.status_code == 404
    assert missing.json()["detail"]["error"] == "no matching case"
    invalid = client.post("/feedback", json={"decision": "approved"})
    assert invalid.status_code == 422


def test_api_diagnose_reports_memory_trace_and_records_case(tmp_path: Path):
    memory = CaseMemory(tmp_path / "mem")
    memory.record_case(
        make_incident("seed-1", pod="pending-cpu-111111111-aaaaa"),
        make_diagnosis(PENDING_ROOT),
        source="e2_seed",
    )
    match = memory.search(make_incident("live-1", pod="pending-cpu-222222222-bbbbb"))[0]
    fake = FakeAgent([{"case_id": match["case"]["case_id"], "score": match["score"], "type": "pod_pending"}])
    client = TestClient(create_app(agent=fake, memory=memory))  # type: ignore[arg-type]
    incident = make_incident("live-1", pod="pending-cpu-222222222-bbbbb")
    response = client.post("/diagnose", json={"incident": incident})
    assert response.status_code == 200
    body = response.json()
    assert body["memory"]["enabled"] is True
    assert body["memory"]["cases"][0]["case_id"] == match["case"]["case_id"]
    assert body["memory"]["context"].startswith("SIMILAR PAST CASES")
    assert body["memory"]["context_chars"] > 0
    # The API recorded the diagnosed incident as a new case.
    assert len(memory.load_cases()) == 2
    assert memory.get_case(incident_id="live-1") is not None


# ---------------------------------------------------------------------------
# agent integration: prompt injection + resilience
# ---------------------------------------------------------------------------
class FakeTool:
    def __init__(self, name: str = "k8s_events") -> None:
        self.name = name
        self.description = "fake"
        self.result: Any = "FailedScheduling: 1 Insufficient cpu"

    async def ainvoke(self, _args: dict[str, Any]) -> Any:
        return self.result


class FakeBound:
    def __init__(self, calls: list[dict[str, Any] | None]) -> None:
        self.calls = calls
        self.index = 0
        self.seen: list[list[Any]] = []

    async def ainvoke(self, messages: list[Any], **_kwargs: Any) -> AIMessage:
        self.seen.append(list(messages))
        if self.index < len(self.calls) and self.calls[self.index] is not None:
            call = self.calls[self.index]
            self.index += 1
            return AIMessage(content="", tool_calls=[call])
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
    def __init__(self, calls: list[dict[str, Any] | None], diagnosis: Diagnosis) -> None:
        self.calls = calls
        self.structured = FakeStructured(diagnosis)
        self.bound: FakeBound | None = None

    def bind_tools(self, tools: list[Any]) -> FakeBound:
        self.bound = FakeBound(self.calls)
        return self.bound

    def with_structured_output(self, _schema: type[Diagnosis]) -> FakeStructured:
        return self.structured


@pytest.mark.asyncio()
async def test_agent_injects_similar_cases_into_prompt_when_enabled(tmp_path: Path):
    memory = _seed_mixed_store(tmp_path)
    incident = make_incident(
        "live-pending-01",
        pod="pending-cpu-dbb65f567-hm7q6",
        annotations={
            "summary": "Pod pending-cpu-dbb65f567-hm7q6 is Pending",
            "description": "namespace=faults pod=pending-cpu-dbb65f567-hm7q6",
        },
    )
    call = {
        "name": "k8s_events",
        "args": {"namespace": "faults", "kind": "pod", "name": "pending-cpu-dbb65f567-hm7q6"},
        "id": "call-1",
        "type": "tool_call",
    }
    llm = FakeLLM([call, None], make_diagnosis(PENDING_ROOT))
    agent = DiagnosisAgent(
        llm,  # type: ignore[arg-type]
        [FakeTool()],
        GuardrailConfig(enabled=True, memory_enabled=True),
        memory=memory,
    )
    result = await agent.diagnose(incident)

    assert result.memory_enabled is True
    assert result.memory_cases, "expected retrieved cases in the result"
    assert result.memory_cases[0]["case_id"] == memory.get_case(incident_id="case-pending-01")["case_id"]
    assert "SIMILAR PAST CASES" in result.memory_context
    human = llm.bound.seen[0][1].content  # type: ignore[union-attr]
    assert "SIMILAR PAST CASES" in human
    assert str(result.memory_cases[0]["root_cause"])[:40] in human
    assert "NOT live evidence" in human
    # The memory section is reference material only; the diagnosis evidence is
    # still the tool evidence and does not include past cases.
    assert all("SIMILAR PAST CASES" not in item.detail for item in result.diagnosis.evidence)
    assert all("SIMILAR PAST CASES" not in item.source for item in result.diagnosis.evidence)
    # The finalizer sees the memory section via the transcript and the explicit
    # "never cite past cases" instruction.
    finalize_system = str(llm.structured.prompts[0][0].content)
    assert "SIMILAR PAST CASES" in finalize_system
    assert "never cite it as evidence" in finalize_system
    finalize_human = str(llm.structured.prompts[0][1].content)
    assert "SIMILAR PAST CASES" in finalize_human
    # The "similar cases" section (in the human prompt) marks prior structured
    # actions as proposals only.
    assert "not executed by the agent" in human


@pytest.mark.asyncio()
async def test_agent_memory_disabled_by_default_does_not_inject(tmp_path: Path):
    memory = _seed_mixed_store(tmp_path)
    incident = make_incident("live-pending-01", pod="pending-cpu-dbb65f567-hm7q6")
    llm = FakeLLM([None], make_diagnosis(PENDING_ROOT))
    agent = DiagnosisAgent(
        llm,  # type: ignore[arg-type]
        [FakeTool()],
        GuardrailConfig(enabled=True),  # memory_enabled defaults to False
        memory=memory,
    )
    result = await agent.diagnose(incident)
    assert result.memory_enabled is False
    assert result.memory_cases == []
    assert result.memory_context == ""
    assert "SIMILAR PAST CASES" not in llm.bound.seen[0][1].content  # type: ignore[union-attr]


@pytest.mark.asyncio()
async def test_agent_survives_memory_errors(tmp_path: Path):
    class BrokenMemory:
        def retrieve_context(self, *_args: Any, **_kwargs: Any) -> Any:
            raise RuntimeError("memory store unreadable")

    llm = FakeLLM([None], make_diagnosis(PENDING_ROOT))
    agent = DiagnosisAgent(
        llm,  # type: ignore[arg-type]
        [FakeTool()],
        GuardrailConfig(enabled=True, memory_enabled=True),
        memory=BrokenMemory(),  # type: ignore[arg-type]
    )
    result = await agent.diagnose(make_incident("live-broken"))
    assert result.diagnosis.status == "diagnosed"
    assert result.memory_cases == []
    assert result.memory_enabled is True


@pytest.mark.asyncio()
async def test_agent_memory_section_is_bounded(tmp_path: Path):
    memory = CaseMemory(tmp_path / "mem", top_k=3, max_context_chars=260)
    memory.record_case(make_incident("s1", pod="pending-cpu-111111111-aaaaa"), make_diagnosis(PENDING_ROOT))
    memory.record_case(make_incident("s2", pod="pending-cpu-222222222-bbbbb"), make_diagnosis(PENDING_ROOT))
    incident = make_incident("live-bounded", pod="pending-cpu-333333333-ccccc")
    matches, context = memory.retrieve_context(incident)
    assert len(matches) == 2
    assert len(context) <= 260
    assert context.startswith("SIMILAR PAST CASES")
