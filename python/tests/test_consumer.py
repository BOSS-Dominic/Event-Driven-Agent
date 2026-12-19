"""Unit tests for the incident -> action message builder."""
from __future__ import annotations

import uuid
from datetime import datetime

from edap.agent import PROMPT_VERSION, DiagnosisResult
from edap.consumer import build_action_message
from edap.schemas import Diagnosis, Evidence, ProposedAction


def make_result() -> DiagnosisResult:
    diagnosis = Diagnosis(
        status="diagnosed",
        root_cause="Node has insufficient CPU",
        confidence=0.85,
        evidence=[Evidence(source="query_metrics", detail="Pending=4")],
        actions=[ProposedAction(action="add capacity", requires_approval=True)],
        requires_approval=True,
        summary="pending pod",
    )
    return DiagnosisResult(
        diagnosis=diagnosis,
        tool_log=[
            {"step": 1, "tool": "query_metrics", "ok": True},
            {"step": 2, "tool": "k8s_describe", "ok": False},
        ],
        step_count=3,
        messages=[],
    )


def test_build_action_message_is_deterministic():
    incident = {
        "incident_id": "02fd8bcd-6505-5a6a-a214-ddefff2c196a",
        "type": "pod_pending",
        "fingerprint": "alertname=KubePodPendingFault;pod=p",
    }
    first = build_action_message(incident, make_result(), "deepseek-chat")
    second = build_action_message(incident, make_result(), "deepseek-chat")
    expected_action_id = str(
        uuid.uuid5(uuid.NAMESPACE_URL, f"edap:action:{incident['incident_id']}")
    )
    assert first["action_id"] == second["action_id"] == expected_action_id
    assert first["incident_id"] == incident["incident_id"]
    assert first["incident_type"] == "pod_pending"
    assert first["fingerprint"].startswith("alertname=")
    assert first["schema_version"] == "1.0"
    assert first["status"] == "proposed"
    assert first["requires_approval"] is True

    diagnosis = first["diagnosis"]
    assert diagnosis["root_cause"] == "Node has insufficient CPU"
    assert diagnosis["evidence"][0]["detail"] == "Pending=4"
    assert diagnosis["actions"][0]["requires_approval"] is True

    assert first["agent"] == {
        "model": "deepseek-chat",
        "prompt_version": PROMPT_VERSION,
        "steps": 3,
        "tool_calls": 2,
        "tools": ["k8s_describe", "query_metrics"],
    }
    # No correlation/memory metadata is added for a plain incident.
    assert "correlation" not in first["agent"]
    assert "memory" not in first["agent"]
    datetime.fromisoformat(first["created_at"].replace("Z", "+00:00"))


def test_build_action_message_different_incident_different_action_id():
    first = build_action_message({"incident_id": "a"}, make_result(), "m")
    second = build_action_message({"incident_id": "b"}, make_result(), "m")
    assert first["action_id"] != second["action_id"]
